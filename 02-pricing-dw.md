# 模型驱动型离线数仓实践：强审计场景下的全要素版本化与 DAG 截断设计

## 1. 业务背景与核心约束

在中医药合规定价与招采报价核算仓的多阶段串联计算场景中，系统处于**强监管、强审计、强可复现**环境，其架构底线与零售业务仓存在根本差异：

1. **严禁原地覆写历史**：零售仓允许在 N 天窗口内覆写修正晚到数据；定价仓中任何一次交付审计的报价/测算结果，**即便事后发现上游数据或参数有误，也绝不允许原地覆盖**——必须完整保留旧版本作为审计证据，通过发起新版本计算完成纠偏。
2. **多要素异频变更易引发“跨版本混跑”**：一次定价依赖 `输入数据 + 计算规则 + 业务参数 + 多阶段模型`，各要素迭代频率不同且存在多版本并行试算。若仅按日期分区，极易出现 `v1 参数A + v2 参数B` 混跑——任务不报错，但产出无法解释的静默脏数。
3. **长链路黑盒不可核验**：若多阶段计算从头跑到尾仅落盘最终结果，监管审计要求复核中间定价因子时既拿不出证据，也无法单步重跑复现。

---

## 2. 核心架构方案：全要素版本命名空间 + 审计点 DAG 截断

```text
                    ┌──────────────────────────────────────────┐
                    │  元数据清单表 (meta_pricing_run_manifest)  │
                    │  run_id | input_dt | rule_ver | param_ver│
                    └────────────────────┬─────────────────────┘
                                         │ 1. 入口强校验门禁（阻断跨版本混跑）
                                         ▼
  [输入数据(版本分区)] ──┐
  [计算规则(rule_ver)] ──┼──► [Stage 1 计算] ──► ★ 审计断点 1 落盘 (PARTITION: run_id)
  [业务参数(param_ver)] ─┘                                │
                                                          ▼
                                                 [Stage 2 计算] ──► ★ 审计断点 2 / 最终报价落盘
                                                                     (PARTITION: run_id，禁止覆写)
```

### 2.1 全要素版本绑定与运行时门禁
* **版本管理升维**：不只给结果表打日期分区，而是将单次计算涉及的全部要素统一绑定至唯一 **`run_id`（版本命名空间）**：
  * 输入数据 → 版本分区
  * 计算规则 → `rule_version_id`
  * 业务参数 → `param_version_id`
  * 中间结果与最终输出 → 按 `run_id` 归档（分区语义为“版本文件夹”，而非业务统计日）
* **运行时版本一致性校验**：计算任务启动前强制校验清单完整性与目标 `run_id` 分区不可覆写性，计算过程中严禁通过 `is_latest = 1` 或最新日期隐式关联参数表，封住跨版本混跑。

### 2.2 以审计点为阶段边界的 DAG 截断（方案取舍）
在决定中间结果落盘粒度时，对比两种工程路径：
* **方案 A（额外独立工程断点 + 业务审计点）**：存储、I/O 与元数据成倍膨胀；未来监管审计点数量调整时，极易发生断点爆炸与运维失控。
* **方案 B（采用：业务审计点直接充当工程 DAG 断点）**：在每个核心监管审计节点截断 DAG 并按 `run_id` 落盘，既满足监管单步核验与局部精准重跑，又将断点数量天然锚定在监管可解释的边界内。

---

## 3. 核心实现骨架（清单绑定 + 不可覆写落盘模式）

```sql
-- 1. 版本清单元数据表：单次计算的全要素契约
 CREATE TABLE meta_pricing_run_manifest (
       run_id           STRING COMMENT '全局唯一执行版本命名空间',
       input_dt         STRING COMMENT '锁定的输入数据分区',
       rule_version_id  STRING COMMENT '锁定的规则版本',
       param_version_id STRING COMMENT '锁定的参数版本',
       created_at       TIMESTAMP
);

-- 2. Stage 1 审计点计算：所有要素强制通过 manifest.run_id 绑定，严禁隐式读取最新参数
--    调度前置门禁需校验：目标分区 partition(run_id='${run_id}') 必须为空，禁止覆盖已有审计版本
WITH run_ctx AS (
    SELECT run_id, input_dt, rule_version_id, param_version_id
    FROM meta_pricing_run_manifest
    WHERE run_id = '${run_id}'
)
INSERT INTO TABLE dwd_pricing_stage1_audit PARTITION (run_id = '${run_id}')
SELECT
    inp.item_id,                                                   -- 报价条目ID
    inp.base_batch_cost,                                           -- 原料与炮制基准成本
    p.quality_grade_factor,                                        -- 产区/质检等级系数
    r.policy_adj_rate,                                             -- 医保集采/渠道合规调价系数
    inp.base_batch_cost * p.quality_grade_factor * r.policy_adj_rate AS stage1_audit_price,
    ctx.rule_version_id,
    ctx.param_version_id
FROM run_ctx ctx
JOIN ods_pricing_input inp
    ON inp.dt = ctx.input_dt
JOIN dim_pricing_param_ver p
    ON p.param_version_id = ctx.param_version_id
   AND inp.quality_grade = p.quality_grade
JOIN dim_pricing_rule_ver r
    ON r.rule_version_id = ctx.rule_version_id
   AND inp.herb_category_code = r.herb_category_code;
```

---

## 4. 代价、退化风险与架构防护

* **系统账本（必然支付的代价）**：
  * 物理成本：审计断点全量落盘导致存储、I/O 与分区元数据上升；
  * 计算成本：多版本参数表绑定关联（涉及非等值 Join / 数据膨胀）带来额外 Shuffle；入口校验增加工程逻辑复杂度。
  * **核心取舍原则**：在强审计环境下，**可复现、可解释、可审计的优先级绝对高于运行性能**。
* **架构级防护价值（阻断风险滑向不可审计事故）**：
  * **错误传播隔离墙**：若上游喂入脏数据或误改参数，错误直接被封锁在当前 `run_id` 版本空间内，整包标记作废后重跑新 `run_id` 即可，绝不污染全仓历史基座。
  * **组织语义防误用**：通过命名规范（显式使用 `run_id` 分区而非 `dt`）与发布层封装，避免下游分析师将“版本分区”误读为“业务统计日期”。
