# 业务驱动型离线数仓实践：异步状态一致性视图、滚动窗口与主题锁盘

## 1. 业务背景与工程痛点

在中医药零售订单场景中，一笔订单的完整生命周期（下单 → 支付 → 履约/配送 → 签收 → 退款/售后）横跨多个业务系统与多个自然日。传统粗放建模极易引发三类线上事故：

1. **跨天关联错位**：订单于 T 日下单支付、T+3 日发货、T+6 日退款。若按单日业务分区直接关联子表，跨天状态根本无法拼齐。
2. **历史回溯“时间穿越”**：若各子表仅保留原地覆盖的“最新态”，当 T+10 日重跑/回溯 T+3 日历史账单时，T+6 日发生的退款已覆盖过去状态，导致“昨日报表与今日重算对不上”。
3. **下游主题烟囱与口径分裂**：若每个分析需求单独建一张汇总表，各表自行筛选有效订单与计算口径，最终导致跨部门指标打架（“每个部门都能算出自己的真理”）。

---

## 2. 分层架构与「N 天滚动窗口」的差异化语义

离线数仓中常统一配置 N 天窗口（如覆盖订单最大业务生命周期 10 天），但 **N 在各层的工程语义完全不同**：

```text
[源系统 OLTP / CDC]
       │ (自带 update_time 或 CDC 变更日志)
       ▼
┌─────────────────────────────────────────────────────────────┐
│ ODS 层 | 分区：ETL 日 | N = 晚到容忍窗（允许最晚入仓边界）       │
└─────────────────────────────────────────────────────────────┘
       │ 增量抽取当日变更主键集合
       ▼
┌─────────────────────────────────────────────────────────────┐
│ DWD 层 | 分区：start_date | N = 对象生命周期窗（SCD2 局部刷新）  │
│        | 语义全量（保留有效区间），物理仅重写受影响分区            │
└─────────────────────────────────────────────────────────────┘
       │ 按 as_of_time 切出各子表有效态 + order_id 同屏关联
       ▼
┌─────────────────────────────────────────────────────────────┐
│ DWB 层 | 分区：order_cohort_date（下单日）                     │
│        | where 抓近 N 天下单对象重算，partition 按下单日局部覆写 │
└─────────────────────────────────────────────────────────────┘
       │ 状态门禁 + 防御去重 + 总线矩阵裁剪 + GROUPING SETS 锁盘
       ▼
┌─────────────────────────────────────────────────────────────┐
│ DWS 层 | 分区：order_cohort_date | 随上游逻辑变动联动回刷 N 天   │
└─────────────────────────────────────────────────────────────┘
       │ 当日指标计算
       ▼
┌─────────────────────────────────────────────────────────────┐
│ DM/RPT | 分区：stat_date（发布日）| 读有效集合，物理仅写当日 1 分区│
└─────────────────────────────────────────────────────────────┘
```

---

## 3. 核心设计一：DWD 拉链局部刷新 & DWB 一致性视图

### 3.1 设计思路
* **SCD2 拉链的真实目的**：不仅是为了“保留历史”/“保留有时间边界的历史状态”，是为了支持在任意观测时刻 `as_of_time` 精确还原对象当时的有效状态。
* **为什么按 `start_date` 分区可避免全表重写**：单条记录状态变更时，逻辑上需“关旧开新”，物理上仅影响老记录所在的 `start_date` 分区和今日新分区（最多 2 个分区）；工程上结合 N 天回补窗口局部 `INSERT OVERWRITE`，避免全表扫描。
* **DWB 双锚定机制 `F(order_id, as_of_time)`**：以 `processing-time`（跑批日）作为统一观测切面 `as_of_time`，先对订单主表及 8 张子事务表分别取出该时刻的有效版本，再以 `order_id` 同屏关联，并按**下单日（Cohort）**分区物化（`where` 决定算哪些数据，`partition` 决定结果落在哪）。

### 3.2 核心 SQL 实现骨架（Hive / Spark SQL）

#### ① DWD 拉链局部刷新（规避动态分区误删同分区未变更数据）
```sql
SET hive.exec.dynamic.partition = true;
SET hive.exec.dynamic.partition.mode = nonstrict;

-- 关键工程注意：必须读取回补窗口 N 天内的全量记录（含未变更记录与已关链记录），
-- 防止 INSERT OVERWRITE 动态分区时将同一 start_date 分区内未发生变更的订单误删。
WITH dwd_window AS (
    SELECT *
    FROM dwd_order_main_zip
    WHERE start_date >= date_sub('${etl_date}', ${N})
),
ods_delta AS (
    SELECT order_id, order_status, pay_amount, update_time
    FROM ods_order_inc
    WHERE dt = '${etl_date}'
)
INSERT OVERWRITE TABLE dwd_order_main_zip PARTITION (start_date)
-- 1. 历史数据：仅对“当前有效(9999-12-31)且今日有变更”的记录关链，其余原样保留
SELECT
    old.order_id,
    old.order_status,
    old.pay_amount,
    old.update_time,
    CASE
        WHEN old.end_date = '9999-12-31' AND inc.order_id IS NOT NULL
        THEN date_sub('${etl_date}', 1)
        ELSE old.end_date
    END AS end_date,
    old.start_date
FROM dwd_window old
LEFT JOIN ods_delta inc
    ON old.order_id = inc.order_id

UNION ALL

-- 2. 今日新增/变更记录：开启新有效区间
SELECT
    inc.order_id,
    inc.order_status,
    inc.pay_amount,
    inc.update_time,
    '9999-12-31' AS end_date,
    '${etl_date}' AS start_date
FROM ods_delta inc;
```
*(注：工程中亦可采用左闭右开区间 `[start_date, end_date)` 规避 `date_sub` 减一天边界问题，核心在于全仓口径统一。)*

#### ② DWB 一致性视图（支持当日快路径与任意 `as_of_date` 历史回溯）
```sql
-- 将异步子事务在同一观测切片 as_of_date 下对齐，按订单下单日(Cohort)分区物化
INSERT OVERWRITE TABLE dwb_order_consistency_wide PARTITION (order_cohort_date)
SELECT
    o.order_id,
    o.store_id,
    o.goods_id,
    o.is_pay,
    o.order_status,
    p.pay_time,
    p.pay_amount,
    d.delivery_status,
    r.refund_amount,
    o.update_time,
    o.create_date AS order_cohort_date
FROM (
    SELECT * FROM dwd_order_main_zip
    WHERE create_date >= date_sub('${as_of_date}', ${N})
      AND '${as_of_date}' BETWEEN start_date AND end_date
) o
LEFT JOIN (
    SELECT * FROM dwd_order_pay_zip
    WHERE '${as_of_date}' BETWEEN start_date AND end_date
) p ON o.order_id = p.order_id
LEFT JOIN (
    SELECT * FROM dwd_order_delivery_zip
    WHERE '${as_of_date}' BETWEEN start_date AND end_date
) d ON o.order_id = d.order_id
LEFT JOIN (
    SELECT * FROM dwd_order_refund_zip
    WHERE '${as_of_date}' BETWEEN start_date AND end_date
) r ON o.order_id = r.order_id;
```

### 3.3 一致性风险与三道护栏
1. **数据迟到（影响切片一致性）**：源系统晚到数据会改写历史 `as_of` 切片 → 上游隔离标记 + 触发对应 `order_id` / Cohort 分区回补重算。
2. **数据乱序（破坏拉链单调性）**：单主键时间乱序会破坏 `end_date = '9999-12-31'` 假设 → ETL 入链前做同 Key 时间单调校验，异常进稽核隔离表。
3. **跨事务状态冲突（同屏后暴露）**：如出现“未支付但已发货” → 按业务阶段轴固化优先级/状态机校验规则。

---

## 4. 核心设计二：DWS 主题锁盘与口径治理

### 4.1 总线矩阵裁剪原则/准则：
在构建销售主题 DWS 前，对候选维度组合准入审核的三项原则/准则（不满足的降级或裁剪）：
1. **责任可控**：该维度对应主体是否对指标具备实际控制权（避免制造“甩锅报表”）。
2. **时间粒度匹配**：指标时间锚是否匹配业务决策节奏（如不用日级波动去问责月级决策对象）。
3. **具备解释闭环**：指标异常时，能否沿仓内维度链继续下钻定位根因。

最终收敛出两条核心归因轴：**组织责任链（省 → 市 → 商圈 → 店铺，定 WHO）** 与 **经营决策链（品牌 / 大类 → 中类 → 小类，定 WHY）**。

### 4.2 入口门禁 + 防御性去重 + `GROUPING SETS` 锁盘 SQL 骨架
```sql
WITH valid_order_base AS (
    SELECT
        o.order_id,
        o.order_cohort_date,
        o.pay_amount,
        s.province_id, s.city_id, s.store_id,
        g.brand_id, g.cat1_id, g.cat2_id,
        -- 工程防御保险：防止多表拉链异常展开或维表关联膨胀导致金额/订单量重复计算
        ROW_NUMBER() OVER (PARTITION BY o.order_id ORDER BY o.update_time DESC) AS rn
    FROM dwb_order_consistency_wide o
    LEFT JOIN dwb_store_wide s ON o.store_id = s.store_id
    LEFT JOIN dwb_goods_wide g ON o.goods_id = g.goods_id
    WHERE o.order_cohort_date >= date_sub('${etl_date}', ${N})
      -- 入口口径门禁：严格界定进入经营归因盘的有效订单定义域
      AND o.is_pay = 1
      AND o.order_status NOT IN (1, 7) -- 剔除未支付(1)、已取消(7)
)
INSERT OVERWRITE TABLE dws_sales_attribution_board PARTITION (order_cohort_date)
SELECT
    CASE
        WHEN grouping(province_id, city_id, store_id, cat1_id) = 0 THEN 'store_cat1'
        WHEN grouping(province_id, city_id, cat1_id) = 0           THEN 'city_cat1'
        WHEN grouping(province_id, brand_id) = 0                   THEN 'province_brand'
        ELSE 'other_valid_group'
    END AS grouping_type,
    province_id, city_id, store_id,
    brand_id, cat1_id,
    COUNT(DISTINCT order_id) AS order_cnt,
    SUM(pay_amount)          AS gmv_amt,
    order_cohort_date
FROM valid_order_base
WHERE rn = 1
GROUP BY
    order_cohort_date, province_id, city_id, store_id, brand_id, cat1_id
GROUPING SETS (
    (order_cohort_date, province_id, city_id, store_id, cat1_id),
    (order_cohort_date, province_id, city_id, cat1_id),
    (order_cohort_date, province_id, brand_id)
);
```

### 4.3 架构取舍总结
* **牺牲**：局部灵活性（矩阵结构较刚性，临时新增非矩形维度需调整 `GROUPING SETS` 与 `grouping_type` 映射或另开主题盘）。
* **换取**：在同一时间切面与统一门禁下，一次性物化所有被批准层级的下钻落脚点，**从物理结构上锁死全局中立口径**，消除下游烟囱表口径漂移；并通过 `grouping_type` 与 RPT 发布层隔离防止下游误踩非法维度组合。
