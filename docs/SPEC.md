# 系统规格契约 · marina_berth_index

## 1. 模块依赖有向无环图（DAG）

所有领域子包位于 `src/marina_berth_index/` 下，仅允许经 `__init__.py`、`contracts.py` 或 `service.py` 公开门面衔接：

- `berth_delta_stream` (M1) -> `core`
- `draft_inverted_seg` (M2) -> `berth_delta_stream.contracts`, `core`
- `shorepower_tombstone` (M3) -> `core`
- `harbor_atomic_switch` (M4) -> `core`
- `berth_query_planner` (M5) -> `draft_inverted_seg`, `shorepower_tombstone`, `harbor_atomic_switch`, `core`
- `dredge_recall_rollback` (M6) -> `draft_inverted_seg`, `shorepower_tombstone`, `harbor_atomic_switch`, `core`
- `marina_gen_journal` (M7) -> `harbor_atomic_switch.contracts`, `dredge_recall_rollback.contracts`, `berth_query_planner.contracts`, `core`
- `berth_batch_eval` (M8) -> `berth_query_planner.service`, `shorepower_tombstone`, `harbor_atomic_switch`, `marina_gen_journal.service`, `core`

`berth_batch_test`、`berth_batch_receipt`、`batch_receipt` 为 M8 的同义兼容门面包，公共 API 与 `berth_batch_eval` 完全一致。

## 2. 数据契约与物理量纲

- **尺度单位**：`loa_max_m`（总长，米）、`beam_max_m`（型宽，米）、`draft_limit_m`（水深吃水限制，米）。检索准入条件：
  - `berth.draft_limit_m >= vessel_draft_m + keel_clearance_margin_m`
  - `berth.loa_max_m >= vessel_loa_m + loa_clearance_margin_m`
  - `berth.beam_max_m >= vessel_beam_m + beam_clearance_margin_m`
- **岸电等级枚举**：`("30A", "50A", "3-phase")`，对应故障位掩码 `0b001`、`0b010`、`0b100`。
- **时间窗口约定**：所有空档期与疏浚封泊期均采用半开整数 Unix 秒区间 `[start_epoch, end_epoch)`。相交判定：`a.start < b.end and b.start < a.end`；相邻拼接判定：`a.end == b.start`。

## 3. 核心排序与数值稳定公式

1. **设施文本 BM25**：
   $$\text{IDF}(t) = \ln\left(1 + \frac{N - \text{df}(t) + 0.5}{\text{df}(t) + 0.5}\right), \quad \text{BM25}(d, q) = \sum_{t \in q} \text{IDF}(t) \cdot \frac{\text{tf}(t, d) \cdot (k_1 + 1)}{\text{tf}(t, d) + k_1 (1 - b + b \cdot \frac{|d|}{\text{avgdl}})}$$
2. **多路 RRF + Z-Score 融合**：
   $$\text{RRF}(b) = \sum_{s \in \{\text{draft}, \text{shorepower}, \text{bm25}\}} w_s \cdot \frac{1}{k_{\text{rrf}} + \text{rank}_s(b)}$$
3. **稳定 LogSumExp 概率校准**：
   $$\text{LSE}(x) = \max_i x_i + \ln \sum_i \exp(x_i - \max_i x_i)$$
   相对 80 位 `Decimal` 参考实现的误差上界：`atol < 1e-6`。

## 4. 状态迁移与乐观锁协议

- 世代状态：`STAGED -> ACTIVE -> SUPERSEDED / ROLLED_BACK`。
- SQLite WAL 表 `harbor_active_pointer` 维护唯一行 `lock_key='active'` 与单调 `lock_version`。每次发布或回滚执行条件更新 `WHERE lock_key='active' AND lock_version=?`，命中 0 行时返回 `STALE_GENERATION_CONFLICT`（HTTP 409）。

## 5. 原因码与退化处理表

| 原因码 | 触发场景 | 行为约定 |
|---|---|---|
| `PRIORITY_CONFLICT_RESOLVED` | 多条增量更新命中同一泊位 | 按源优先级总序保留最高优先记录并登记被取代事件 |
| `OVERLAP_CONFLICT` | 同泊位疏浚封泊窗口半开相交 | 保留全部有效窗口并合并停电掩码，同时写入冲突清单 |
| `STALE_GENERATION_CONFLICT` | 携带过期 `lock_version` 发布或回滚 | 事务回滚，拒绝覆盖当前活跃世代 |
| `EMPTY_RELEVANT_SET` | 离线评测查询未标注相关泊位 | 指标置 `0.0` 并计入 `empty_relevant_count`，不抛出除零异常 |
| `ALL_BERTHS_TOMBSTONED` | 候选泊位在查询时段全部封泊 | 返回空命中列表并附带被封泊泊位 ID |
| `CACHE_INVALIDATED_GEN_SWITCH` | 活跃世代号或 `config_hash` 发生变化 | 丢弃旧倒排读取器缓存并重新加载新世代快照 |
| `BATCH_VERSION_PIN_MISMATCH` | 批测钉住的世代/配置/段/封泊指纹与库内快照不一致 | 拒绝出分或签发，要求重新选定同一版泊位 |
| `BATCH_NOT_SIGNABLE` | 批测未完成、成绩摘要被篡改、钉版不完整或世代未发布 | 系统签发闸门拒绝签发并返回 `SigningDecision.blockers` |
| `BATCH_ALREADY_SIGNED` | 对已签发批测重复执行打分/改写 | 拒绝重算；重复签发幂等返回原回执且不重复入账 |
| `BATCH_RECEIPT_MISMATCH` | 回执摘要/成绩与批测库或链式账本入账记录不一致 | `verify_batch_receipt` 报核对失败并列出差异项 |
| `PUBLISHED_CLOSURE_IMMUTABLE` | 试图原地改写已发布世代的封泊记录 | 严格模式抛错；默认模式改为追加新的只增封泊版本 |
| `CLOSURE_VERSION_IMMUTABLE` | 直接 UPDATE/DELETE `harbor_closure_versions` | SQLite 触发器 `RAISE(ABORT)` 拒绝 |
| `CLOSURE_IMPACT_DETECTED` / `CLOSURE_IMPACT_CLEAR` | 新封泊使至少一艘船的推荐列表变化 / 无变化 | 影响报告逐船给出前后排名、被移除推荐与新封泊泊位 |
| `VERSION_TRIPARTITE_VERIFIED` / `VERSION_TRIPARTITE_MISMATCH` | 发布视图文件、在用指针、账本最近一次生效记录三方一致 / 任一不一致 | 不一致时 `verified=false` 并给出 `discrepancies`，不得报核对通过 |

## 6. 泊位批测、回执签发与三方对账契约（M8）

### 6.1 同一版泊位钉扎（version pin）

- 一个可比较的泊位版本由四元组唯一确定：`(generation_id, config_hash, segment_digest, tombstone_digest)`，其指纹 `version_digest = sha256(规范化 JSON)[:16]`，算法与 `core.compute_digest` 一致。
- 批测创建时即持久化钉扎四元组与整组船查询；打分只经 `BerthQueryPlannerService.search_for_generation` / `rank_query_with_snapshots` 读取该世代快照，不经过活跃指针缓存。并发发布或封泊切换不会改变已建批测的成绩。
- 成绩束 `BatchScoreBundle` 保存逐船 `ranked_berth_ids`、NDCG/MRR/Recall 与宏平均，并计算 `score_digest`（对规范化逐船行做确定性摘要）。

### 6.2 签发闸门与回执-入账一致

- 批测生命周期：`CREATED -> RUNNING -> SCORED -> SIGNED`。`BerthBatchEvalService.evaluate_signing_gate` 由系统判定可否签发，检查项：`queries_present`、`scores_completed`、`score_digest_intact`、`version_pin_consistent`、`generation_registered`、`snapshots_intact`、`generation_published`（默认要求世代状态属于 `ACTIVE/SUPERSEDED/ROLLED_BACK`，即已发布且不可变；可显式关闭）。
- 签发时把**完整成绩行**作为 `BATCH_SIGNED` 事件追加进 M7 链式账本（`MarinaGenJournalService.log_batch_signing`），回执 `BatchTestReceipt` 携带 `receipt_id=BATCH-RCPT-<batch_id>`、`score_digest`、`ledger_receipt_id`、`ledger_digest` 与自身 `receipt_digest`。
- `verify_batch_receipt` 交叉核验：回执摘要自洽、批测库成绩摘要、账本 payload 的 `score_digest` 与逐船成绩行规范化摘要、版本钉扎、账本 digest 与整条链完整性；任一不符返回 `verified=false` / `BATCH_RECEIPT_MISMATCH`。
- 同一 `batch_id` 重复签发幂等：CAS `UPDATE ... WHERE status='SCORED'` 保证并发下只有一次入账/状态迁移，其余调用返回同一回执；账本 `receipt_id` 唯一。
- 同版换一组船再测使用新的 `batch_id`/`ship_group_id`，各自回执只对各自入账成绩负责。

### 6.3 封泊记录只增编译

- `ClosureVersionRegistry` 把每次编译写入 `harbor_closure_versions`（单调 `closure_version`、唯一 `compile_id`、`base_closure_version`/`base_generation_id` 继承链、内容 `tombstone_digest` 与完整快照 JSON）；表上 `BEFORE UPDATE/DELETE` 触发器以 `RAISE(ABORT)` 实现数据库级只增。
- 编译目标绑定已发布世代（状态 `ACTIVE/SUPERSEDED/ROLLED_BACK` 且已有封泊快照）时：默认 `on_published_target="new_version"` 只追加新封泊版本，绝不触碰 `harbor_tombstone_snapshots` 中该世代的既有行；`on_published_target="reject"` 抛 `PUBLISHED_CLOSURE_IMMUTABLE`。

### 6.4 并发封泊影响快视图

- `analyze_closure_impact` 在同一倒排段（物理泊位版本固定）上，分别用基线封泊快照与候选封泊快照对同一组船排序，输出 `ClosureImpactReport`：每船前后 `top-K` 排名、`removed/added_recommended_berths`、因新封泊而被墓碑化的原推荐泊位、命中的新通告 ID，以及 `affected_vessel_count` / `affected_vessel_ids`。该只读计算不写账本、不阻塞批测签发。

### 6.5 发布视图 / 在用版本 / 账本最近生效记录三方对账

- `VersionTripartiteReconciler.reconcile` 读取：
  1. 发布视图文件 `<state_dir>/active_generation_view.json`（含 `view_digest` 重算校验）；
  2. SQLite `harbor_active_pointer` 在用指针（`active_generation_id`、`lock_version`、`config_hash`）；
  3. 账本中最近一条生效版本事件（`event_kind ∈ {PUBLISH, GENERATION_ROLLBACK, EMERGENCY_DREDGE_RECALL}`）的 `generation_id`（并核对 payload 内 `active_generation_id/to_generation_id`）。
- 三个 `generation_id` 必须一致，视图与指针的 `lock_version`/`config_hash` 必须一致，账本链必须完整；否则 `VersionTripartiteReport.verified=false`、`reason_code=VERSION_TRIPARTITE_MISMATCH` 并给出形如 `VERSION_SOURCE_MISMATCH:view=..,pointer=..,ledger=..` 的差异项，不得报核对通过。`BATCH_SIGNED` 属于成绩事件而非版本生效事件，不参与“最近生效版本”选取。

