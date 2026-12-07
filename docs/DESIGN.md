# 系统设计文档 · 游艇码头泊位吃水增量索引发布与撤泊回滚（`marina_berth_index`）

## 1. 系统定位与架构概览

- 领域：AI/ML - 搜索与推荐
- 核心机制：面向游艇港务泊位空档与吃水限制的增量倒排索引发布、疏浚封泊半开区间墓碑位图、SQLite WAL 乐观锁原子切换、多路召回 RRF/Z-Score 融合与紧急撤单回滚凭证对账。
- 使用者与场景：港务调度与泊位搜索引擎工程师验证多源冲突消解、世代隔离与缓存失效、极端分值校准及疏浚回滚一致性。
- **业务对象与输出**：对象：游艇港务泊位空档吃水变更流与岸电船长倒排索引段；结果：原子可停靠泊位活跃世代视图与疏浚封泊撤单回滚凭证
- **运行与存储基线**：零第三方运行时依赖；持久化采用本地 SQLite WAL 事务与原子 JSON 快照写入，支持只读目录挂载下自动回退临时运行目录。

## 2. 子系统职责与模块边界

各功能子系统采用物理子包隔离，仅通过公开契约（`contracts.py` / `service.py` / `__init__.py`）交互，模块依赖保持严格有向无环图（DAG）。

| 子系统 | 核心职责 | 调用入口 | 关键源码 | 对应测试 |
| --- | --- | --- | --- | --- |
| 泊位变更流接入与冲突消解 | 解析泊位物理尺度、岸电等级与半开空档，按源优先级总序消解并发冲突 | `POST /api/v1/marina/deltas/ingest` | `src/marina_berth_index/berth_delta_stream/contracts.py` `src/marina_berth_index/berth_delta_stream/delta_ingestor.py` `src/marina_berth_index/berth_delta_stream/service.py` | `tests/test_berth_delta_stream.py` |
| 吃水与岸电倒排索引段 | 构建并增量更新 LOA/船宽/吃水分桶、岸电与设施词项 BM25 倒排段，绑定世代与配置指纹缓存 | `POST /api/v1/marina/index/publish` | `src/marina_berth_index/draft_inverted_seg/contracts.py` `src/marina_berth_index/draft_inverted_seg/inverted_segment.py` `src/marina_berth_index/draft_inverted_seg/service.py` | `tests/test_draft_inverted_seg.py` |
| 疏浚封泊与岸电墓碑位图 | 编译半开疏浚封泊窗与岸电故障位掩码，识别重叠封泊冲突 | `POST /api/v1/marina/tombstones/compile` | `src/marina_berth_index/shorepower_tombstone/contracts.py` `src/marina_berth_index/shorepower_tombstone/tombstone_bitmap.py` `src/marina_berth_index/shorepower_tombstone/service.py` | `tests/test_shorepower_tombstone.py` |
| 港务原子世代路由 | 校验快照摘要并基于 SQLite WAL 乐观锁 CAS 原子切换活跃世代与视图文件 | `POST /api/v1/marina/index/publish` | `src/marina_berth_index/harbor_atomic_switch/contracts.py` `src/marina_berth_index/harbor_atomic_switch/generation_router.py` `src/marina_berth_index/harbor_atomic_switch/service.py` | `tests/test_harbor_atomic_switch.py` |
| 泊位多路检索与离线评测 | 执行吃水贴合度 + 岸电覆盖率 + 设施 BM25 的 RRF/Z-Score 融合、稳定概率校准与 NDCG/MRR 评测 | `POST /api/v1/marina/search` | `src/marina_berth_index/berth_query_planner/contracts.py` `src/marina_berth_index/berth_query_planner/bm25_berth_ranker.py` `src/marina_berth_index/berth_query_planner/service.py` | `tests/test_berth_query_planner.py` |
| 疏浚撤泊与回滚协调器 | 发布紧急疏浚封泊世代并支持乐观锁回滚至已验证历史世代、签发回滚凭证 | `POST /api/v1/marina/rollback` | `src/marina_berth_index/dredge_recall_rollback/contracts.py` `src/marina_berth_index/dredge_recall_rollback/rollback_coordinator.py` `src/marina_berth_index/dredge_recall_rollback/service.py` | `tests/test_dredge_recall_rollback.py` |
| 世代审计流水与四方对账 | 写入链式防篡改发布/回滚/评测凭据并执行指针、快照、泊位守恒与链式完整性四方核验 | `POST /api/v1/marina/reconcile` | `src/marina_berth_index/marina_gen_journal/contracts.py` `src/marina_berth_index/marina_gen_journal/receipt_ledger.py` `src/marina_berth_index/marina_gen_journal/service.py` | `tests/test_marina_gen_journal.py` |
| 泊位批测与签发回执（M8） | 批测成绩钉住同一版泊位；系统闸门决定何时签发；回执与链式账本入账成绩逐行一致；并发新封泊对各船推荐的快速影响 diff；封泊版本只增编译、已发布记录不得原地改写；发布视图/在用版本/账本最近生效记录三方对账 | `POST /api/v1/marina/batch-test/run`、`/sign`、`/verify`、`/impact`、`/reconcile`，`POST /api/v1/marina/closure-versions/compile`，`CLI batch-demo` | `src/marina_berth_index/berth_batch_eval/contracts.py` `src/marina_berth_index/berth_batch_eval/batch_store.py` `src/marina_berth_index/berth_batch_eval/closure_registry.py` `src/marina_berth_index/berth_batch_eval/impact.py` `src/marina_berth_index/berth_batch_eval/version_reconcile.py` `src/marina_berth_index/berth_batch_eval/service.py` | `tests/test_berth_batch_eval.py` |

## 3. 边界条件与可靠性设计

下表汇总系统在数值计算、时间窗口、并发版本、数据隔离及状态同步等关键边界上的工程保护策略：

| 边界场景 | 异常风险与背景 | 工程实现方案 | 代码位置 | 验证测试 |
| --- | --- | --- | --- | --- |
| 规则优先级冲突仲裁 | 多信源同泊位变更同批到达且顺序乱序；直觉处理易导致：后读记录无条件覆盖先读记录，洗牌输入结果漂移 | 构造四元组总序键 `(source_priority, event_epoch, sequence_no, event_id)` 确定性裁决并输出冲突记录 | `src/marina_berth_index/berth_delta_stream/delta_ingestor.py:91` | `tests/test_berth_delta_stream.py::TestBerthDeltaStream::test_priority_conflict_order_invariant` |
| 半开时间与数值区间边界 | 泊位相邻空档窗口端点边界归属；直觉处理易导致：闭区间 `[start, end]` 重复计数边界秒或误判相邻窗口冲突 | 统一采用半开区间 `[start_epoch, end_epoch)` 合并与覆盖度计算 | `src/marina_berth_index/berth_delta_stream/delta_ingestor.py:37` | `tests/test_berth_delta_stream.py::TestBerthDeltaStream::test_half_open_availability_intervals` |
| 版本生效时间窗重叠控制 | 同泊位多条疏浚封泊通告时间重叠；直觉处理易导致：后一条覆盖前一条导致岸电故障掩码或停泊限制丢失 | 半开区间两两检测交集并标记 `OVERLAP_CONFLICT`，查询期按并集位掩码收紧 | `src/marina_berth_index/shorepower_tombstone/tombstone_bitmap.py:32` | `tests/test_shorepower_tombstone.py::TestShorepowerTombstone::test_dredge_window_overlap_tagging` |
| 并发更新乐观锁冲突拦截 | 并发发布或回滚携带陈旧锁版本；直觉处理易导致：无条件更新指针导致陈旧写入覆盖新近活跃世代 | SQLite WAL 事务内执行 `WHERE lock_key='active' AND lock_version=?` CAS 校验并拒绝陈旧提交 | `src/marina_berth_index/harbor_atomic_switch/generation_router.py:109` | `tests/test_harbor_atomic_switch.py::TestHarborAtomicSwitch::test_optimistic_lock_rejects_stale_commit` |
| 极端得分数值溢出稳定性 | 极值分值 `±500` 触发指数上溢与下溢；直觉处理易导致：直接调用 `math.exp(x)` 抛出 `OverflowError` 或产生 `NaN/Inf` | 平移最大值 `max(logits)` 计算稳定 `logsumexp` 与校准概率，与 80 位 Decimal 基线误差 `<1e-6` | `src/marina_berth_index/berth_query_planner/bm25_berth_ranker.py:31` | `tests/test_berth_query_planner.py::TestBerthQueryPlanner::test_stabilized_logsumexp_extreme_logits` |
| 空集与零正样本安全评测 | 无相关泊位查询或全泊位被疏浚封泊；直觉处理易导致：`dcg / idcg` 或 `hits / pos_total` 除零崩溃 | 显式返回 `EMPTY_RELEVANT_SET` / `ALL_BERTHS_TOMBSTONED` 状态码与安全零分并单独计数 | `src/marina_berth_index/berth_query_planner/bm25_berth_ranker.py:219` | `tests/test_berth_query_planner.py::TestBerthQueryPlanner::test_empty_relevant_berth_ndcg_mrr_safe` |
| 多路异构分数融合与位置纠偏 | 异构多路召回分值尺度差异百倍；直觉处理易导致：直接线性相加导致 BM25 放大 100 倍后碾压吃水与岸电物理匹配 | 采用 RRF 倒数秩融合叠加 Welford Z-Score 校准，保证单路正比例放缩不改变融合排序 | `src/marina_berth_index/berth_query_planner/bm25_berth_ranker.py:163` | `tests/test_berth_query_planner.py::TestBerthQueryPlanner::test_rrf_zscore_scale_invariant_fusion` |
| 版本与参数变更缓存自动失效 | 发布、回滚或超参变更后阅读器复用旧缓存；直觉处理易导致：仅按查询键缓存导致疏浚回滚或策略阈值改动后返回旧索引结果 | 缓存键绑定 `(generation_id, config_hash, segment_digest)`，任一要素变更自动失效重建 | `src/marina_berth_index/draft_inverted_seg/inverted_segment.py:110` | `tests/test_draft_inverted_seg.py::TestDraftInvertedSeg::test_generation_config_cache_invalidation` |
| 批测成绩跨版本漂移 | 批测与疏浚封泊/世代发布并发；直觉处理易导致：批测中途读取活跃指针，同一批成绩混入两版泊位，排序效果不可比 | 批测创建即钉扎 `(generation_id, config_hash, segment_digest, tombstone_digest)` 指纹，打分走 `search_for_generation` 显式快照路径，不读活跃缓存；签发闸门复核快照摘要 | `src/marina_berth_index/berth_batch_eval/service.py`（`load_version_pin`/`run_batch`/`evaluate_signing_gate`） | `tests/test_berth_batch_eval.py::TestConcurrentClosureImpactAndVersionPin::test_batch_scores_stay_on_pinned_version_when_closure_generation_publishes` |
| 回执与入账成绩不一致 | 先签回执后补账或并发重复签发；直觉处理易导致：回执摘要与账本实际成绩脱节、同一批重复入账 | 先把完整逐船成绩行作为 `BATCH_SIGNED` 链式条目入账，再以 `WHERE status='SCORED'` CAS 迁移批测状态并生成回执；`verify_batch_receipt` 对回执摘要、批测成绩摘要、账本 payload 逐行规范化摘要与链完整性做交叉核验；重复签发幂等 | `src/marina_berth_index/berth_batch_eval/service.py`（`sign_batch`/`verify_batch_receipt`）、`src/marina_berth_index/marina_gen_journal/service.py`（`log_batch_signing`） | `tests/test_berth_batch_eval.py::TestBatchReceiptIssuance::test_batch_scores_are_pinned_to_one_version_and_receipt_verifies`、`test_concurrent_signing_posts_exactly_one_ledger_entry` |
| 已发布封泊记录被原地改写 | 编译新封泊时按 `generation_id` `INSERT OR REPLACE`；直觉处理易导致：已发布版本的封泊证据被覆盖，历史批测与对账失去依据 | 封泊编译写入只增表 `harbor_closure_versions`（单调版本+继承链+摘要，触发器禁止 UPDATE/DELETE）；绑定已发布世代时默认追加新版本且不触碰旧快照行，严格模式抛 `PUBLISHED_CLOSURE_IMMUTABLE` | `src/marina_berth_index/berth_batch_eval/closure_registry.py`、`src/marina_berth_index/berth_batch_eval/batch_store.py` | `tests/test_berth_batch_eval.py::TestClosureVersionImmutability::test_published_generation_closure_snapshot_is_never_rewritten` |
| 并发封泊影响发现滞后 | 值班员需要尽快知道新封泊影响哪些船的推荐，但正式批测成绩必须等同一版泊位 | 提供只读 `analyze_closure_impact`：固定倒排段、仅替换封泊快照做前后排名 diff，即时输出受影响船与被移除推荐；该路径不写账、不触发签发 | `src/marina_berth_index/berth_batch_eval/impact.py` | `tests/test_berth_batch_eval.py::TestConcurrentClosureImpactAndVersionPin::test_impact_reports_exactly_the_vessels_whose_recommendations_move` |
| 三方版本来源不一致仍报核对通过 | 发布视图文件被改写、在用指针被 SQL 改指、账本最近生效记录漂移；直觉处理易导致：只核账本链或只核指针而漏看视图文件 | `VersionTripartiteReconciler` 同时比对视图文件（含 `view_digest` 重算）、WAL 指针、账本最近生效版本事件的世代号/锁版本/配置哈希与链完整性，任一不符即 `VERSION_TRIPARTITE_MISMATCH` | `src/marina_berth_index/berth_batch_eval/version_reconcile.py` | `tests/test_berth_batch_eval.py::TestTripartiteVersionReconciliation` |

## 4. 核心不变式与一致性约束

- 泊位数量守恒：`total_indexed_berths - tombstoned_berths_count == open_berths_count`。
- 世代切换原子性：SQLite WAL 乐观锁版本号 `lock_version` 在每次成功发布或回滚后严格递增 `+1`，且 `active_generation_view.json` 与库内指针一致。
- 审计链完整性：每条日志记录携带前驱摘要 `prev_digest` 与自身 `digest`，篡改任意历史记录即触发校验失败。
- 批测版本钉扎不变式：每张批测回执的 `version_digest` 必须等于其钉扎世代 `(config_hash, segment_digest, tombstone_digest)` 的确定性指纹，且批测成绩只由该版快照计算；并发发布不得改变已存在批测的成绩摘要。
- 回执-入账一致不变式：已签发回执的 `score_digest` 与逐船成绩行必须和账本中 `BATCH_SIGNED` 条目 payload 完全一致；同一 `batch_id` 至多一条入账记录、一次状态迁移。
- 封泊只增不变式：`harbor_closure_versions` 仅允许 INSERT；已发布世代的 `harbor_tombstone_snapshots` 行在后续编译中保持摘要与记录不变，新封泊以新版本承载。
- 三方对账不变式：核对通过当且仅当发布视图文件、在用指针、账本最近一条生效版本记录的 `generation_id`（及锁版本/配置哈希）全部一致且账本链完整。

## 5. 运行边界与非目标范围

- 当前版本基于单机 SQLite WAL 与本地内存倒排段实现，未涵盖跨数据中心多节点共识复制与 AIS 实时雷达航迹接入。
