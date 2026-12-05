# 系统契约规范与数据字典

## 1. 业务对象与不变量

### 1.1 规范化泊位档期记录 (`BerthSlotSpec`)

| 字段 | 类型 | 约束说明 |
| :--- | :--- | :--- |
| `slot_key` | `string` | 泊位靠泊窗口唯一主键（同一世代内唯一） |
| `quay_code` | `string` | 岸线/泊区代码（大写，如 `Q1`、`Q2`、`Q3`） |
| `berth_no` | `string` | 泊位号（大写，如 `B01`..`B12`） |
| `vessel_imo` | `string` | 国际海事组织船舶识别号，正则 `^IMO\d{7}$` |
| `voyage_code` | `string` | 航次编号（大写，非空） |
| `start_ts_utc` | `string` | 半开区间起点，UTC ISO-8601 (`YYYY-MM-DDTHH:MM:SSZ`) |
| `end_ts_utc` | `string` | 半开区间终点，严格满足 `start_ts_utc < end_ts_utc` |
| `draft_depth_m` | `float` | 泊位可用水深（米），位于 `[6.0, 22.0]` 且为有限浮点数 |
| `crane_count` | `int` | 分配岸桥数，位于 `[1, 16]` |
| `reefer_plugs` | `int` | 可用冷箱插口数，位于 `[0, 2400]` |
| `cargo_tags` | `list[string]` | 规范化小写货类与作业标签（排序去重） |
| `is_tombstone` | `bool` | 撤船墓碑标记，`true` 表示已逻辑撤销、对检索不可见 |

### 1.2 核心工程不变量

1. **半开泊位窗无重叠不变式**：同一 `(quay_code, berth_no)` 下任意两条存活档期 `[s1, e1)` 与 `[s2, e2)` 必须满足 `e1 <= s2` 或 `e2 <= s1`。
2. **倒排段确定性摘要不变式**：同一存活泊位集合无论以何种顺序输入，构建出的 `InvertedSegmentSnapshot.segment_digest` 完全一致；空段 `avg_doc_len = 0.0`。
3. **CAS 世代指针原子切换不变式**：`active_pointer.lock_version` 单调递增，任何携带过期 `expected_lock_version` 的发布、回滚、撤船或合并操作必须抛出 `EpochConflictError` 并回滚整个 SQLite WAL 事务。
4. **拼批检索不变式**：`search_single(q)` 与 `search_batch([..., q, ...])` 对查询 `q` 返回的命中顺序、`fused_score` 与 `calibrated_prob` 逐位一致。
5. **可泊窗口守恒与零僵尸泊位不变式**：活跃世代满足 `live_slots == metadata.slot_count == segment.doc_count == search_reachable_live` 且 `ghost_berth_count == 0`。
6. **分层增量段数值等价不变式**：`DELTA` 世代沿 `parent_epoch_id` 链物化出的逻辑整段视图，其 `segment_digest`、`doc_count`、`avg_doc_len`、`term_df`、`doc_lengths` 与对同一存活集合全量重编的整段逐位一致；分层查询与整段整理（compact）后的泊位排序、吃水余量（`draft_margin_m`）与全部得分（`fused_score`、`calibrated_prob`）数值等价；已撤泊位的墓碑层对检索绝对不可见。

### 1.3 分层增量段模型

- `BASE` 世代：自包含全量泊位记录与整段倒排（首个世代、整段整理产物）。
- `DELTA` 世代：仅落本层增量记录（存活 upsert + 撤船墓碑）与增量倒排段，经 `parent_epoch_id` 挂接最近 `BASE` 世代，压住发版写放大；世代元数据（`slot_count` / `tombstone_count` / `segment_digest`）一律登记物化整段视图口径。
- 读取路径（检索、回滚、撤船、合并、重放对账）只消费物化后的逻辑整段视图：新层遮蔽旧层（同 `slot_key` 取最新层贡献），墓碑槽位从存活视图剔除但保留在墓碑层直至整段整理清除。
- 整理策略：连续 `DELTA` 层数达到 `compaction.max_pending_layers` 或物化视图墓碑占比达到 `compaction.tombstone_ratio_trigger` 时，发布入口自动整段整理为新的 `BASE` 世代；旧段回收对存活分层链的祖先世代实施保留保护，链断裂前绝不回收。

## 2. SQLite WAL 表结构

- `index_epochs`：记录每个世代的 `epoch_id`、`version_tag`、`parent_epoch_id`、`status`（`ACTIVE` / `SUPERSEDED` / `ROLLED_BACK` / `RECLAIMED`）、`slot_count`、`tombstone_count`、`segment_digest`、`layer_kind`（`BASE` 自包含整段 / `DELTA` 分层增量段）。
- `active_pointer`：单行表（`singleton_id = 1`），记录 `active_epoch_id` 与 CAS 乐观锁 `lock_version`。
- `berth_slot_records`：按 `(epoch_id, slot_key)` 存储各世代泊位档期及墓碑状态（`DELTA` 世代仅存本层增量记录）。
- `inverted_segment_blobs`：按 `epoch_id` 持久化倒排链 `posting_json` 与 BM25 语料统计 `stats_json`（`DELTA` 世代仅存本层增量段）。
- `withdrawal_vouchers`：持久化封港回滚与定向撤船凭证及其 `signature_sha256`。
- `tombstone_registry`：跟踪待清理撤船墓碑及 `compacted` 合并状态。
- `compaction_runs`：记录每次墓碑清零合并与过期旧段回收流水。
- `audit_replays`：记录每次全量重放对账结论、守恒差值与僵尸泊位计数。

## 3. HTTP API 契约

| 方法 | 路径 | 输入/输出说明 |
| :--- | :--- | :--- |
| `GET` | `/healthz` | 返回 `status`、`terminal_id`、`journal_mode`（`wal`）与 `active_pointer` |
| `GET` | `/routes` | 返回完整路由表 |
| `GET` | `/api/epochs` | 返回活跃指针与全部历史世代元数据 |
| `GET` | `/api/vouchers` | 返回已签发撤单凭证列表 |
| `GET` | `/api/tombstones` | 返回墓碑登记与当前合并评估计划 |
| `GET` | `/api/audits` | 返回历史重放对账记录 |
| `POST` | `/api/publish` | 接收 `batch_id`、`events`、可选 `version_tag` 与 `expected_lock_version`；CAS 冲突返回 `409`；响应含 `tier` 分层段信息块（`layer_kind`、`pending_layers`、`collapsed_to_base` 等） |
| `POST` | `/api/search` | 接收单条查询对象或 `{"queries": [...]}` 批量查询列表 |
| `POST` | `/api/rollback` | 接收 `storm_notice_id`、可选 `target_epoch_id`、`reason`、`voucher_output_path` |
| `POST` | `/api/withdraw` | 接收 `storm_notice_id`、`vessel_imos`、`quay_codes`、`reason` |
| `POST` | `/api/compact` | 接收可选 `retain_recent_epochs`、`pinned_epoch_ids`、`expected_lock_version` |
| `POST` | `/api/verify` | 接收可选 `evidence_output_path`，返回 `ReplayAuditReport` |

## 4. 原子 JSON 落盘协议

撤单凭证与全量重放审计证据均经由 `core.quay_wal_store.write_json_atomic` 写入：先在目标文件同目录创建临时文件并写入 UTF-8 规范排序 JSON，依次执行 `flush()` 与 `os.fsync(fd)`，最后通过 `os.replace()` 原子替换目标路径，避免中途异常产生半截 JSON 文件。
