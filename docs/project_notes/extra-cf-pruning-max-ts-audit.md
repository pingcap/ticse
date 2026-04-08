# EXTRA_CF Pruning `max_ts` 审计

- 基线 commit：`9dee759ab4`
- 日期：2026-04-07
- 相关：`docs/project_notes/extra-cf-pruning.md`

## 结论

在已审计的代码路径中，`max_ts` 作为 pruning 的安全上界是可靠的。
没有发现导致 false-negative conflict check 的 bug。
当前所有不精确性（rollback inflation、stable equality 保守处理、跨 CF 聚合）
都偏向"多扫"而非"漏扫"。

`max_ts` 并不打算精确表达"最高 conflict commit_ts"；它只是一个保守上界，
这对 pruning 的安全性已经足够。

## 安全性质

Pruning 需要的性质比"精确等于最高非 rollback 的 conflict commit_ts"弱得多。
实际只需要：

> 对于任何被 prune 的 source S，S 中不存在 `version > threshold` 的
> EXTRA_CF 记录。

等价地说：`source.max_ts` 必须是该 source 内所有 EXTRA_CF entry `version`
的上界。

由此得到两个推论：

1. **rollback inflation 不影响安全性**——rollback 写入 `version = start_ts`，
   只会把 `max_ts` 抬高，导致多扫，不会漏扫。
2. **跨 CF 聚合不影响安全性**——更粗粒度的上界同样只让更多 source 存活。

## 数据流

### 写入：rfstore 设定 `version`

文件：`components/rfstore/src/store/apply.rs`

| 路径 | `version` | `user_meta` |
|------|-----------|-------------|
| `commit_lock` | `commit_ts` | `UserMeta::new(start_ts, commit_ts)` |
| `rollback` | `start_ts` | `UserMeta::new(start_ts, 0)` |
| `exec_txn_file_ref` (commit) | `commit_ts` | 同上 |
| `exec_txn_file_ref` (rollback) | `start_ts` | 同上 |

读侧解码一致：`commit_ts == 0` → Rollback（取 `start_ts`），否则 Lock（取
`commit_ts`）。

### 写入：memtable 维护 `data_max_ts`

文件：`components/kvengine/src/table/memtable/skl.rs`

`SkipList::put_batch_impl` 遍历 batch 中的非 delete entry，取
`max(entry.version)` 作为 `batch_max_ts`，最后通过 `Ordering::Release` 写入
`self.data_max_ts`。读侧用 `Ordering::Acquire`。

注意：delete entry 不参与 `data_max_ts`；EXTRA_CF 记录是 put，所以会参与。

**`SkipListExt` 的 txn-file 叠加**
（文件：`skl_ext.rs`）

`data_max_ts()` 返回 `max(skiplist.data_max_ts(), first_txn_file.version())`。
但 EXTRA_CF pruning 直接读取的是 `mem_tbl.get_cf(EXTRA_CF).data_max_ts()`，
不经过 WRITE_CF txn-file 聚合，因此 txn-file 路径不在 EXTRA_CF pruning 的
关键链路上。

**`CfTable::data_max_ts` 的跨 CF 聚合**
（文件：`cftable.rs`）

返回 `max(write_cf, extra_cf)` 的上界（忽略 LOCK_CF）。这是粗粒度值——如果
用它做 per-CF pruning 会让 WRITE_CF 活动误抬 EXTRA_CF 的阈值。
Pruning helper **没有**使用这个聚合值。

### 写入：flush 传播

文件：`components/kvengine/src/flush.rs`

- 普通 flush：`flush.set_max_ts(m.data_max_ts())`
- Initial flush：`initial_flush.set_max_ts(flush.max_ts)`

Flush 只搬运已有上界，不会缩小。

### 写入：SST builder 维护 per-table `max_ts`

文件：`components/kvengine/src/table/sstable/builder.rs`

`Builder::add` 用 `val.version` 更新 `self.max_ts`，最终写入
`SsTableCore.max_ts`。

L0 聚合（`l0table.rs` `compute_smallest_biggest`）和 stats 聚合
（`stats.rs` `max_ts_by_cf`）只考虑 WRITE_CF / EXTRA_CF，忽略 LOCK_CF。
这些聚合值用于 shard stats，不直接用于 per-source pruning 判断。

### 写入：metadata 传播

文件：`components/kvengine/src/meta.rs`

- `apply_flush`：`self.max_ts = max(self.max_ts, flush.max_ts)`
- `apply_initial_flush`：`new_meta.max_ts = max(new_meta.max_ts, self.max_ts)`
- snapshot build：`snap.set_max_ts(self.max_ts)`

传播使用 `max(...)`，单调不减。

### 写入：shard-global `max_ts`

文件：`components/kvengine/src/shard.rs`

`Shard::get_max_ts` 可能返回非最新值（代码注释明确说明）。
Pruning helper **没有**使用它。

### 读取：pruning helper

文件：`components/kvengine/src/read.rs`

`build_pruned_extra_cf_iter` → `collect_cf_iters_above_ts`：

| source 类型 | 读取的 `max_ts` | prune 条件 |
|-------------|-----------------|------------|
| writable memtable | （不检查） | **永不 prune** |
| frozen memtable | `mem_tbl.get_cf(EXTRA_CF).data_max_ts()` | `<= threshold` |
| L0 | CF-specific `SsTable.max_ts` | `<= threshold` |
| stable (整层) | `LevelHandler.max_ts` | `< threshold`（仅无 key bound 时） |
| stable (逐表) | `SsTable.max_ts` | `< threshold` |

关键设计点：

- Writable memtable（`mem_tbls[0]`）永不 prune，因为 `data_max_ts` 在
  `put_batch_impl` 中晚于 entry 插入更新，存在理论 TOCTOU 窗口。
  Frozen memtable 不可变，不存在此问题。
- 读取的都是 **source-local、per-CF** 的值
- 不依赖 `Shard::get_max_ts()`
- 不依赖 `CfTable::data_max_ts()`（跨 CF 聚合）
- stable 在 equality 边界保守保留（`max_ts == threshold` 时不 prune）

## 不变量与测试覆盖

| # | 不变量 | 直接测试 |
|---|--------|----------|
| 1 | EXTRA_CF `version` 语义一致：committed → `commit_ts`，rollback → `start_ts` | `test_build_pruned_extra_cf_iters_keeps_rollback_only_source_with_inflated_max_ts` |
| 2 | memtable `data_max_ts` ≥ 其中所有非 delete entry 的 `version` | `test_data_max_ts_uses_highest_txn_file_version`，`test_build_pruned_extra_cf_iters_uses_per_cf_memtable_max_ts` |
| 3 | per-table `SsTable.max_ts` ≥ 该表内所有 entry 的 `version` | `test_build_pruned_extra_cf_iters_prunes_old_sources`，`test_build_pruned_extra_cf_iters_keeps_only_l0_survivor_above_threshold` |
| 4 | 传播路径只保留或抬高上界（`max(...)` 语义） | `test_refresh_stats_with_memtables` |
| 5 | pruning helper 读取 source-local、per-CF 值 | `test_build_pruned_extra_cf_iters_uses_per_cf_memtable_max_ts` |
| 6 | 比较边界保守（frozen memtable/L0 `<=`，stable `<`） | `test_build_pruned_extra_cf_iters_keeps_stable_source_when_max_ts_equals_threshold` |
| 7 | writable memtable 永不 prune | `test_build_pruned_extra_cf_iters_never_prunes_writable_memtable` |

完整测试列表（`components/kvengine/src/tests/mod.rs` 除非另注）：

- `test_build_pruned_extra_cf_iters_never_prunes_writable_memtable`
- `test_build_pruned_extra_cf_iters_prunes_old_sources`
- `test_build_pruned_extra_cf_iters_uses_per_cf_memtable_max_ts`
- `test_build_pruned_extra_cf_iters_keeps_rollback_only_source_with_inflated_max_ts`
- `test_build_pruned_extra_cf_iters_keeps_stable_source_when_max_ts_equals_threshold`
- `test_build_pruned_extra_cf_iters_keeps_only_l0_survivor_above_threshold`
- `test_build_pruned_extra_cf_iters_keeps_only_memtable_survivor_at_threshold_plus_one`
- `test_build_pruned_extra_cf_iters_keeps_only_stable_survivor_above_threshold`
- `test_build_pruned_extra_cf_iters_skips_non_overlapping_l0_from_candidates`
- `test_build_pruned_extra_cf_iters_keeps_l0_source_with_mixed_timestamps`
- `test_build_pruned_extra_cf_iters_keeps_stable_source_with_mixed_timestamps`
- `test_build_pruned_extra_cf_iters_concatenates_multiple_stable_survivors`
- `test_build_pruned_extra_cf_iters_matches_full_scan_randomized`
- `test_refresh_stats_with_memtables`
- `test_data_max_ts_uses_highest_txn_file_version`（`skl_ext.rs`）

## 证明草稿

设 S 为一个可能被 prune 的 source，T 为 threshold，v 为 S 中某条 EXTRA_CF
记录的 `version`。需要排除的坏情况：`v > T` 但 S 被 prune。

**writable memtable**：永不 prune（不变量 7），不需要证明。

**frozen memtable**：prune 条件为 `data_max_ts <= T`。
Frozen memtable 不可变，不变量 2 成立：`data_max_ts >= v`。
若 `v > T`，则 `data_max_ts > T`，prune 条件为假。

**L0**：prune 条件为 `SsTable.max_ts <= T`。
由不变量 3，`max_ts >= v`。同理。

**stable**：prune 条件为 `max_ts < T`（严格小于）。
由不变量 3，`max_ts >= v`。若 `v > T`，则 `max_ts > T`，`max_ts < T` 为假。
整层 prune 同理，因为 `level.max_ts >= tbl.max_ts >= v`。

四种情况下，包含 `v > T` 记录的 source 都不会被 prune。 ∎

## 已知不精确性

这些都是"多扫不漏扫"的保守行为：

1. **Rollback inflation**：rollback 写 `version = start_ts`，可能让一个只有
   rollback 的 source 的 `max_ts` 被抬高，阻止本可 prune 的 source 被 prune。
2. **Stable equality 保留**：`max_ts == threshold` 时保留，比 memtable/L0
   的 `<=` 更保守。
3. **跨 CF 聚合（未被 pruning 使用）**：`CfTable::data_max_ts()` 和部分 stats
   路径合并了 WRITE_CF 和 EXTRA_CF。这些值用于 shard 级别 stats，不用于
   per-source pruning，但如果未来误用会导致精度损失。

## 已修复的问题

**Writable memtable TOCTOU**：`put_batch_impl` 先将 entry 插入 skiplist，再
更新 `data_max_ts`（`skl.rs:328→339`）。理论上并发 reader 可能在此窗口内读到
旧的 `data_max_ts`。修复方式：`collect_cf_iters_above_ts` 跳过 writable
memtable（`mem_tbls[0]`）的 max_ts 检查，永不 prune（不变量 7）。

## 局限性

1. **Shard split/merge**：无专门单测验证 split/merge 期间 per-CF max_ts 的
   正确性。`refresh_states` 从当前数据重算，不存在明显的 reset 路径，但缺乏
   直接测试。

2. **审计方法**：本文基于静态代码审查和单测，不是形式化验证。不变量的成立
   依赖对代码路径的人工追踪。
