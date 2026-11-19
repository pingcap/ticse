# FTS 可观测性统计契约

状态：O0 统计契约已评审通过。

## 摘要

本文档定义 CSE、TiDB 和 TiDB Cloud 监控层共同遵循的全文搜索（FTS）
统计契约。FTS 的 `EXPLAIN ANALYZE`、慢查询字段、Statement Summary、
监控指标、面板和告警都依赖这份契约。

首期实现只暴露当前执行引擎能够准确、低成本采集的统计数据。CSE 目前会将
参与计分的文本匹配和已下推的过滤条件统一转换为一个 Tantivy BooleanQuery。
Tantivy 只返回完整组合查询接受的文档，不提供过滤前的文本命中数、
逐文档过滤评估次数或过滤部分的独立耗时。因此，O1 阶段不能用推算值冒充这些
暂时无法采集的指标。

## 目标

- 为每个对外暴露的 FTS 统计字段定义稳定语义和聚合规则。
- 以 CSE 产生的同一份执行摘要作为 TiDB 各诊断入口的数据源。
- 保证 CSE、TiDB 和 `tipb` 滚动升级时向前、向后兼容。
- 避免在逐文档热路径中操作 Prometheus 指标。
- 限制指标标签基数，不泄露查询文本。

## 非目标

- 定义 SQL 物理执行计划形态或优化器代价模型。
- 增加 term 级优化器统计信息。
- 在 O1 阶段剖析 Tantivy 内部 Boolean scorer。
- 将表 ID、索引 ID、parser 参数或查询文本暴露为指标标签。



## 当前执行模型

- `FtsQueryInfo.match_expr` 会被转换为一棵可执行的 Tantivy 查询树。
- 过滤叶子使用 `FtsScoreMode::Filter`，但仍然属于同一个 BooleanQuery。
- `IndexReader::search_new` 只返回完整查询树接受的文档。
- `FtsIndexReader` 合并 FTS L0、L1、L2 和 delta source 的命中结果，
并处理跨 source 的 MVCC 可见性。
- 未被持久化索引覆盖的行由条件式 `FtsBruteForceCondReader` 评估；索引读取链路
不可用时由 full fallback `FtsBruteForceReader` 评估。fallback 结果与索引结果合并后，
最后执行 row-store join。
- CSE FTS reader 通过独立的 `FtsRuntimeStats` 采集并聚合运行统计，统计结果通过
`ExecuteStats` 和 `ExecutorExecutionSummary` 传递到 TiFlash、TiDB。产品入口使用
单独的展示字段名，不直接暴露底层协议字段名。

关键代码路径：

- 查询转换：`components/clara_fts/src/query/tantivy_query.rs`
- Tantivy 查询：`components/clara_fts/src/index_reader.rs`
- 跨层命中合并：`components/kvengine/src/table/fts/reader/index.rs`
- Reader 运行统计：`components/kvengine/src/table/fts/stats.rs`
- 索引结果与 fallback 合并：`components/kvengine/src/read.rs`
- Cop 执行摘要：`components/tidb_query_common/src/execute_stats.rs` 和
`components/tidb_query_executors/src/runner.rs`



## 统计边界

以下定义是 O1 阶段必须遵守的规范。


| 字段                                | 单位      | 定义                                                                                                                                                                                                                                             | CSE 聚合                                                                           | TiDB 聚合                                                                     |
| --------------------------------- | ------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------- | --------------------------------------------------------------------------- |
| `shard_count`                     | shard 次 | 本次 FTS 执行涉及的 shard 总数。索引加条件式 fallback 路径和 full fallback 路径都计入；即使 shard 没有输入行也计 1。                                                                                                                                                              | 每个实际执行的 shard reader 实例加 1，再使用普通加法求和。                                            | 跨 Cop task、跨 FTS 计划节点求和。                                                    |
| `shard_query_time_sum_ns`         | 纳秒      | 每个 shard 最外层 FTS reader 的累计活跃执行时间之和。单个 shard 累计其每次 `try_read_block` 从进入到成功或错误返回的完整耗时，覆盖索引路径、merge + MVCC、fallback 处理、回表以及结果物化；不包含相邻调用之间等待上游继续取数的时间，也不包含 reader 构造、预取或调用方保存范围参数的时间。底层物理 range seek 和首批预读属于真实查询工作，延迟到首次 `try_read_block` 内执行并计时。 | 每个 shard 只在最外层 reader 计时，再使用普通加法求和；不能在嵌套 reader 重复增加。                            | 跨 Cop task、跨 FTS 计划节点求和。这是累计的 shard 活跃时间，可能大于 SQL 墙钟时间。                     |
| `tantivy_index_count`             | 实例次     | 实际参与查询的 Tantivy index 实例次数。每个进入 `FtsIndexReader::collect_hits` 查询循环并调用 `search_new` 的 `SearchSource` 计 1，包括 L0、L1、L2 和 delta source；被范围裁剪或未构造成 `SearchSource` 的实例不计入。                                                                          | 在调用每个 source 的 `search_new` 前加 1，再使用普通加法求和。                                      | 跨 Cop task、跨 FTS 计划节点求和。                                                    |
| `index_query_time_sum_ns`         | 纳秒      | 每个 shard 执行 FTS 索引路径的耗时之和。单个 shard 的计时包含加载或构建 delta FTS source、执行完整 Tantivy 查询、处理索引命中的 MVCC，以及构造索引结果 Block；不包含 `FtsBruteForceReader`、`FtsBruteForceCondReader` 的文档评估和最终 row-store join。                                                        | 每个实际启动索引路径的 shard 产生一个耗时样本；同一 executor 内使用普通加法求和。                                | 跨 Cop task、跨 FTS 计划节点求和。这是累计的 shard 工作时间，可能大于 SQL 墙钟时间。                     |
| `index_hit_count`                 | 行       | 完整下推查询、范围检查和索引 source 间 MVCC 处理之后，`FtsIndexColumnarReader::read` 成功返回的索引行数。按 child reader 返回边界计数，不跟踪 `ColumnarMergeReader` 的精确消费量；上游提前结束时，已返回到 Merge 缓冲区但尚未被消费的行仍计入。                                                                                           | 普通加法求和。                                                                          | 跨 Cop task、跨 FTS 计划节点求和。                                                    |
| `unindexed_read_count`            | 行       | 未索引 child reader 的 `read` 成功返回给 `FtsUnindexedReader` 的版本行数。条件式 fallback 中这些行进入 Merge 时 score 为 NULL；full fallback 中所有成功返回的版本行都计入。按 child reader 返回边界计数，不跟踪 Merge 的精确消费量；已返回到 Merge 缓冲区但尚未被消费的行仍计入。                                                       | 普通加法求和。                                                                          | 跨 Cop task、跨 FTS 计划节点求和。                                                    |
| `unindexed_read_time_sum_ns`      | 纳秒      | `FtsUnindexedReader` 调用未索引 child reader 的 `seek` 和 `read` 的累计耗时。包含 range seek、首批预读和后续 Block 读取，以及调用返回错误前已发生的时间；不包含未索引 Block 在上层缓冲的时间、Merge 排序、MVCC 过滤、fallback 评估和回表。                                                         | 每次实际调用未索引 child 的 `seek` 或 `read` 都计时，再使用普通加法求和。                                | 跨 Cop task、跨 FTS 计划节点求和。这是 `merge_mvcc_time_sum_ns` 的子集，不能与其相加。             |
| `fallback_eval_count`             | 行       | full fallback `FtsBruteForceReader` 和条件式 `FtsBruteForceCondReader` 中实际调用 brute-force evaluator 的行数。条件路径中携带非 NULL score 的索引行不计入。                                                                                                                | 普通加法求和。                                                                          | 跨 Cop task、跨 FTS 计划节点求和。                                                    |
| `fallback_eval_time_sum_ns`       | 纳秒      | `FtsBruteForceReader` 和 `FtsBruteForceCondReader` 的累计 self time。包含识别待评估行、`document_builder.build`、`BruteScoredSearcher::evaluate_document`、匹配过滤、score 处理、本地 TopK 缓冲与选择以及结果裁剪或输出；不包含对 inner reader 的读取时间。调用返回错误前已经发生的 self time 也计入。            | 每个 fallback reader 暂停统计 inner reader 耗时，只将自身处理片段使用普通加法累计。                        | 跨 Cop task、跨 FTS 计划节点求和。                                                    |
| `fallback_match_count`            | 行       | `fallback_eval_count` 中 brute-force evaluator 返回 `DocumentEvaluation::Match` 的行数。必须在 TopK 或最终输出裁剪之前统计；覆盖 full fallback 和条件式 fallback。                                                                                                          | 普通加法求和。                                                                          | 跨 Cop task、跨 FTS 计划节点求和。                                                    |
| `merge_mvcc_time_sum_ns`          | 纳秒      | 从读取 `ColumnarMergeReader` 开始，到 `ColumnarMvccReader` 完成可见性过滤并返回 Block 为止的累计耗时。包含各 child reader 的读取时间，不包含后续 brute-force 文档评估和 row-store join。                                                                                                    | 每次 merge + MVCC 调用的耗时使用普通加法求和。                                                   | 跨 Cop task、跨 FTS 计划节点求和。这是 inclusive time，不能与 `index_query_time_sum_ns` 相加。 |
| `merge_mvcc_output_count`         | 行       | `ColumnarMvccReader` 完成 read-ts、重复版本、删除标记和 handle range 处理后，实际交给 `FtsBruteForceReader` 或 `FtsBruteForceCondReader` 的可见行数。                                                                                                                      | 普通加法求和。                                                                          | 跨 Cop task、跨 FTS 计划节点求和。                                                    |
| `fts_candidate_count`             | 行       | FTS reader 向父节点实际输出的候选行数。在条件式路径启用本地 TopK 时，于该 TopK 之后统计；未启用本地 TopK 时，于匹配过滤之后统计。条件式路径中也等于交给 `FtsJoinReader` 的候选行数；是否发生同等数量的 row-store lookup 取决于 `requires_row_lookup`。不会为了估算上游提前终止后本可输出的行而继续扫描。                                                | 普通加法求和。                                                                          | 跨 Cop task、跨 FTS 计划节点求和。                                                    |
| `used_row_lookup`                 | 布尔值     | 是否至少实际调用过一次 `FtsJoinReader::load_row_value`。应在调用前设置；无论结果为 Found、NotFound、Deleted 或错误，都表示已经尝试回表。仅有 `requires_row_lookup = true` 但没有输出行时仍为 false。                                                                                                | 逻辑 OR。                                                                           | 跨 Cop task、跨 FTS 计划节点逻辑 OR。                                                 |
| `row_lookup_time_sum_ns`          | 纳秒      | 实际调用 `FtsJoinReader::load_row_value` 的累计耗时。单次计时从调用前开始，到该调用成功或返回错误为止；包含 row key 构造、row-store iterator seek 和版本定位，以及必要的 Blob value 读取与解密；不包含 inner reader、行解码和投影物化。未发生回表及 full fallback `FtsBruteForceReader` 路径贡献 0。                            | 每次实际调用 `load_row_value` 的耗时使用普通加法求和，包括调用返回错误前已经发生的时间。                            | 跨 Cop task、跨 FTS 计划节点求和。                                                    |
| `full_fallback_shard_count`       | shard 次 | `shard_count` 中走 full fallback、完全没有启动索引路径的 shard 数。当前 full fallback 由 `FtsBruteForceReader` 实现；使用 `FtsBruteForceCondReader` 的条件式 fallback shard 不计入。                                                                                           | full fallback reader 实例加 1，再使用普通加法求和。                                            | 跨 Cop task、跨 FTS 计划节点求和。                                                    |
| `full_fallback_query_time_sum_ns` | 纳秒      | `shard_query_time_sum_ns` 中属于 full fallback shard 的累计活跃执行时间。计时边界与 `shard_query_time_sum_ns` 完全相同；当前由 `FtsQueryStatsReader` 包裹 `FtsBruteForceReader` 并累计每次 `try_read_block` 的耗时。                                                                | 每个 full fallback shard 在最外层 reader 同时增加 shard 总耗时和 full fallback 子集耗时，再使用普通加法求和。 | 跨 Cop task、跨 FTS 计划节点求和。                                                    |
| `query_token_count`               | token   | 单个 FTS 计划节点的查询表达式经实际 parser/analyzer 处理后产生的查询 token 数。它是查询属性，同一节点下各 shard 和 Cop task 的值必须相同；不包含查询文本，也不表示索引文档 token 数。                                                                                                       | 每个执行摘要可重复携带同一个值；节点内取一个有效值并校验其他上报值一致，禁止按 shard 求和。                          | EXPLAIN 节点内取一个值；慢查询在不同 FTS 计划节点之间求和为 `Fts_total_tokens`。                    |


除 `query_token_count` 和 `used_row_lookup` 外，所有计数器使用 `u64` 和普通加法聚合。
`query_token_count` 在同一 FTS 计划节点内取一个值并校验一致，`used_row_lookup` 使用
逻辑 OR。内部耗时统一使用纳秒。TiDB 可以按可读单位展示耗时，但写入 Prometheus 前
必须转换为秒。

### 调用链路与计时范围

时间字段统计的是 **单个 shard 上 FTS reader 栈的累计活跃时间**，不是 SQL 或计划节点
墙钟。跨 Cop task、跨 shard 只做普通加法，因此求和可以大于端到端耗时。

上游 Coprocessor / TableScan 对最外层 reader 多次调用 `try_read_block`。相邻调用之间
等待上游继续取数、reader 构造、`prefetch`、以及调用方只保存 range 参数的时间都不计入。
`FtsMergeMvccReader` 把真正的 range seek 和首批预读推迟到首次 `try_read_block`，因此
那部分工作同时落入 `merge_mvcc_time_sum_ns` 和 `shard_query_time_sum_ns`。

#### 条件式路径（索引 + 条件 fallback + 回表）

当前生产默认路径。`FtsQueryStatsReader` 包裹 `FtsJoinReader`。时间范围画在调用栈左侧：
竖线覆盖到哪些层，对应字段就统计哪些层。`fallback_eval` 和 `row_lookup` 是 self time，
竖线只停在本层，不进入 inner。

```text
┌─ shard_query_time_sum_ns ─────────────────────────────────────────
│  整个调用链：Σ 每次 try_read_block 进出墙钟
│
│  FtsQueryStatsReader
│  │  shard_count 构造时 +1
│  │
│  └─ FtsJoinReader
│     │
│     ├─┐ row_lookup_time_sum_ns
│     │ │ 仅本层 load_row_value，不含 inner
│     │ │ used_row_lookup 在首次调用前设为 true
│     │ │ 解码 / 默认值 / 投影物化没有独立字段，但仍在 shard_query 内
│     ├─┘
│     │
│     └─ FtsBruteForceCondReader
│        │
│        ├─┐ fallback_eval_time_sum_ns
│        │ │ 仅本层 self time，不含 inner 读取
│        │ │ 识别待评估行、document_builder.build、evaluate_document、
│        │ │ 匹配过滤、score、本地 TopK、结果裁剪或输出
│        │ │ fts_candidate_count：启用本地 TopK 时在 TopK 之后，
│        │ │                      否则在匹配过滤之后
│        ├─┘
│        │
│        └─ FtsMergeMvccReader
│           │
│           ├─┐ merge_mvcc_time_sum_ns
│           │ │ inclusive，含以下全部 child 读取
│           │ │ merge_mvcc_output_count = 交给 CondReader 的可见行
│           │ │
│           │ │ └─ ColumnarMvccReader
│           │ │    └─ ColumnarMergeReader
│           │ │       ├─ FtsIndexColumnarReader
│           │ │       │  │
│           │ │       │  ├─┐ index_query_time_sum_ns
│           │ │       │  │ │ 首次 load：构建/加载 delta、完整 Tantivy 查询、
│           │ │       │  │ │ 索引命中 MVCC、构造 Block
│           │ │       │  │ │ tantivy_index_count：每个实际 search_new 的
│           │ │       │  │ │                      SearchSource
│           │ │       │  │ │ index_hit_count：本 reader 成功返回的索引行
│           │ │       │  ├─┘
│           │ │       │
│           │ │       └─ FtsUnindexedReader
│           │ │          ├─┐ unindexed_read_time_sum_ns
│           │ │          │ │ 调用 child seek/read 的累计耗时
│           │ │          │ │ 含首批预读；不含上层缓冲、Merge 排序和 MVCC 过滤
│           │ │          ├─┘
│           │ │          └── unindexed_read_count：child read 成功返回的未索引版本行
│           │ │              （条件式路径中这些行的 score 为 NULL）
│           ├─┘
│
└───────────────────────────────────────────────────────────────────
```

完整消费一个 shard 时，累计活跃时间的包含关系如下。色条宽度只是示意，不代表真实比例。

```text
shard_query_time_sum_ns
├──────────────────────────────────────────────────────────────────────┤
│ merge_mvcc_time_sum_ns (inclusive)   │ fallback_eval │ lookup │ 其余 │
├──────────────────────────────────────┼───────────────┼────────┼──────┤
│ index_query │ unindexed_read + merge  │   self time   │load_row│ Join │
│             │ 排序 + MVCC 过滤        │               │ value  │解码投影│
└─────────────┴────────────────────────┴───────────────┴────────┴──────┘

包含：index_query ⊂ merge_mvcc ⊂ shard_query；unindexed_read ⊂ merge_mvcc
并列：fallback_eval ∥ row_lookup ∥ Join 其余，三者都 ⊂ shard_query
因此 merge_mvcc 不能与 index_query 或 unindexed_read 相加；阶段字段之和也不能精确
还原 shard_query。
```

启用本地 TopK 时，CondReader 会在 **第一次** `try_read_block` 内把 inner 读完再输出；
后续调用主要是从 TopK 缓冲取数并回表。`shard_query_time_sum_ns` 和各阶段字段都是多次
调用的累计值。

#### Full fallback 路径

索引路径不可用时，`FtsQueryStatsReader` 直接包裹 `FtsBruteForceReader`。该 shard 的
每次 `try_read_block` 耗时同时计入 `shard_query_time_sum_ns` 和
`full_fallback_query_time_sum_ns`。

```text
┌─ shard_query_time_sum_ns ≡ full_fallback_query_time_sum_ns ───────
│  同一段 try_read_block 计时；full_fallback_shard_count 加 1
│
│  FtsQueryStatsReader
│  │
│  └─ FtsBruteForceReader
│     │
│     ├─┐ fallback_eval_time_sum_ns
│     │ │ 仅本层 self time，不含 inner 读取
│     │ │ 全部可见行进入 evaluator；fts_candidate_count 在匹配过滤之后
│     │ │ 没有 FtsJoinReader：used_row_lookup = false，row_lookup_time = 0
│     ├─┘
│     │
│     └─ FtsMergeMvccReader → ColumnarMvccReader → ColumnarMergeReader
│        │
│        ├─┐ merge_mvcc_time_sum_ns（inclusive，含 child）
│        │ │ └─ FtsUnindexedReader
│        │ │    child seek/read 耗时计入 unindexed_read_time_sum_ns
│        │ │    child read 成功返回的行计入 unindexed_read_count
│        │ │    无 index_query / tantivy_index_count / index_hit_count
│        ├─┘
│
└───────────────────────────────────────────────────────────────────
```

```text
shard_query_time_sum_ns  ≡  full_fallback_query_time_sum_ns
├──────────────────────────────────────────────────────────┤
│ merge_mvcc_time_sum_ns (inclusive) │ fallback_eval self  │
│ └─ unindexed_read_time_sum_ns      │                     │
└────────────────────────────────────┴─────────────────────┘
```

#### 行数沿链路收缩

```text
Tantivy search_new × N                 → tantivy_index_count
        │ 索引结果经过 final TopK
        ▼
FtsIndexColumnarReader ── index_hit_count ──┐
FtsUnindexedReader ── unindexed_read_count ──┤
                  └── unindexed_read_time_sum_ns（child seek/read）
        两个 count 均在 child read 成功返回时增加；可能包含 Merge 预取但未消费的行
                                            ▼
                                 ColumnarMergeReader
                                            ▼
                                 ColumnarMvccReader
                                            ▼
                              merge_mvcc_output_count
                     ┌──────────────────────┴──────────────────────┐
              score 非 NULL（索引命中）                    score NULL
                                                      fallback_eval_count
                                                                ▼
                                                       fallback_match_count
                     └──────────────────────┬──────────────────────┘
                                            ▼
                    TopK 前合格行（派生，不单独上报）
                     = merge_mvcc_output_count
                       - fallback_eval_count
                       + fallback_match_count
                                            ▼  条件式且 0 < top_k < 50,000 时做本地 TopK
                              fts_candidate_count
                                            ▼
                                 FtsJoinReader（仅条件式路径）
                              used_row_lookup / row_lookup_time
```

### 未索引读取耗时

`unindexed_read_time_sum_ns` 只覆盖 `FtsUnindexedReader` 对 child reader 的 `seek` 和
`read` 调用。它是 `merge_mvcc_time_sum_ns` 的子集，用于区分未索引存储读取与 Merge
排序、MVCC 过滤等其他工作；两者不能相加。

`unindexed_read_count` 在 child `read` 成功返回时增加，因此可能包含已经预读到 Merge
缓冲区、但因上游提前停止而未被消费的行。`unindexed_read_time_sum_ns` 还包含 `seek`、
返回 0 行的读取和错误返回前的耗时；不要用两者相除解释为单行读取延迟。

### 索引查询耗时

`index_query_time_sum_ns` 表示索引路径的累计工作时间，不是纯 Tantivy
`search_new` 耗时，也不是 SQL 或计划节点的墙钟耗时。启动索引路径的 shard 数由
`shard_count - full_fallback_shard_count` 计算。各 shard 可以并行执行，因此：

- 平均 shard 索引查询耗时由
`index_query_time_sum_ns / (shard_count - full_fallback_shard_count)` 计算；当差值
为 0 时该值不可用，不能展示为 0。
- 语句端到端耗时继续使用 TiDB 现有执行耗时统计，不能用累计 shard 耗时代替。
- 累计值和平均值都不能反映最慢 shard。若后续需要分析并行查询的尾延迟，应增加
独立的最大 shard 耗时字段，不能从这两个字段推导。

`index_hit_count` 与 `index_query_time_sum_ns` 都属于索引路径，都不包含 fallback 和
最终 row-store join，但二者不是逐行一一对应。索引查询会一次性物化命中结果；遇到
上游提前结束时，`index_query_time_sum_ns` 已包含全部查询工作，而 `index_hit_count`
只记录 `FtsIndexColumnarReader::read` 已经返回的部分，其中可能包含 Merge 预取但尚未
消费的行，尚留在该 reader 内且未返回的行不计入。累计耗时还包含 source 准备、零命中
shard、未成为最终命中的候选文档处理等成本。因此
`index_query_time_sum_ns / index_hit_count` 只能作为“每个最终索引命中的平均索引路径
成本”；当命中数为 0 时该值不可用，且任何情况下都不能将其展示为单条命中的查询
延迟。

### 完整 shard 查询耗时

`shard_query_time_sum_ns` 直接统计最外层 FTS reader 的活跃执行时间。实现使用
`FtsQueryStatsReader` 包裹具体路径：条件式路径包裹 `FtsJoinReader`，full fallback
路径包裹 `FtsBruteForceReader`。计时覆盖每次 `try_read_block` 的完整调用，并在多次
调用之间累计；上游处理返回 Block 的时间不属于该 shard 的 FTS 执行，因此不计入。

summary 完整且 `shard_count > 0` 时，平均完整 shard 查询耗时为：

```text
shard_query_time_sum_ns / shard_count
```

该平均值不是 SQL 或计划节点墙钟耗时，因为不同 shard 可以并行执行。累计值也不能
推导最慢 shard；尾延迟应使用每个 shard 完成时记录的 histogram。

`full_fallback_query_time_sum_ns` 是完整 shard 查询耗时中可直接聚合的子集。summary
完整且 `full_fallback_shard_count > 0` 时，平均 full fallback shard 查询耗时为：

```text
full_fallback_query_time_sum_ns / full_fallback_shard_count
```

summary 完整且 `shard_count > full_fallback_shard_count` 时，条件式路径的平均 shard
查询耗时也可以派生：

```text
(shard_query_time_sum_ns - full_fallback_query_time_sum_ns)
  / (shard_count - full_fallback_shard_count)
```

必须满足 `full_fallback_query_time_sum_ns <= shard_query_time_sum_ns` 和
`full_fallback_shard_count <= shard_count`。summary 为 partial 或相应分母为 0 时，不
生成平均值。

现有阶段字段用于解释完整 shard 查询耗时，但不能代替它：

- `index_query_time_sum_ns` 已嵌套在 `merge_mvcc_time_sum_ns` 中，不能再次相加。
- `merge_mvcc_time_sum_ns`、`fallback_eval_time_sum_ns` 和
`row_lookup_time_sum_ns` 覆盖主要阶段，但不包含 `FtsJoinReader` 的行解码、默认值填充
和投影物化等非回表处理。
- 因此完整 shard 查询耗时必须直接统计，不能由阶段字段精确推导。



### merge + MVCC 阶段

这个阶段位于索引结果与未索引数据合并之后、brute-force 文档评估之前：

```text
索引命中（Score 非 NULL） + 未索引版本行（Score 为 NULL）
  -> ColumnarMergeReader
  -> ColumnarMvccReader
  -> FtsBruteForceCondReader
```

full fallback 路径也经过 `ColumnarMergeReader -> ColumnarMvccReader -> FtsBruteForceReader`，因此同样上报这组字段。

`merge_mvcc_time_sum_ns` 首期采用 inclusive time：计时覆盖
`ColumnarMvccReader::try_read_block` 对 `ColumnarMergeReader` 及其 child reader 的读取，
以及随后的 MVCC 过滤。这能准确表达 brute force 开始前实际等待了多久，但会包含
`FtsIndexColumnarReader` 首次读取时发生的索引查询。因此：

- `merge_mvcc_time_sum_ns` 与 `index_query_time_sum_ns` 存在重叠，不能相加得到总耗时。
- 平均 shard merge + MVCC 耗时由
`merge_mvcc_time_sum_ns / shard_count` 计算；shard 数为 0 时不可用。
- `full_fallback_shard_count <= shard_count`。两者之差是启动索引路径并使用条件式
fallback 链路的 shard 数。
- full fallback 比例由 `full_fallback_shard_count / shard_count` 计算；shard 数为
0 或 summary 为 partial 时不计算。
- 如果后续需要可相加的 operator self time，应另行实现扣除 child reader 耗时的
exclusive 计时，不能通过两个 inclusive 字段相减推导。

计数必须满足以下关系：

- merge + MVCC 精确消费的输入行数不再上报。`index_hit_count +
unindexed_read_count` 只能派生 child reader 已返回的输入行数；发生预取和上游早停时，
该值可能大于 Merge 实际消费的行数。
- `merge_mvcc_output_count <= index_hit_count + unindexed_read_count`。
- 条件式 fallback 中，`fallback_eval_count <= merge_mvcc_output_count`；只有 score
为 NULL 的可见行进入 brute-force evaluator。
- `fallback_match_count <= fallback_eval_count`。fallback 命中率由
`fallback_match_count / fallback_eval_count` 计算；评估数为 0 或 summary 为 partial
时不计算。
- TopK 前合格行数不单独上报，在完整且成功的 summary 中由
`merge_mvcc_output_count - fallback_eval_count + fallback_match_count` 派生。
- `fts_candidate_count <= TopK 前合格行数 <= merge_mvcc_output_count`；
不匹配的 fallback 行和 TopK 淘汰行不会进入 FTS 候选输出。

`fallback_match_count` 表示 evaluator 的原始匹配结果，不等于最终由 fallback 路径
输出的候选行数。匹配行仍可能被 TopK 或上游提前终止裁剪；同时
`fts_candidate_count` 还包含携带非 NULL score、无需 fallback 评估的索引行。

`fallback_eval_time_sum_ns` 是 fallback reader 的完整 self time，不与
`fallback_eval_count` 使用相同边界。条件式路径即使没有未索引行，也仍需识别 score
为 NULL 的行，并可能对索引命中执行本地 TopK，因此
`fallback_eval_count = 0` 时该耗时仍可能大于 0。

每个 shard 都会执行全量或条件式 fallback reader。summary 完整且 `shard_count > 0`
时，平均 shard fallback eval 耗时可由以下公式计算：

```text
fallback_eval_time_sum_ns / shard_count
```

该平均值是 fallback reader 的实际 self time，不是每行 evaluator 延迟。由于条件式
TopK 会同时处理索引命中和 fallback 命中，不能用该耗时除以 `fallback_eval_count`
计算平均每行评估耗时。

TopK 前合格行数与 MVCC 输出的差值恰好是 fallback 未匹配行数：

```text
TopK 前合格行数
  = merge_mvcc_output_count - fallback_eval_count + fallback_match_count

merge_mvcc_output_count - TopK 前合格行数
  = fallback_eval_count - fallback_match_count
```

因此无需增加独立的 `pre_topk_count` 字段。

### Tantivy index 实例数

`tantivy_index_count` 统计参与本次执行的 Tantivy index 实例次数，不是 TiDB 元数据中
的 FTS 索引定义数量，也不是 FTS 物理计划节点数。一个 shard 可以包含多个 Tantivy
index；同一个缓存中的 `IndexReader` 被不同查询执行使用时，每次执行分别计数。

在 FTS summary 完整且 `shard_count > full_fallback_shard_count` 时，
`tantivy_index_count / (shard_count - full_fallback_shard_count)` 表示每个索引路径
shard 平均查询的 Tantivy index 数；存在 partial 数据时不计算该值。由于
`index_query_time_sum_ns` 还包含
source 准备、跨 source MVCC 和结果构造，不能用它除以 `tantivy_index_count` 冒充
单个 Tantivy index 的纯查询耗时。若后续需要该耗时，必须在每次 `search_new` 及其
结果迭代边界单独计时。

### `fts_candidate_count` 的含义

`fts_candidate_count` 属于 FTS 过滤阶段，不等于最终 SQL 结果行数：

- 包含索引命中和通过 fallback 评估的行。
- 在 FTS MVCC 可见性处理后统计。
- TopK 前合格行数使用上述公式派生，可用于观察本地 TopK 输入规模。
- 条件式 `FtsBruteForceCondReader` 仅在带分数查询满足
`0 < top_k < TOPK_BUFFER_LIMIT`（当前 `TOPK_BUFFER_LIMIT = 50,000`）时执行本地
全局 TopK；此时 `fts_candidate_count` 是该 TopK 之后实际输出的候选行数。
- 本地 TopK 在各 shard 内独立执行。跨 shard 汇总后的 `fts_candidate_count` 仍可能大于
`top_k`，因为 TiDB 还需要执行全局合并或 TopK。
- `top_k >= TOPK_BUFFER_LIMIT` 时条件式 reader 不执行这层缓冲 TopK；full fallback
`FtsBruteForceReader` 当前也不执行本地 TopK。上述路径的
`fts_candidate_count` 是匹配过滤后实际输出的候选行数，不代表最终 SQL TopK
结果数。
- 不包含被 TiDB 未下推 `Selection` 删除的行。
- 条件式路径在最终 row-store projection join 之前统计；full fallback 路径没有独立的
`FtsJoinReader`，在匹配过滤并保留投影列后统计。
- 上游 `LIMIT` 可能提前停止取数；此字段只记录实际输出的行，不包含尚未访问的
fallback 行。

在条件式路径中，`FtsJoinReader` 从 inner reader 读取
`fts_candidate_count` 行，并保持行数不变地返回；row lookup 找不到数据时也不会
过滤该行。但是，实际调用
`load_row_value` 的次数取决于投影是否需要回表：

- 投影只包含 score 或可以直接从 common handle 恢复的主键列时，
`requires_row_lookup = false`，所有行都跳过 row-store lookup，次数为 0。
- 其他投影令 `requires_row_lookup = true`。生产 FTS 链路中的删除标记已经由
`ColumnarMvccReader` 过滤，不会到达 `FtsJoinReader`；因此完整成功执行时，每个
`FtsJoinReader` 输入行
调用一次 `load_row_value`，次数等于 `fts_candidate_count`。
- full fallback `FtsBruteForceReader` 路径没有 `FtsJoinReader`。

`FtsJoinReader` 内部仍保留对删除标记的防御性处理，但这不是当前生产 FTS reader
链路的正常输入。因此 `fts_candidate_count` 可以解释为条件式路径的
“FtsJoinReader 输入候选行数”；
结合 `requires_row_lookup` 后，也可推导完整成功执行的物理回表次数，无需单独增加
`row_lookup_count`。

`used_row_lookup` 记录实际行为，而不是计划属性：只有执行到 `load_row_value` 调用点
才设为 true。条件式路径中，完整成功执行时可按以下规则解释：

```text
used_row_lookup = requires_row_lookup && fts_candidate_count > 0
```

full fallback `FtsBruteForceReader` 没有 `FtsJoinReader`，因此
`used_row_lookup = false`。

对外的 `fts_row_lookup_rows` 不是新的底层计数器，而是由成对的
`fts_candidate_count` 和 `used_row_lookup` 派生。必须在两者仍属于同一个最细粒度
执行摘要时完成派生，再通过 tipb 内部字段 `row_lookup_count` 向 FTS 计划节点或
SQL 语句汇总。`row_lookup_count` 只是 TiFlash 的派生传输值，CSE 不新增底层计数器：

```text
row_lookup_rows(summary) =
  if summary.used_row_lookup then summary.fts_candidate_count else 0

fts_row_lookup_rows(node) =
  sum(row_lookup_rows(summary) for summary in node)
```

同一 FTS 计划节点的不同 Cop task 使用相同投影，是否需要 row-store lookup 一致；
没有候选行的 task 即使计划要求回表，两个值也都为 0。不同 FTS 计划节点分别计算，
EXPLAIN 不跨节点混合。慢查询在语句级汇总各节点已经派生好的回表行数。

禁止先跨执行路径或跨 FTS 计划节点对 `used_row_lookup` 做逻辑 OR、对
`fts_candidate_count` 求和，再用两者反推回表行数；这种顺序会丢失候选行与回表行为
之间的对应关系。如果某一层会把 full fallback 和条件式回表路径合并到同一个摘要，
也必须在合并前先派生并累加回表行数。

### 查询 token 数

`query_token_count` 是 FTS 查询属性，不是 shard 工作量。它统计单个 FTS 计划节点中
查询词经该节点实际使用的 parser/analyzer 处理后产生的 token 总数。统计必须复用实际
查询构造结果，不能为了可观测性再次执行分词，也不能上报查询文本。

同一个 FTS 计划节点的 query、parser 和 analyzer 配置相同，因此所有 shard 和 Cop task
上报的 token 数必须一致。节点内的聚合语义是“取一个并校验一致”，不是求和：

```text
fts_token_count(node) = one(query_token_count from node summaries)
```

TiDB 可以保存第一个已上报值，后续上报只用于一致性检查。不能用 0 同时表达“未上报”
和“已上报且 token 数为 0”；协议接收端必须使用 optional 字段的 presence 区分二者。
如果同一节点出现不一致值，该节点的 FTS summary 必须标记为无效，不能写入慢查询或
Statement Summary。

`query_token_count` 不在 EXPLAIN ANALYZE 中展示。慢查询在 SQL 语句边界对不同 FTS
计划节点的节点值求和：

```text
Fts_total_tokens(statement) = sum(fts_token_count(node) for each FTS node)
```

同一查询词如果属于两个不同 FTS 计划节点，应按两个节点各自实际执行的 token 数分别
计入；同一节点内部不能因 shard 或 Cop task 数量重复计算。

### 回表耗时

`row_lookup_time_sum_ns` 只统计实际的 `FtsJoinReader::load_row_value` 调用，不统计整个
`FtsJoinReader::try_read_block`。计时必须紧贴 `load_row_value` 调用边界，因此不会包含
inner reader 的索引查询、merge + MVCC、fallback 评估，也不会包含回表后的行解码和
投影物化。

该字段与 `used_row_lookup` 保持一致：没有实际调用 `load_row_value` 时，耗时累计值为
0，标志为 false。调用返回 NotFound、Deleted 或错误时，已经发生的耗时仍应累计，
标志也为 true。

完整成功执行时，对外的平均单行回表耗时可以使用已经按上述规则派生并汇总的
`fts_row_lookup_rows` 作为分母：

```text
fts_row_lookup_time / fts_row_lookup_rows
```

回表行数为 0 时该值不可用。不能直接用未区分执行路径的 `fts_candidate_count` 作为
`row_lookup_time_sum_ns` 的分母。

因此不能仅根据请求中存在 `top_k`，就将 `fts_candidate_count` 解释为
“TopK 行数”。是否经过本地 TopK 取决于实际执行路径；最终 SQL TopK 行数应使用
TiDB 对应计划节点的 `actRows` 判断。

当本地 TopK 确实启用且 reader 被完整消费时，
`派生的 TopK 前合格行数 - fts_candidate_count` 表示本地 TopK 淘汰的行数。如果上游提前
停止消费 TopK 结果，这个差值还包含已进入 TopK 结果集但尚未输出的行，不能再解释
为纯淘汰数。

## 暂缓的过滤统计

产品 spec 提出了以下字段：

- 过滤下推前的 `fts_match_count`
- `fts_filter_eval_count`
- `fts_filter_eval_time`

O1 阶段暂缓实现。当前 Tantivy 组合查询无法按照 spec 中的含义准确采集这些字段：

- 额外执行一次纯文本查询或纯过滤查询会重复搜索工作，仅为了诊断就改变线上性能。
- 过滤子查询返回的文档数不等于过滤评估次数，尤其是在 `AND`、`OR` 和
`NOT` 组合中。
- 单独计量过滤子查询耗时，也不能代表它在 Tantivy Boolean scorer 内部的真实成本。

`fallback_eval_time_sum_ns` 不属于上述暂缓字段。它统计 fallback reader 的完整
self time，无法拆分出查询树中过滤子句的独立耗时，因此不能展示为
`fts_filter_eval_time`。

O1 使用 `index_hit_count` 替代。它表示完整下推查询之后、索引 child reader 已成功
返回的命中行数，可能包含 Merge 预取但未消费的行，不能展示为“过滤前命中数”。过滤
是否下推仍以 `EXPLAIN` 为准。

O3 可以增加 Tantivy 层面的剖析技术验证，但只有在语义准确且开销低于可接受阈值时
才能引入。如果验证失败，上述三个字段继续保持不支持。

## 运行统计模型

CSE 应增加独立统计类型，不要把 FTS 字段继续加入通用
`ColumnarRuntimeStats`：

```rust
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FtsRuntimeStats {
    pub index_query_time_sum_ns: u64,
    pub shard_count: u64,
    pub shard_query_time_sum_ns: u64,
    pub full_fallback_shard_count: u64,
    pub full_fallback_query_time_sum_ns: u64,
    pub tantivy_index_count: u64,
    pub merge_mvcc_time_sum_ns: u64,
    pub merge_mvcc_output_count: u64,
    pub index_hit_count: u64,
    pub unindexed_read_count: u64,
    pub unindexed_read_time_sum_ns: u64,
    pub fallback_eval_count: u64,
    pub fallback_eval_time_sum_ns: u64,
    pub fallback_match_count: u64,
    pub fts_candidate_count: u64,
    pub row_lookup_time_sum_ns: u64,
    pub used_row_lookup: bool,
    pub query_token_count: u64,
}
```

`FtsRuntimeStats::merge` 对累计字段使用普通加法，对 `used_row_lookup` 使用逻辑 OR；
`query_token_count` 由每个最外层 shard reader 携带，同一 executor 内保留一个值并校验
其他 shard 的值相同，不能相加。optional presence 只存在于跨进程的 tipb 协议层。

reader wrapper 必须提供快照式统计：重复调用 `runtime_stats()` 返回相同累计值，
且不会修改内部状态。当 reader 被消费完或替换时，owner 只能将该快照合并一次。
必须通过测试防止重复计数。

## 协议契约

在 `tipb.ExecutorExecutionSummary` 中增加可选 FTS 明细：

```proto
message FTSExecutionSummary {
  optional uint64 index_query_time_sum_ns = 1;
  optional uint64 shard_count = 2;
  optional uint64 full_fallback_shard_count = 3;
  optional uint64 tantivy_index_count = 4;
  optional uint64 merge_mvcc_time_sum_ns = 5;
  optional uint64 merge_mvcc_output_count = 6;
  optional uint64 index_hit_count = 7;
  optional uint64 unindexed_read_count = 8;
  optional uint64 fallback_eval_count = 9;
  optional uint64 fallback_eval_time_sum_ns = 10;
  optional uint64 fallback_match_count = 11;
  optional uint64 fts_candidate_count = 12;
  optional uint64 row_lookup_time_sum_ns = 13;
  optional bool used_row_lookup = 14;
  optional uint64 shard_query_time_sum_ns = 15;
  optional uint64 full_fallback_query_time_sum_ns = 16;
  optional uint64 unindexed_read_time_sum_ns = 17;
  optional uint64 query_token_count = 18;
  // TiFlash 在合并不同 reader 前由 fts_candidate_count 和
  // used_row_lookup 派生；CSE 不直接上报该字段。
  optional uint64 row_lookup_count = 19;
}

message ExecutorExecutionSummary {
  // 保留现有字段不变。
  optional FTSExecutionSummary fts = 11;
}
```

新增字段编号必须在 `tipb` 仓库中分配。所有字段保持 optional，以区分“旧版本未上报”
和“已上报且值为 0”。

`ExecuteStats` 必须为每个 executor 保存一个 FTS summary slot，与
`summary_per_executor` 对齐。只有携带 `FtsQueryInfo` 的 table-scan executor
填写该字段。父算子只转发子算子摘要，不能将 FTS 数值复制到自己的 slot。

## 滚动升级规则

- 新 CSE + 旧 TiDB：旧 TiDB 忽略未知 summary 字段。
- 旧 CSE + 新 TiDB：FTS summary 缺失；TiDB 展示“无 FTS 执行统计”，不能伪造为 0。
- 新 CSE + 新 TiDB：TiDB 按本文契约聚合可选明细。
- “字段缺失”和“存在但全部为 0”含义不同。缺失表示 store 未上报；全 0 表示已上报，
但本次 FTS 执行没有产生可计量工作。
- 混合版本查询可能只有部分 Cop task 返回明细。TiDB 必须把聚合结果标为 partial；
未携带 partial 标志时，不得将不完整值写入慢查询或 Statement Summary。

第一版协议实现可以暂不实现 TiDB 展示，但合入前必须包含混合版本测试。

## 聚合示例

同一个 FTS 计划节点有两个完整上报的 Cop task：


| Task   | 索引查询耗时累计（ns） | Shard 总数 | Shard 查询耗时累计（ns） | Full Fallback Shard 数 | Full Fallback 查询耗时累计（ns） | Tantivy index 数 | Merge + MVCC 耗时累计（ns） | 索引命中 | 未索引读取 | 未索引读取耗时累计（ns） | Merge + MVCC 输入（派生） | Merge + MVCC 输出 | Fallback 评估 | Fallback Eval 耗时累计（ns） | Fallback 匹配 | TopK 前合格行（派生） | FTS 输出 | 回表耗时累计（ns） | 发生回表 |
| ------ | ------------ | -------- | ---------------- | --------------------- | ------------------------ | --------------- | --------------------- | ---- | ----- | ---------------- | ------------------- | --------------- | ----------- | ---------------------- | ----------- | ------------- | ------ | ---------- | ---- |
| A      | 5,000,000    | 1        | 12,000,000       | 0                     | 0                        | 4               | 8,000,000             | 100  | 60    | 2,000,000        | 160                 | 120             | 20          | 1,000,000              | 10          | 110           | 50     | 2,000,000  | 是    |
| B      | 7,000,000    | 1        | 13,000,000       | 0                     | 0                        | 6               | 9,000,000             | 40   | 30    | 1,000,000        | 70                  | 40              | 0           | 500,000                | 0           | 40            | 40     | 3,000,000  | 是    |
| 计划节点汇总 | 12,000,000   | 2        | 25,000,000       | 0                     | 0                        | 10              | 17,000,000            | 140  | 90    | 3,000,000        | 230                 | 160             | 20          | 1,500,000              | 10          | 150           | 90     | 5,000,000  | 是    |


该计划节点的平均 shard 索引查询耗时为 `12,000,000 / 2 = 6,000,000 ns`。
平均完整 shard 查询耗时为 `25,000,000 / 2 = 12,500,000 ns`。
每个 shard 平均查询的 Tantivy index 数为 `10 / 2 = 5`。
平均 shard merge + MVCC 耗时为 `17,000,000 / 2 = 8,500,000 ns`。
平均 shard fallback eval 耗时为 `1,500,000 / 2 = 750,000 ns`。task B 没有执行
evaluator，但仍有识别行、score 处理和结果输出等 self time。
由于 task A 和 task B 可以并行执行，`12,000,000 ns` 不是计划节点的墙钟耗时。
`17,000,000 ns` 是包含 child reader 的耗时，不能与 `12,000,000 ns` 或
`3,000,000 ns` 相加。

如果 task A 和 task B 都上报 `query_token_count = 3`，该 FTS 计划节点的 token 数仍为
3，而不是 6；TiDB 保存一个值并检查二者一致。两个 task 都实际发生回表，因此该节点的
`fts_row_lookup_rows = 50 + 40 = 90`。

上例中两个 task 都启动了索引路径，因此 full fallback shard 数和查询耗时均为 0。
如果 task B 改走 full fallback，计划节点的 `shard_count` 仍为 2，
`full_fallback_shard_count` 变为 1，task B 的 `13,000,000 ns` 同时计入
`full_fallback_query_time_sum_ns`。此时平均 full fallback shard 查询耗时为
`13,000,000 ns`；条件式路径的平均 shard 查询耗时为
`(25,000,000 - 13,000,000) / (2 - 1) = 12,000,000 ns`。其他路径相关字段应按实际
full fallback 执行重新统计。

task B 改走 full fallback 后不再发生独立 row-store lookup；必须在合并前将 task B 的
回表行数派生为 0。此时节点的 `fts_row_lookup_rows` 为 task A 的 50，不能先对两个 task
的 `used_row_lookup` 做 OR 后再把 FTS 输出 90 全部解释为回表行数。

如果 task B 运行在旧 CSE 上，因而没有 FTS 明细，可以展示 task A 的可用值用于诊断，
但必须将计划节点标记为 `partial (1/2)`。不完整数值不得混入完整的
Statement Summary 聚合。

## 产品入口映射

底层协议字段保持精确的采集边界和 `_sum_ns` / `_count` 命名。TiDB 在其上构造统一的
产品展示模型，EXPLAIN ANALYZE、慢查询和 Statement Summary 都从该模型取值，不能各自
重复实现派生公式。

### 聚合层级

- Cop task 内：对普通计数和累计耗时求和；回表行数必须在
  `fts_candidate_count` 与对应的 `used_row_lookup` 尚未失去配对关系时派生。
- 单个 FTS 计划节点内：跨该节点的 Cop task 求和。`query_token_count` 例外，只取一个
  上报值并检查其他值一致。EXPLAIN ANALYZE 每个 FTS 节点独立展示。
- SQL 语句内：慢查询对不同 FTS 计划节点的数值求和；其中 token 数先在节点内去重，
  再在节点间求和。
- partial summary 可以在 EXPLAIN 中附带 `partial` 标志用于诊断，但不能进入慢查询或
  Statement Summary，避免把缺失值解释为 0。

### EXPLAIN ANALYZE 字段

标准格式在每个 FTS 计划节点的 `execution info` 中展示以下扁平字段。时间采用 TiDB
现有的人类可读格式；不同 FTS 节点独立展示，不能跨节点汇总后再回填。

| 字段 | 来源 | 定义 |
| --- | --- | --- |
| `fts_query_time` | TiDB FTS 计划节点计时 | 单个物理 FTS 计划节点从开始调度其 Cop task 到该节点本次执行完成的累计墙钟耗时，包含任务调度、RPC、等待和结果处理。它不是协议字段，也不是所有 shard 活跃时间之和。 |
| `fts_shards` | `shard_count` | 该 FTS 节点实际执行的 shard 总次数；索引路径和 full fallback 路径都计入。 |
| `fts_time` | `shard_query_time_sum_ns` | 该节点所有 shard 最外层 FTS reader 的累计活跃执行时间之和。不同 shard 可以并行，因此它不是节点墙钟时间。 |
| `fts_index_reads` | `tantivy_index_count` | 该节点实际调用 Tantivy `search_new` 的 index 实例次数，跨所有 shard 求和；一个 shard 可以读取多个 index 实例。 |
| `fts_index_time` | `index_query_time_sum_ns` | 该节点索引路径的累计耗时，包含 delta source 构建或加载、Tantivy 查询、索引命中 MVCC 和结果 Block 构造；不是纯 `search_new` 耗时。 |
| `fts_index_rows` | `index_hit_count` | 完整下推查询、范围检查和索引 source 间 MVCC 处理后，索引 child reader 成功返回的行数；可能包含 Merge 预取但未消费的行。 |
| `fts_unindexed_time` | `unindexed_read_time_sum_ns + fallback_eval_time_sum_ns` | 未索引 child 的 seek/read 耗时与 fallback reader self time 之和。两者互不重叠；该值不包含 Merge 排序和 MVCC 过滤，而且 fallback self time 可能包含识别行及本地 TopK 等处理，因此不能描述为纯 evaluator 耗时或完整的 unindexed 端到端耗时。 |
| `fts_unindexed_scan_rows` | `fallback_eval_count` | 未索引数据中实际调用 brute-force evaluator 的行数；携带非 NULL score 的索引行不计入。 |
| `fts_unindexed_match_rows` | `fallback_match_count` | `fts_unindexed_scan_rows` 中 evaluator 判定匹配的行数，在本地 TopK 或最终输出裁剪前统计。 |
| `fts_row_lookup_rows` | `row_lookup_count`（由 `fts_candidate_count` 和 `used_row_lookup` 派生） | 该节点实际调用 row-store lookup 的行数。TiFlash 对每个最细粒度 reader 在发生回表时取其 `fts_candidate_count`，未发生回表时取 0，再通过 tipb 传输已派生的累计值，TiDB 直接求和。 |
| `fts_row_lookup_time` | `row_lookup_time_sum_ns` | 该节点实际调用 `FtsJoinReader::load_row_value` 的累计耗时，包含 row key 构造、row-store seek、版本定位及必要的 Blob 读取和解密，不包含回表后的解码和投影物化。 |

`fts_query_time` 和 `fts_time` 的计时边界不同，不保证前者小于或等于后者。
`fts_time / fts_query_time` 只能作为有效 shard 并发度的近似信号，不能当作严格受
`[1, fts_shards]` 约束的指标。

标准格式的省略规则：

- 没有未索引数据读取或评估工作时，省略 `fts_unindexed_time`、
  `fts_unindexed_scan_rows` 和 `fts_unindexed_match_rows`。
- 没有实际回表时，省略 `fts_row_lookup_time`；`fts_row_lookup_rows` 仍展示为 0。
- `query_token_count` 不在 EXPLAIN ANALYZE 中展示。

`EXPLAIN ANALYZE FORMAT = "tidb_json"` 使用相同语义和省略规则。计数和行数字段保持
原名并输出无符号整数；时间字段输出纳秒整数并使用 `_ns` 后缀：

```text
fts_query_time_ns
fts_time_ns
fts_index_time_ns
fts_unindexed_time_ns
fts_row_lookup_time_ns
```

### 慢查询字段

慢查询只记录完整的 statement-level FTS 汇总。所有时间字段使用秒；计数、行数和 token
数使用整数。不同 FTS 计划节点之间使用普通加法，`Fts_total_tokens` 使用“节点内取一、
节点间求和”的特殊规则。

| 字段 | 类型 | 语句级定义 |
| --- | --- | --- |
| `Fts_total_tokens` | INT | 各 FTS 计划节点的查询 token 数之和。同一节点下重复上报的 token 数只取一个并校验一致，不按 shard 或 Cop task 求和。 |
| `Fts_query_time` | DOUBLE | 各 FTS 计划节点 `fts_query_time` 的累计值，单位秒。它是节点墙钟耗时之和，不等于整条 SQL 的墙钟时间；多个节点并行时也可能大于 `Query_time`。 |
| `Fts_shards` | INT | 各 FTS 计划节点实际执行的 shard 次数之和。 |
| `Fts_time` | DOUBLE | 各节点所有 shard 累计活跃执行时间之和，单位秒。 |
| `Fts_index_reads` | INT | 各节点实际查询的 Tantivy index 实例次数之和。 |
| `Fts_index_time` | DOUBLE | 各节点索引路径累计耗时之和，单位秒。 |
| `Fts_index_rows` | INT | 各节点索引 child reader 成功返回的行数之和；可能包含 Merge 预取但未消费的行。 |
| `Fts_unindexed_time` | DOUBLE | 各节点未索引 child seek/read 耗时与 fallback self time 之和，单位秒；没有未索引工作时为 0。 |
| `Fts_unindexed_scan_rows` | INT | 各节点实际执行 brute-force evaluator 的未索引行数之和。 |
| `Fts_unindexed_match_rows` | INT | 各节点在 TopK 或最终输出裁剪前由 evaluator 判定匹配的未索引行数之和。 |
| `Fts_row_lookup_rows` | INT | 各节点实际 row-store lookup 行数之和；每个节点先从配对的 `fts_candidate_count` 和 `used_row_lookup` 派生，再进行语句级求和。 |
| `Fts_row_lookup_time` | DOUBLE | 各节点实际 row-store lookup 累计耗时之和，单位秒。 |

这些字段同时映射到 `INFORMATION_SCHEMA.SLOW_QUERY` 和
`INFORMATION_SCHEMA.CLUSTER_SLOW_QUERY` 的同名列。没有 FTS 计划节点的语句不输出
FTS 慢日志段；有 FTS 节点但某条路径未执行时，对应慢查询字段记录为 0，不使用 EXPLAIN
的省略规则。

### 不直接暴露的底层字段

以下字段继续保留在协议和内部诊断中，但不进入最新的 EXPLAIN 或慢查询公共字段集合：

- `full_fallback_shard_count`、`full_fallback_query_time_sum_ns`
- `merge_mvcc_time_sum_ns`、`merge_mvcc_output_count`
- `unindexed_read_count`
- `fts_candidate_count`、`used_row_lookup`
- `row_lookup_count`（仅用于在 TiFlash 与 TiDB 之间传输已派生的回表行数）

不能仅由 `fts_index_reads = 0` 推断任意查询中的 full fallback shard 数；一个节点可能
同时包含索引路径和 full fallback 路径。`fts_candidate_count` 仍是本地 TopK 或匹配
过滤之后的候选输出数，不应在未发生回表时展示成 `fts_row_lookup_rows`。

### Statement Summary

Statement Summary 在 O2 阶段继续复用相同的 statement-level FTS 汇总。必须从纳秒原始
值计算 AVG/MAX，不能从慢查询已经转换为秒的字符串反向解析；partial 或 token 不一致的
summary 不参与聚合。

### 监控指标映射

| 产品入口                                       | O1 阶段数据                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| ------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `fts_shard_query_duration_seconds`         | 以秒观察每个已完成 shard 最外层 FTS reader 的累计活跃执行时间；histogram 的 `_sum` 和 `_count` 分别对应 `shard_query_time_sum_ns` 转换后的秒数和 `shard_count`，两者相除得到平均完整 shard 查询耗时                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `fts_full_fallback_query_duration_seconds` | 以秒观察每个已完成 full fallback shard 最外层 FTS reader 的累计活跃执行时间；histogram 的 `_sum` 和 `_count` 分别对应 `full_fallback_query_time_sum_ns` 转换后的秒数和 `full_fallback_shard_count`                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `fts_index_query_duration_seconds`         | 以秒观察每个已完成索引路径 shard 的耗时；histogram 的 `_sum` 和 `_count` 分别对应累计耗时和 `shard_count - full_fallback_shard_count`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `fts_merge_mvcc_duration_seconds`          | 以秒观察每个已完成 shard 的 inclusive merge + MVCC 阶段耗时                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `fts_unindexed_read_duration_seconds`      | 以秒观察每个已完成 shard 调用未索引 child reader 的累计 seek/read 耗时；它是 merge + MVCC 的子集，不能与 merge + MVCC 耗时相加                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `fts_fallback_eval_duration_seconds`       | 以秒观察每个已完成 shard 的 fallback reader self time；包含文档构造、评估、过滤、TopK 和结果裁剪，不包含 inner reader 读取                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `fts_row_lookup_duration_seconds`          | 在每个 shard 查询完成时，以秒记录该 shard 实际回表调用的累计耗时；只在发生回表时记录一次，不在逐行路径中调用 histogram                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `fts_unindexed_read_docs_total`            | 按 `unindexed_read_count` 增加，观察未索引 child reader 成功返回的版本行数；可能包含 Merge 预取但未消费的行                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `fts_tantivy_indexes_per_indexed_shard`    | 观察每个已完成索引路径 shard 实际查询的 Tantivy index 数量；full fallback shard 不进入分母                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `fts_index_hit_docs_total`                 | 按索引 child reader 成功返回的 `index_hit_count` 增加；可能包含 Merge 预取但未消费的行，也不表示索引查询已经物化的全部命中                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `fts_fallback_match_docs_total`            | 按 `fallback_match_count` 增加，观察 brute-force evaluator 的原始匹配量                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| 查询指标                                       | 只在 TiDB 语句边界记录一次，不能按 Cop task 重复记录                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |




## 指标标签

允许使用的有限取值：

- `parser`：`standard`、`multilingual`、`ngram`、`exact`、
`path_hierarchy`、`mixed`、`unknown`
- `result`：`success`、`error`
- `error_type`：`invalid_query`、`incompatible_parser`、
`index_unavailable`、`schema_mismatch`、`timeout`、`cancelled`、
`storage_io`、`internal`
- `level`：`l0`、`l1`、`l2`

基础指标禁止使用 parser 参数、查询文本、keyspace、数据库、表、索引、Region 和
SQL digest 作为标签。逐索引明细应放在受限诊断 API 或系统表中。

## 隐私要求

- 运行统计和指标不能包含查询文本或 term。
- 普通 `EXPLAIN` 只显示选择的 parser 和下推列，不显示完整搜索字符串。
- 慢查询 SQL 文本继续遵循 TiDB 现有慢日志策略；新增 FTS 字段不引入额外文本。
- 后续如果实现 term 级统计，必须复用元数据权限、限制结果数并设置查询超时。



## 性能要求

- 逐文档路径中不能执行 Prometheus label 查找或 histogram observe。
- 热路径计数使用本地整数，只在 executor 完成时统一上报。
- 统计采集不能额外执行 Tantivy 查询。
- 不能仅为了可观测性复制查询文本。
- 开启统计后，目标 FTS benchmark 的吞吐和 P99 回退均小于 2%。



## O0 验收标准

- CSE、TiDB 和产品负责人批准统计边界以及暂缓过滤统计的决定。
- `tipb` 变更通过向前、向后兼容评审。
- 单 Region 和多 Region 示例得到可预测的聚合结果。
- 混合版本的部分上报有明确表达方式。
- 产品 spec 改用 `index_hit_count` 语义，不再将不可采集的过滤数据描述为已实现。
