# FTS 可观测性实施任务

本文档是 `doc/features/fts_observability_contract.md` 的实施任务清单。
每个任务可直接创建为一个 Jira issue；涉及多个仓库的任务应创建为 Epic，并在各仓库
建立明确的子任务。

## 交付门槛

|里程碑|优先级|完成条件|
|---|---|---|
|O0：统计契约|P0|统计语义和协议兼容性通过评审。|
|O1：最小诊断能力|P0 / Beta 阻塞项|一条 FTS 查询可以从 CSE 贯通至 TiDB `EXPLAIN ANALYZE`；慢查询和基础指标复用同一份数据。|
|O2：生产运维能力|P1 / GA 阻塞项|Statement Summary、索引覆盖率、监控面板和告警形成运维闭环。|
|O3：高级诊断能力|P2|提供优化器统计及可选的深度过滤剖析。|

## O0：契约与协议

### FTS-OBS-001：评审并批准统计契约

状态：已完成。

负责人：CSE FTS、TiDB SQL、Cloud 可观测性

任务：

- 评审字段定义和多 task 聚合规则。
- 批准 O1 使用按索引 child reader 返回边界采集的 `index_hit_count`，替代过滤前
  `match_count`；该字段不跟踪 Merge 的精确消费量。
- 批准暂缓过滤评估次数和过滤独立耗时。
- 批准 parser 和错误类型的有限标签集合。
- 决策完成后更新产品 spec。

验收标准：

- 三个组件的负责人共同批准 `fts_observability_contract.md`。
- 所有产品字段都能被当前引擎按照文档语义准确采集。

依赖：无。

### FTS-OBS-002：在 `tipb` 增加 FTS 执行摘要

负责人：`tipb`

任务：

- 使用新的字段编号，将 `FtsExecutionSummary` 加入
  `ExecutorExecutionSummary`。
- 重新生成 CSE 和 TiDB 使用的语言绑定。
- 增加“旧 reader + 新 writer”和“新 reader + 旧 writer”兼容测试。
- 记录“字段缺失”和“存在但全 0”的语义差异。

验收标准：

- 旧消费者能够忽略新字段。
- 新消费者能够判断字段是否缺失。
- 生成的 Rust 和 Go 绑定包含契约中的全部字段。

依赖：FTS-OBS-001。

### FTS-OBS-003：扩展 CSE executor 统计传递链路

负责人：CSE Coprocessor

任务：

- 在 `ExecuteStats` 中为每个 executor 增加一个可选 FTS summary slot。
- 让 `ColumnarScanner` 可以读取底层 reader 的 FTS 统计。
- 只在持有 `FtsQueryInfo` 的 table-scan executor 中填充。
- 将明细写入 `ExecutorExecutionSummary`。
- 在流式和非流式响应中保留明细。

验收标准：

- 父 executor 不会重复计算子 executor 的 FTS 统计。
- 不含 `FtsQueryInfo` 的查询不产生 FTS 明细。
- 流式和非流式响应的最终聚合结果一致。

依赖：FTS-OBS-002。

### FTS-OBS-004：定义 TiDB 混合版本 partial 标志

负责人：TiDB SQL Runtime

任务：

- 检测同一计划节点中已上报和未上报 FTS 明细的 Cop task。
- 在 TiDB 内存聚合中保存 `reported_tasks` 和 `total_tasks`。
- 两者不相等时将聚合标记为 partial。
- 定义 partial 在展示和慢日志中的行为。

验收标准：

- 新旧 CSE 混部时，不会把不完整值伪装成完整统计。
- 全部为旧 CSE 时展示“统计不可用”，而不是 0。

依赖：FTS-OBS-001。

## O1：最小端到端诊断能力

### FTS-OBS-101：在 CSE reader 中增加 `FtsRuntimeStats`

状态：已完成 CSE reader 侧实现和顺序、并发聚合；协议上报由 FTS-OBS-002、
FTS-OBS-003 和 FTS-OBS-102 继续完成。

负责人：CSE FTS

任务：

- 增加运行统计模型和普通算术合并方法。
- 在每个 shard 的最外层 FTS reader 累计 `try_read_block` 的完整活跃执行时间，汇总为
  `shard_query_time_sum_ns`；不能在嵌套 reader 重复计时，也不包含相邻调用之间等待
  上游继续取数的时间。
- 分别统计每个 shard 的索引路径耗时，汇总为 `index_query_time_sum_ns`。
- 统计本次 FTS 执行的 `shard_count`，并统计其中走 full fallback 的
  `full_fallback_shard_count`；条件式 fallback 不计入后者。
- full fallback shard 在统计 `shard_query_time_sum_ns` 的同时，将相同的最外层 reader
  活跃时间累计到 `full_fallback_query_time_sum_ns`。
- 在 `FtsIndexReader::collect_hits` 中统计实际调用 `search_new` 的
  `tantivy_index_count`，包括 L0、L1、L2 和 delta source。
- 在条件式和 full fallback 路径的每个 shard 中统计 merge + MVCC 阶段的输出行数和
  inclusive 耗时；该阶段的 shard 数复用 `shard_count`。
- 在索引和未索引 child reader 成功返回时分别统计 `index_hit_count` 和
  `unindexed_read_count`。两者之和表示 child reader 已返回的输入行数；不再跟踪或存储
  Merge 精确消费的输入行数。
- 在 `FtsUnindexedReader` 调用 child reader 的 `seek` 和 `read` 边界累计
  `unindexed_read_time_sum_ns`；该时间包含首批预读，是 merge + MVCC inclusive 耗时
  的子集，不包含 Merge 排序和 MVCC 过滤。
- merge + MVCC 输出语义与 `ColumnarMvccReader` 现有的 `mvcc_output_rows` 一致；FTS
  统计使用普通算术累计。
- 统计实际进入 full fallback `FtsBruteForceReader` 或条件式
  `FtsBruteForceCondReader` 文档评估的行数。
- 统计 `FtsBruteForceReader` 和 `FtsBruteForceCondReader` 的 self time，包含识别待评估
  行、文档构造、`evaluate_document`、匹配过滤、score 处理、本地 TopK 和结果裁剪；
  inner reader 读取期间必须暂停计时。
- 统计 evaluator 返回 `DocumentEvaluation::Match` 的 `fallback_match_count`；必须在
  TopK 或最终输出裁剪之前增加。
- 统计 FTS reader 实际输出的行数：执行本地 TopK 的路径在 TopK 后计数，未执行本地
  TopK 的路径在匹配过滤后计数。
- 紧贴每次 `FtsJoinReader::load_row_value` 调用边界计时，累计 row-store iterator 查找
  和必要的 Blob value 读取与解密耗时；不包含 inner reader、行解码和投影物化。
- 在实际调用 `FtsJoinReader::load_row_value` 前设置 `used_row_lookup = true`；仅构造出
  `requires_row_lookup = true` 但没有输出行时不能设置。
- reader 被消费完或替换时，只累计一次统计快照。

验收标准：

- 重复调用 `runtime_stats()` 返回稳定值。
- 纯索引、纯 fallback 和混合查询的计数符合预期。
- Tantivy index 计数覆盖 L0、L1、L2、delta source 和范围裁剪场景。
- merge + MVCC 统计覆盖条件式 fallback、full fallback、零输入 shard、删除标记、
  多版本和 handle range 场景。
- 测试验证 child reader 已返回的输入行数等于索引命中数与未索引读取数之和，且
  merge + MVCC 输出不大于该值；fallback 评估数和 FTS 候选输出均不大于 merge + MVCC
  输出。
- 测试覆盖索引和未索引 child reader 成功返回的行分别进入对应计数；不要求排除因
  Merge 预取或上游提前结束而未被消费的行。
- 测试验证 `unindexed_read_time_sum_ns` 覆盖未索引 child 的 seek、首批预读、后续读取
  和错误返回，且重复读取统计快照不会改变累计值。
- 测试验证 fallback 匹配数不大于评估数，并覆盖匹配后被 TopK 裁剪的场景。
- 测试验证 `fallback_eval_time_sum_ns` 不包含 inner reader 耗时，并覆盖文档构造、
  evaluator、匹配过滤、本地 TopK、零次评估和返回错误场景。
- 测试验证 TopK 前合格行数可由 merge + MVCC 输出、fallback 评估数和匹配数准确
  派生，并满足 `fts_candidate_count <= TopK 前合格行数 <= merge_mvcc_output_count`。
- 测试分别覆盖条件式本地 TopK、超过 `TOPK_BUFFER_LIMIT` 和 full fallback，验证
  `fts_candidate_count` 只反映实际执行路径的候选输出，不被误解为统一的最终 SQL
  TopK 行数。
- 测试验证条件式路径的 `fts_candidate_count` 等于 `FtsJoinReader` 输入候选行数，
  并覆盖无需 row lookup 的投影，以及 MVCC 删除标记不会进入 `FtsJoinReader`。
  完整成功执行时，验证 `requires_row_lookup = true` 的 lookup 次数等于
  `fts_candidate_count`，否则为 0。
- 测试覆盖回表成功、NotFound、Deleted、回表错误、零输出、无需回表投影和全量
  fallback，验证回表耗时边界正确，且 `used_row_lookup` 只反映实际发生过的调用。
- 测试验证 full fallback shard 数不大于 shard 总数，full fallback 查询耗时不大于
  完整 shard 查询耗时；索引路径 shard 数可由两者之差准确得到。
- 并发 `CloudColumnarReaders` 聚合不重复计数。
- 测试覆盖条件式、full fallback、分批读取、上游提前停止和错误返回，验证
  `shard_query_time_sum_ns` 覆盖最外层 reader 的完整活跃时间，但不包含调用间等待。
- 多 shard 并行查询的完整查询及阶段累计耗时和 shard 数可正确计算平均 shard 耗时；
  平均值不被当作语句墙钟耗时。
- 索引路径耗时与索引命中数使用相同边界；零命中时不计算平均命中成本，且平均命中
  成本不被展示为单条命中的查询延迟。
- 监控逻辑不会在逐命中路径中操作指标。

依赖：FTS-OBS-001。

### FTS-OBS-102：打通 CSE 到 TiDB 的纵向链路

负责人：CSE Coprocessor、TiDB Execution

任务：

- 将 FTS-OBS-101 的统计接入 FTS-OBS-003 的 executor 传递链路。
- 在 TiDB 中按物理 FTS 计划节点聚合 Cop task 明细。
- 完整 shard 查询累计时间、full fallback 查询累计时间、索引查询累计时间、shard
  总数、full fallback shard 数、Tantivy index 数、merge + MVCC 累计时间、未索引读取
  累计时间、fallback 处理累计时间、回表累计时间和各类行数求和。
- `used_row_lookup` 跨 Cop task 和计划节点使用逻辑 OR 聚合。
- child reader 已返回的输入行数在聚合后通过 `index_hit_count +
  unindexed_read_count` 派生，不能将其解释为 Merge 精确消费量，也不能单独累加一个
  输入字段。
- fallback 评估数和匹配数分别求和；完整 summary 的命中率根据两者总和计算，不能
  直接平均各 Cop task 的命中率。
- 平均 shard fallback eval 耗时使用累计处理时间除以 `shard_count`；summary 为 partial
  或 shard 数为 0 时不生成平均值。不能除以 `fallback_eval_count` 冒充单行评估耗时。
- 使用完整 shard 查询累计时间除以 `shard_count` 得到平均完整 shard 查询耗时；
  summary 为 partial 或 shard 数为 0 时不生成平均值。
- 使用 full fallback 查询累计时间除以 `full_fallback_shard_count` 得到平均 full
  fallback shard 查询耗时；使用两个查询耗时累计值之差除以两个 shard 数之差，得到
  条件式路径的平均 shard 查询耗时。summary 为 partial 或相应分母为 0 时不生成。
- 使用索引查询累计时间除以 `shard_count - full_fallback_shard_count` 得到平均索引
  路径 shard 耗时；差值为 0 时不生成平均值。
- 使用 Tantivy index 数除以上述差值得到每个索引路径 shard 平均查询的 Tantivy
  index 数；summary 为 partial 或差值为 0 时不生成平均值。
- 使用 merge + MVCC 累计时间除以 `shard_count` 得到平均阶段耗时；不得与索引查询
  时间相加。
- 保留 partial 上报信息。

验收标准：

- 路径过滤查询能够在 TiDB 内存中得到预期 FTS 明细。
- 多 Region 查询符合 O0 聚合示例。
- 多 shard、多 Tantivy index 查询的累计值及每 shard 平均值符合预期。
- 同一查询的流式、非流式执行得到等价结果。

依赖：FTS-OBS-003、FTS-OBS-004、FTS-OBS-101。

### FTS-OBS-103：实现 FTS `EXPLAIN`

负责人：TiDB Planner

任务：

- 在 row、verbose 和 JSON 格式中统一展示
  `FTSIndexFullScan` 与 `FTSFilterScan`。
- 展示选择的索引、parser 类别和实际下推的过滤列。
- 未下推谓词必须保留为显式 `Selection` 算子。
- 普通执行计划不展示完整搜索文本。

验收标准：

- 无需执行查询，即可区分纯搜索、全部下推、部分下推和未下推。
- `exact` 字段使用 `LIKE` 时，条件显示为未下推 Selection。

依赖：FTS planner 支持。普通 `EXPLAIN` 不依赖 FTS-OBS-102。

### FTS-OBS-104：实现 FTS `EXPLAIN ANALYZE`

负责人：TiDB Runtime Statistics

任务：

- 在 FTS 计划节点显示完整 shard 查询累计耗时、full fallback 查询累计耗时、索引查询
  累计耗时、shard 总数、full fallback shard 数、Tantivy index 数、merge + MVCC 累计
  耗时、未索引读取累计耗时、fallback eval 累计耗时、回表累计耗时、未索引读取数、派生输入行数、候选行数、
  完整查询、full fallback、条件式路径及各阶段的平均 shard 耗时、full fallback 比例、
  每个索引路径 shard 平均 Tantivy index 数、索引命中数、fallback 评估数、fallback
  匹配数及命中率、派生的 TopK 前合格行数、FTS 候选行数和是否发生回表。
- 明确区分完整查询及阶段累计耗时、平均 shard 耗时与计划节点墙钟耗时。
- 明确提示 merge + MVCC 使用 inclusive time，与索引查询耗时重叠、不能相加。
- 明确提示未索引读取耗时是 merge + MVCC 的子集，不能与其相加。
- 明确提示回表耗时只覆盖实际的 `load_row_value` 调用，不包含行解码和投影物化。
- 明确提示 fallback eval 耗时是 reader self time，不包含 inner reader 读取。
- 明确展示 partial 统计。
- 保持现有 executor 时间和行数字段不变。

验收标准：

- 展示值与 CSE 集成测试数据一致。
- 覆盖多 Region 聚合和混合版本 partial 结果。

依赖：FTS-OBS-102、FTS-OBS-103。

### FTS-OBS-105：增加慢查询和 `SLOW_QUERY` 字段

负责人：TiDB 可观测性

任务：

- 增加语句级 FTS 完整 shard 查询累计耗时、full fallback 查询累计耗时、索引查询累计
  耗时、shard 总数、full fallback shard 数、Tantivy index 数、merge + MVCC 累计耗时、
  未索引读取累计耗时、fallback eval 累计耗时、回表累计耗时、未索引读取数、派生输入行数、候选行数、索引
  命中、fallback 评估、fallback 匹配、派生的 TopK 前合格行数、FTS 候选行数、是否发生
  回表和 partial 状态；完整查询、full fallback、条件式路径、索引查询、merge + MVCC
  和 fallback eval 的平均 shard 耗时、full fallback 比例、fallback 命中率和每个索引
  路径 shard 平均 Tantivy index 数由累计值计算。
- 计数使用 64 位整数，慢日志耗时字段使用秒。
- 在本地和集群慢查询系统表中暴露相同字段。
- 多个 FTS 计划节点按照 O0 规则聚合。

验收标准：

- 同一条语句的慢日志和两个系统表内容一致。
- 非 FTS 语句保持当前输出行为。

依赖：FTS-OBS-102。

### FTS-OBS-106：导出基础指标

负责人：CSE Metrics、TiDB Metrics

任务：

- 在 TiDB 语句边界只记录一次查询次数、结果、错误类型和端到端耗时。
- 在 CSE shard 查询边界记录完整 FTS reader 活跃执行时间、索引路径耗时、实际查询的
  Tantivy index 数、inclusive merge + MVCC 耗时及其输出行数、未索引 child seek/read
  累计耗时、fallback reader self time、实际回表调用的累计耗时、索引 child reader 成功
  返回的命中文档数、未索引 child reader 成功返回的行数、
  fallback 评估数、fallback 匹配数和实际输出行数。
- 记录 FTS shard 总数、full fallback shard 数和 full fallback 查询耗时，支持计算索引
  路径 shard 数、full fallback 比例及平均 full fallback shard 查询耗时。
- 从 CSE 缓存的 engine statistics 导出现有 FTS L0/L1/L2 文件数和数据大小。
- 只使用统计契约定义的有限标签。

验收标准：

- 错误计数之和与 `query_total{result="error"}` 一致。
- 标签中不出现表、索引、Region、SQL digest 或查询文本。
- 每次 scrape 不调用全量诊断 shard 遍历。

依赖：FTS-OBS-001；查询指标可以不依赖协议、独立实施。

### FTS-OBS-107：增加最小监控面板

负责人：Cloud 可观测性

任务：

- 增加 FTS 总、成功、失败 QPS。
- 增加 P95、P99 和平均查询延迟。
- 增加 FTS shard 索引查询延迟，包括 P95、P99 和通过 histogram
  `_sum / _count` 计算的平均值。
- 增加完整 FTS shard 查询延迟，包括 P95、P99 和通过 histogram `_sum / _count`
  计算的平均值。
- 增加 full fallback shard 查询延迟，包括 P95、P99 和平均值。
- 增加 FTS shard merge + MVCC inclusive 延迟、未索引读取耗时、未索引读取数、派生输入
  行数及输出行数，并注明未索引读取和索引查询延迟都是 merge + MVCC 的子集。
- 增加每个 FTS shard 的累计回表耗时，并区分实际发生回表和无需回表的查询。
- 增加每个索引路径 shard 查询的 Tantivy index 数量，包括平均值和高分位值。
- 增加 full fallback shard 比例。
- 增加 fallback 评估数、匹配数和根据累计值计算的命中率。
- 增加每个 FTS shard 的 fallback reader self time，以及平均 shard eval 耗时。
- 根据 merge + MVCC 输出、fallback 评估数和匹配数派生 TopK 前合格行数，并与实际
  输出行数对比。
- 增加 FTS 索引总空间，以及按层级展示的文件数和空间。
- 使用仓库 dashboard generator 校验并生成面板。

验收标准：

- PromQL 使用明确的 `sum by (...)` 聚合。
- histogram 平均延迟通过 `_sum / _count` 计算。
- 某个 parser 或 result 序列不存在时，面板仍可正常展示。

依赖：FTS-OBS-106。

## O2：生产运维能力

### FTS-OBS-201：增加 Statement Summary 字段

负责人：TiDB 可观测性

任务：

- 从完整的语句级 FTS 明细生成 SUM、AVG、MAX 字段。
- 增加完整 shard 查询耗时的 SUM、AVG、MAX 字段。
- 增加 full fallback shard 数和查询耗时的 SUM、AVG、MAX 字段。
- 增加 Tantivy index 实例次数的 SUM、AVG、MAX 字段。
- 集群平均值必须根据 SUM 和执行次数计算，不能直接平均节点 AVG。
- 单独统计包含 partial 数据的执行次数。

验收标准：

- Statement Summary 可以与抽样慢查询执行对账。
- 同一 digest 中多个 FTS 算子的聚合结果确定且稳定。

依赖：FTS-OBS-105。

### FTS-OBS-202：增加 FTS 索引覆盖率统计

负责人：CSE FTS、Status API

任务：

- 扩展 `collect_columnar_index_stats`，使其支持 FullText 索引。
- 返回 columnar 总行数、已索引行数、未索引行数和 pending 行数。
- 分别返回 ready Region 数和 Region 总数。
- 将对外 ready 语义命名为 `historical_build_ready`。
- 周期性采集不能依赖全量 shard statistics 遍历。

验收标准：

- 增量写入、重启、split 和 merge 后，构建进度都能够被解释。
- 持续写入的表可以处于历史构建 ready 状态，同时仍显示少量 pending 行。

依赖：现有 FTS watermark 和 pending L0 元数据。

### FTS-OBS-203：增加受限的逐索引诊断

负责人：CSE Status API、TiDB Metadata

任务：

- 按表 ID 和索引 ID 返回索引大小、文件数、文档数、覆盖率和统计更新时间。
- 逐索引明细通过诊断 API 或系统表提供，不能添加为 Prometheus 标签。
- 多 analyzer 索引使用结构化定义，不能压缩为单个 parser 字符串。

验收标准：

- 不同表中相同的局部 index ID 不会发生冲突。
- 逐索引物理大小与有限基数的汇总指标可以对账；共享 packed file 的空间归属规则
  有明确文档。

依赖：FTS-OBS-202。

### FTS-OBS-204：增加运维告警

负责人：Cloud 可观测性、SRE

任务：

- 增加可配置的高错误率和高 P99 告警，并设置最小流量门槛。
- 历史索引构建仍有 pending 工作但进度长时间不变化时告警。
- pending 行数持续增长时告警。
- 使用可用容量作为分母，增加索引空间增长或容量告警。
- 使用合成序列验证触发和恢复行为。

验收标准：

- 低 QPS 下的单次失败不会触发比例告警。
- 每个告警都链接至 FTS 面板和简短 runbook。

依赖：FTS-OBS-107、FTS-OBS-202。

### FTS-OBS-205：端到端遥测对账

负责人：CSE、TiDB QE

任务：

- 使用固定 workload 对比协议摘要、慢查询字段、Statement Summary 和
  Prometheus 总量。
- 增加新旧 CSE store 混部的滚动升级测试。
- 分别对索引查询和 fallback 密集查询测试统计开销。

验收标准：

- 所有计数在文档定义的边界内可以对账。
- 开启统计后的吞吐和 P99 回退小于 2%。

依赖：FTS-OBS-201、FTS-OBS-202。

## O3：高级诊断能力

### FTS-OBS-301：验证准确的过滤剖析

负责人：CSE FTS、Tantivy Integration

任务：

- 验证无需执行第二次查询，即可区分计分匹配工作和过滤工作的
  query/scorer profiling 抽象。
- 为嵌套 `AND`、`OR` 和 `NOT` 定义准确语义。
- 测量性能开销，拒绝任何改变查询语义的设计。

验收标准：

- 只有当计数和耗时具有准确、可评审的含义，且开销满足可观测性预算时才继续实现。
- 否则明确记录这些字段永久不支持。

依赖：O1 生产环境统计结果。

### FTS-OBS-302：增加 term 统计和 FTS `ANALYZE`

负责人：TiDB Statistics、CSE FTS

任务：

- 在 FTS 统计存储中增加表级索引身份。
- 支持索引级和受限的 term 级统计。
- 增加统计版本、最后更新时间和 stale 状态。
- term 明细查询增加权限校验、行数限制和超时。

验收标准：

- 优化器估算和诊断输出使用相同的版本化统计快照。
- term 查询不能执行无界词典扫描。

依赖：FTS-OBS-203。

## 推荐执行顺序

1. FTS-OBS-001。
2. 并行执行 FTS-OBS-002 和 FTS-OBS-004。
3. 并行执行 FTS-OBS-101 和 FTS-OBS-003。
4. 执行 FTS-OBS-102。
5. 并行执行 FTS-OBS-103 和 FTS-OBS-106。
6. 执行 FTS-OBS-104 和 FTS-OBS-105。
7. 执行 FTS-OBS-107。
8. 按依赖顺序执行 O2。
9. O1、O2 遥测经过生产使用后，再启动 O3。
