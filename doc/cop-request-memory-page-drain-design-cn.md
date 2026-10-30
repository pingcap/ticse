# Cop request 内存阈值触发分页方案

## 背景

单个 cop request 可能在 read pool 中持有较大的 scan batch、projection 结果或聚合状态。全局 cop memory reject 只能阻止后续请求进入，不能缩短一个已进入请求的生命周期。本方案让可恢复的 cop request 在自身跟踪内存超过阈值后提前结束当前 page，并通过已扫描范围继续处理剩余数据。

TiKV 已有 `CopRequestMemoryTracker`，能够汇总部分存活对象的当前估算内存。DAG runner 也支持按行数或扫描字节数分页，并在响应中携带 `IntervalRange`。本功能复用这两项机制，不把超限转换成错误。

## 目标和范围

- 当单个请求的 tracked current memory 超过配置阈值时，尽早完成当前 page 并释放执行器、scan batch 等请求内存。
- 由正常的 cop 分页协议继续处理剩余 key range，保证请求结果完整。
- 阈值独立于全局 `coprocessor-memory-reject-enabled` 和 `coprocessor-memory-reject-threshold`；此功能控制单请求分段，不拒绝新请求。
- MVP 只对本地 unary batch DAG 中可以仅凭扫描范围恢复的执行计划生效：TableScan 或 IndexScan，后接零个或多个 Selection、Projection。
- MVP 不对 streaming DAG、remote coprocessor、含跨 batch 状态的执行计划以及当前不支持 range-only resume 的 columnar scan 主动截断。

## 配置提议

新增静态 server 配置：

```toml
[server]
cop-request-memory-page-drain-enabled = false
cop-request-memory-page-drain-threshold = "1MB"
```

默认关闭，阈值默认 `1MB`；启用时要求 cop memory tracking 同时开启。阈值按字节解析，使用严格大于比较。该配置和全局拒绝阈值用途不同：它将单个大请求拆成多次执行，不拒绝新请求。

## 执行流程

1. Endpoint 为 DAG 创建并传递 `CopRequestMemoryTracker`；现有 scan batch、projection、simple aggregation 和 response owner 按其生命周期更新 tracker。
2. Runner 在最外层 executor 完整产出一个 batch 后、下一 batch 开始前读取该 request 的 `current_bytes`。这里只能在上层 executor 已处理完这个 batch 后检查，不能把 Scan 的读游标直接当作已处理进度。
3. 如果阈值未超过，按现有逻辑继续执行。
4. 如果超过阈值且执行计划满足 range-only resume 条件，runner 将本次已累计的 chunks 组装成正常 `SelectResponse`，同时返回已完整处理输入前缀对应的 checkpoint range。Endpoint 将 range 写入 response；客户端据此继续未处理范围。只有确认 scan range 内的所有输入都已通过上层 executor 处理时，才可使用 scanner 的 range。
5. 本次 handler 和 runner 释放后，当前 page 的执行器状态与临时 batch 内存随之释放。客户端续页时建立新的 request tracker 和执行器。
6. 若整个输入范围在阈值检查前已经扫描完，则返回完整结果，不要求客户端再续页。

Runner 复用现有 `can_resume_by_scanned_range_only` 判定。不可恢复的执行计划不启用自动内存分页；原请求仍按现有方式执行。

## Scan 读进度与上层处理进度

分页边界必须表示所有上层 executor 都已处理完的输入前缀，而不是 storage scanner 预读到的位置。例如 Scan 已读取 key 0–100，但上层只完成处理到 key 0–20 时，本 page 只能返回到 key 20 的 checkpoint；key 21–100 不得被 range 跳过，下一 page 可以从 key 20 之后重新扫描它们。这样可能重复存储读取，但不会丢失或重复返回结果。

需要注意，当前 `BatchProjectionExecutor::next_batch` 会先取得 child 的 batch，再对该 batch 的全部 logical rows 执行 projection，之后才把 batch 返回给 runner。因此普通 Projection 不会自行留下“Scan 扫完 100 行、Projection 只处理前 20 行”的半批状态。Selection 可以过滤行数，但被过滤的行也已经完成谓词判断；如果 scanner 的范围到 100，Selection 必须已消费并判断该范围内的全部行，才能安全地把 checkpoint 推进到 100。

如果未来的 executor 能只消费 child batch 的前缀，runner 目前的 `take_scanned_range()` 只表达 scan 进度，不能证明上层消费进度。要支持这种 page drain，需要增加并逐层传播 fully-consumed checkpoint；超过阈值时先确定该 checkpoint，再丢弃未消费的预读行，让后续 page 重扫 checkpoint 之后的范围。MVP 不支持无法提供该 checkpoint 的执行链，不能仅按输出行数猜测 range。

## 响应内存计量

Runner 累积 response chunks 时，将其估算容量计入 `COPR_OUTPUT_MEMORY` 和当前 request tracker，并随 chunks 增长调整 charge。response 转入最终 `HandlerOutput` 后按 response owner 计量；page 返回后，runner 的 chunks charge 随当前 page 释放。

其它尚未覆盖的分配仍会造成阈值误差。因此这是基于 tracked estimate 的软阈值，不是进程 RSS 的硬上限。

## 正确性边界

- Scan + Selection/Projection 可以从已扫描 key range 重建，不依赖前一个 page 中的 executor 状态。
- Aggregation、TopN、Limit、IndexLookup 等可能持有跨 batch 状态或尚未输出的行；只返回扫描范围会丢失状态或重复/遗漏结果，MVP 必须继续完整执行这些计划，不得强行截断。
- 对不支持的 columnar scan、streaming DAG 和 remote coprocessor，当前请求继续按原逻辑完成；监控中应能区分可触发与不可触发计划，避免把“启用了配置”误认为所有请求都受单请求阈值保护。
- 一次 batch 可能直接超过阈值，或者单行本身就大于阈值。因此实际 page 内存可能超过配置值；触发点位于 batch 边界，配置是软目标。
- 多 range 扫描返回的 `IntervalRange` 可能覆盖 range 之间未扫描的空隙，这是 runner 现有协议行为。客户端续页必须使用该 range 语义，不能自行假设只对应单个连续扫描段。
- 自动分页可能返回比原始请求更早的部分结果。必须先验证 TiDB cop client 会在未显式请求 `paging_size` / `paging_size_bytes` 时处理 TiKV 返回的 `range` 并续页；如果客户端不会自动续页，需要先扩展/确认客户端协议，再开启自动 drain。

## 监控提议

新增低基数指标，帮助判断配置是否生效及请求能否 drain：

- `tikv_coprocessor_memory_page_drain_total`：batch DAG 请求达到内存阈值并实际返回部分 page 的次数。
- `tikv_coprocessor_memory_page_drain_bytes`：触发 drain 时该请求 tracker 的 current bytes，使用 histogram 观察实际触发区间和 overshoot。
- `tikv_coprocessor_request_memory_bytes{category}`：每个 batch DAG request 的各类别 tracked peak histogram，类别为 `scan_batch`（含 scan/projection batch）、`simple_aggr_state`、`output` 和 `total`。

避免按 region、keyspace 或 request id 加标签，以免产生高基数。仍可使用现有 `tikv_coprocessor_tracked_memory_bytes{category="total"}` 观察全局 tracked memory，但它不能代替 per-request drain 结果指标。

## 测试计划

- Runner 单测：模拟 tracker 在一批之后超过阈值，验证当前 chunks、扫描 range 和停止位置正确；未超阈值时继续扫描。
- Runner 单测：验证阈值在首个 batch 即超过、仅扫描未产出行、多 range 和最后一个 batch 正好耗尽输入时不会产生空循环或重复续页。
- 能力单测：TableScan/IndexScan + Selection/Projection 可 drain；Limit、TopN、aggregation、IndexLookup 和不支持的 columnar plan 不会被截断。
- 内存 charge 单测：累积 chunks 时 request tracker 上升，page 释放后回落；转移到最终 response 时不发生持续重复计费。
- 协议集成测试：客户端不设置分页参数时，TiKV 因 request memory 超限返回 range，客户端最终拿到与未分页执行一致的完整结果。
- Endpoint 集成测试：配置为 0 时保持旧行为；配置为 1 MiB 时对可恢复计划自动分页，并验证新 page 的 tracker 独立建立。

## 实施顺序

1. 先验证并补齐 TiDB cop client 对 unsolicited `range` response 的续页行为。
2. 明确 runner 累积 response chunks 的 tracker charge 生命周期。
3. 在 runner 接入 per-request threshold 和安全计划判定，添加单测。
4. 暴露 server 配置，默认关闭；添加 Endpoint/协议集成测试和 drain 指标。
5. 用 1 MiB 阈值做压力测试，比较 per-request tracked peak、全局 tracked total、分页次数、page size、延迟与最终结果。

## 验收标准

- 可恢复 DAG 的单次 handler 在 tracked current memory 超过配置阈值后的 batch 边界结束，并返回有效续页范围。
- 客户端能自动续页，最终结果与不分页执行一致。
- page handler 结束后，其 scan/projection/executor 临时 charge 被释放；response charge 只随 response 生命周期保留。
- 不支持安全恢复的 executor tree 不会被截断。
- 配置关闭时行为不变，指标能观察实际 drain 次数及触发内存分布。
