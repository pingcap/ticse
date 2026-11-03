# Coprocessor Keyspace Memory Fairness

## 目标

当 Coprocessor tracked memory 超过现有 reject threshold 时，按 keyspace 当前用量选择性拒绝新请求，避免高用量 keyspace 触发全局拒绝后把低用量 keyspace 一起挡住。

本策略只影响新请求，不回收或取消已经运行的请求。`end-point-memory-quota` 仍是 endpoint 预留内存的硬上限；触及该硬上限时，低用量 keyspace 仍可能被拒绝。

## 触发和份额

- `coprocessor-memory-reject-enabled` 保持现有总开关。
- `coprocessor-memory-reject-threshold` 保持现有比例语义，`T = end-point-memory-quota × threshold`。只有全局 Cop tracked memory `U > T` 时才触发拒绝检查。
- 新增 `coprocessor-memory-keyspace-fairness-enabled`，默认 `false`。启用时要求总拒绝和内存 tracking 也已启用。
- `N` 是当前有活跃 Cop request memory tracker 的 keyspace 数，份额 `S = T / N`。
- 触发后，若目标 keyspace 当前 tracked memory `U_k > S`，拒绝它的新请求；否则允许。相等时允许。防御不取消已运行请求，因此超额用量会随着请求结束自然回落。

活跃数和 keyspace 用量来自同一批 request tracker：创建 DAG request tracker 时关联 keyspace；tracked charge 的增加、缩减和释放同步更新 keyspace 汇总。请求 tracker 及其输出 charge 生命周期结束后，该 keyspace 才不再计入活跃集合。

## 示例

假设 `T = 100 MiB`，只有全局 tracked memory 超过 100 MiB 时执行份额检查。

### 单个 keyspace

只有 `a` 活跃时 `N = 1`，份额为 100 MiB。`a` 独占这份预算；当它的 tracked memory 超过份额后，新请求被拒绝，已有请求继续运行。

### 用量差异明显

`a` 和 `b` 活跃时，各自份额为 50 MiB。若 `a = 70 MiB`、`b = 35 MiB`，全局用量 105 MiB 已触发防御：拒绝 `a` 的新请求，允许 `b` 的新请求继续。若 `b` 后续也超过 50 MiB，它的新请求也会被拒绝。

### 用量基本一致

若 `a` 和 `b` 各使用 52 MiB，总量 104 MiB，双方都超过 50 MiB 份额，因此双方新增请求都会被拒绝。此时各 keyspace 均已超出自己的份额，选择性判断结果自然会覆盖所有 keyspace。

## 统计范围和限制

全局触发值复用 `tikv_coprocessor_tracked_memory_bytes` 对应的现有 tracker。keyspace 汇总仅累计关联到 `CopRequestMemoryTracker` 的 tracked charges，首期覆盖带 request tracker 的 DAG scan batch、simple aggregation state 和 output。未关联 request tracker 的全局 charge 仍会计入全局触发值，但没有 keyspace 归属。

Remote cop worker 请求暂不纳入本策略的 keyspace 汇总与准入判断；本策略首期只覆盖本地 Cop endpoint 创建并关联 keyspace 的 DAG request tracker。

拒绝发生在 read pool admission 之前。该检查使用当前 keyspace tracked bytes，不预估新请求后续运行期间的算子内存增量；因此它限制的是阈值触发后的后续准入，不会抢占或保证每个已准入请求始终处于份额以内。
