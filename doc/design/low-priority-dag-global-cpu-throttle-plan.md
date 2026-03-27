# Plan: Global CPU Throttle for Low-Priority Coprocessor DAG Requests

## 1. Background

当前 keyspace-level CPU throttle 已经可以限制单个 keyspace 的总体 CPU 消耗，但它还不能解决下面这个问题：

- 同一个 keyspace 可能会发来大量 `CommandPri::Low` 的 coprocessor DAG 请求。
- 这些请求通常是 CPU 开销较高的查询。请求进入 unified read pool 后，会占用 task slot，并在真正执行时持续消耗线程和 CPU。
- 即使该 keyspace 的总 CPU 消耗仍在 quota 内，这些 low priority DAG 也可能显著影响其他正常优先级的 DAG 请求延迟。

当前系统里，`priority` 和 `CPU throttle` 是两条相对独立的控制链路：

- `priority` 主要影响 read pool 调度层。
- CPU throttle 主要在 DAG 执行前做 token-based admission control。

因此，只依赖现有 low-priority read pool 调度，不能稳定控制 low priority DAG 的总 CPU 预算。

## 2. Problem Statement

需要新增一层“跨 keyspace 聚合”的 CPU 控制能力，专门约束：

- `local`
- `RequestType::CoprocessorDag`
- `CommandPri::Low`

这类请求的总 CPU 消耗。

目标是让所有 low priority DAG 共享一个全局 CPU 预算，例如最多只能使用 read CPU budget 的 60%，从而保护 normal/high priority DAG 的稳定性。

## 3. Design Principle

### 3.1 结论

建议实现为一个**请求类别级别的全局 bucket**，而不是一个“虚拟 keyspace”。

推荐抽象：

- `low_priority_dag_global_bucket`

而不是：

- `virtual_low_priority_keyspace`

### 3.2 为什么不建议用“虚拟 keyspace”

把 low priority DAG 映射到一个 fake keyspace_id，看起来可以复用现有 keyspace throttle，但会带来几类问题：

1. **破坏真实 keyspace 隔离语义**
   - 如果 low priority DAG 只记到 fake keyspace，它会绕开真实 keyspace quota。
   - 如果同时记到 fake keyspace 和真实 keyspace，本质上已经不是“虚拟 keyspace”，而是“双重 bucket”。

2. **污染现有 keyspace 维度的观测和配额**
   - 现有 CPU usage、quota、PD service_limit、fair allocation 都以真实 keyspace 为中心。
   - 插入一个 fake keyspace 会让 quota 和 usage 语义变混乱。

3. **后续扩展性差**
   - 未来如果还想控制 `normal DAG`、`analyze`、`stream DAG`、`remote coprocessor` 等类别，请求类别 bucket 更自然。

因此，这个需求更适合建模为：

- 真实 keyspace bucket：继续保证 keyspace 级别隔离
- low-priority global bucket：额外限制 low priority DAG 这一类请求的总预算

## 4. Proposed Design

### 4.1 Scope

### V1 范围

先控制以下请求：

- 本地请求，不包含 remote coprocessor
- `RequestType::CoprocessorDag`
- `CommandPri::Low`
- unary DAG
- batch task 中调度到 unary DAG 的子请求

### V1 暂不覆盖

- stream DAG
- analyze / checksum
- remote coprocessor
- 非 DAG 的 low priority 请求

stream DAG 不是不能做，而是它当前没有走与 unary DAG 完全相同的 CPU throttle 路径。建议先把 unary/batch 路径做稳，再决定是否把 stream 路径纳入同一模型。

### 4.2 Admission Model

对于 low priority DAG，V1 不新增 pre-spawn admission，而是复用现有 unary DAG 的 read pool 内部 admission 路径，只是在现有 CPU throttle 链路中增加 low-priority global bucket 约束：

```text
request arrives
  -> identify: local + DAG + low priority
  -> spawn into read_pool
  -> inside read_pool task:
       allocate from low_priority_dag_global_bucket
       allocate from real keyspace bucket
       execute request
       record actual CPU usage
       release / settle both buckets
```

对于 non-low-priority DAG：

```text
request arrives
  -> existing keyspace/global cpu throttle path
```

### 关键语义

low priority DAG 需要同时受两层约束：

1. **真实 keyspace quota**
   - 防止单个 keyspace 透支自己的配额。

2. **low-priority 全局 quota**
   - 防止所有 low priority DAG 聚合后挤占过多 CPU。

这两层限制互相补充，缺一不可。

### Partial Failure 处理

V1 中，low priority DAG 的双 bucket admission 采用固定顺序：

1. 先尝试分配 `low_priority_dag_global_bucket`
2. 再尝试分配真实 keyspace bucket

但一次 admission attempt 的成败语义应当是“整体成功或整体失败”，不能留下半成功状态。

也就是说：

- 如果 low-priority bucket 分配失败，则本次 attempt 直接失败，走现有 sleep + retry
- 如果 low-priority bucket 分配成功，但真实 keyspace bucket 分配失败，则必须**立即释放**刚刚拿到的 low-priority token
- 释放完成后，才允许把这次 attempt 视为失败，并进入后续 sleep + retry

推荐语义：

```text
attempt admission:
  allocate low-priority bucket
  if failed:
    retry later

  allocate real keyspace bucket
  if failed:
    release low-priority bucket immediately
    retry later

  success
```

关键要求：

- request 在 sleep / retry 期间不应持有 low-priority token
- partial success rollback 不应计入实际 usage
- retry loop 的粒度是“整次双 bucket admission”，而不是只重试第二个 bucket

否则 low-priority token 会在 keyspace quota 紧张时被无谓持有，导致 low-priority global budget 被虚耗，破坏配额语义。

### 4.3 Budget Definition

V1 里，`low-priority-dag-global-ratio` 的锚点定义为：

- `CpuThrottleManager::new(...)` 初始化时传入的 **`global_cpu_us`**

当前代码里，这个值的实际来源是：

```text
global_cpu_us =
  floor(cpu_cores * max_read_cpu_ratio * refill_interval_ms * 1000)
```

也就是 server 初始化 CPU throttle manager 时计算出的全局 read CPU budget。

在当前实现里：

```text
global_bucket.capacity_us == global_bucket.base_refill_rate_us == global_cpu_us
```

因此，虽然从概念上它是“read CPU 全局预算”，但在实现锚点上，V1 统一定义为：

- **乘以 `global_cpu_us`**
- 等价于乘以初始化后的 `global_bucket.capacity_us`
- 也等价于乘以初始化后的 `global_bucket.base_refill_rate_us`

为了避免实现歧义，文档把 **`global_cpu_us`** 视为唯一源值，不直接使用瞬时的 `current_refill_rate_us` 作为 ratio 锚点。

#### 4.3.1 Low-priority Bucket 初始化公式

```text
low_priority_global_base_us =
  floor(global_cpu_us * low-priority-dag-global-ratio)
```

low-priority bucket 的初始化规则为：

```text
low_priority_bucket.capacity_us = low_priority_global_base_us
low_priority_bucket.base_refill_rate_us = low_priority_global_base_us
low_priority_bucket.current_refill_rate_us = low_priority_global_base_us
```

这表示：

- 在每个 refill interval 内，low priority DAG 最多可获得 `low_priority_global_base_us` 的新 token
- bucket 中瞬时可用 token 的上限也是 `low_priority_global_base_us`

这里需要特别强调：

- low-priority bucket **不是额外新增的一份 CPU 容量**
- 它只是对同一份 global read CPU budget 增加的一条 class-level 约束

也就是说：

- low-priority 请求消耗的 CPU，仍然来自同一份底层 global read CPU budget
- 这部分 CPU 会同时计入 global、真实 keyspace、以及 low-priority 这几个约束维度
- low-priority bucket 不应被实现成独立于 global/keyspace 之外的新供给池

从约束语义上，它表示的是：

```text
low_priority_usage is a subset of global_usage
```

而不是：

```text
global_usage + extra_low_priority_capacity
```

示例：

```text
global_cpu_us = 1_000_000 us / interval
low-priority-dag-global-ratio = 0.6

=> low_priority_global_base_us = 600_000 us / interval
```

那么 low priority DAG 在每个 refill interval 内最多补充 600,000 us 的 token，bucket 容量上限也为 600,000 us。

#### 4.3.2 与动态调节的关系

如果启用了 global dynamic adjustment，则：

- `low-priority-dag-global-ratio` 仍然锚定在 **base budget**
- 不锚定在瞬时 `global_bucket.current_refill_rate_us`

但 low-priority bucket 的 **current refill rate** 应与 global bucket 采用相同的缩放比例：

```text
global_refill_scale =
  global_bucket.current_refill_rate_us / global_bucket.base_refill_rate_us

low_priority_bucket.current_refill_rate_us =
  floor(low_priority_bucket.base_refill_rate_us * global_refill_scale)
```

同时：

- `low_priority_bucket.capacity_us` 保持不变
- 变化的只是每个 interval 能补回多少 token

也就是说：

- ratio 决定的是 nominal share
- dynamic adjustment 决定的是当系统高压时，这个 nominal share 以什么比例一起收缩

#### 4.3.2.1 Trigger Path

上面的换算公式不能只停留在配置或初始化语义上，必须挂到现有 dynamic adjustment 的实际调用链里。

当前系统里，dynamic adjustment 的触发点是：

- subscriber 在收到 global / keyspace usage 更新后，先更新 `CpuUsageMonitor`
- 随后调用 `CpuThrottleManager::adjust_refill_rates()`

因此，V1 在引入 low-priority bucket 后，必须在**同一个 `adjust_refill_rates()` 调用路径**里同步更新 low-priority bucket 的 `current_refill_rate_us`。

推荐语义：

```text
subscriber updates usage
  -> CpuThrottleManager::update_global_ratio(...) / update_usage(...)
  -> CpuThrottleManager::adjust_refill_rates()
       -> adjust global bucket current refill rate
       -> derive global_refill_scale
       -> adjust low-priority bucket current refill rate with same scale
       -> adjust keyspace bucket refill rates
```

关键要求：

- low-priority bucket 的 `current_refill_rate_us` 不能停留在初始化值
- 不能要求额外新增第二条独立的定时更新链路
- global bucket 一旦发生动态收缩或恢复，low-priority bucket 应在同一次 `adjust_refill_rates()` 调用中完成级联更新

否则 low-priority bucket 会与 global bucket 的瞬时预算脱节，导致 dynamic adjustment 在 low-priority 维度上失效。

#### 4.3.3 设计约束

实现时应遵守下面这条规则：

- **不要用 `global_bucket.current_refill_rate_us * ratio` 直接作为 low-priority bucket 的 base budget**
- **不要把 low-priority bucket 解释成额外容量来源**

否则会把“配置定义的预算份额”和“动态调节后的瞬时流量”混成一层语义，导致 capacity / refill / metrics 的解释不一致。
也会让实现误以为 low-priority quota 可以叠加到 keyspace/global quota 之外，导致总量语义错误。

这样做的原因：

- 语义与现有 `global-cpu-millicores` / `max-read-cpu-ratio` 一致
- 不需要引入第二套“节点总 CPU”计算口径
- 更符合当前 resource control 的边界

### 4.4 Configuration Proposal

建议新增如下配置项：

```toml
[resource-control.cpu-throttle]

# 是否启用 low priority DAG 全局 CPU 控制
# 默认 false
low-priority-dag-global-enabled = false

# low priority DAG 最多可使用的 read CPU 全局预算比例
# 范围 [0.0, 1.0]
# 示例: 0.6 表示最多使用 60%
low-priority-dag-global-ratio = 0.6

```

### 配置建议

- `low-priority-dag-global-ratio` 建议默认不生效，保持向后兼容
- ratio 为 0 时应等价于禁用
- `estimated_cpu_per_request_us` 最好为 low priority DAG 单独配置，避免重 CPU 的 low priority 查询污染 normal DAG 的估算
- low priority DAG 的独立估算默认启用，不提供额外开关配置
- V1 是否覆盖 stream DAG 作为固定实现边界，不提供配置开关

### 4.5 Accounting Model

实际 CPU 记账应当同时写入：

1. **真实 keyspace bucket**
2. **low-priority global bucket**

但资源统计和 keyspace usage 归属仍然保留在真实 keyspace 维度，不新增 fake keyspace 参与 usage 汇总。

### 原则

- **配额控制可以是双重的**
- **资源归属必须是真实的**

否则会影响后续 CPU usage、fair allocation 和 PD service_limit 的正确性。

### 4.6 Estimation Model

V1 不为 low priority DAG 单独引入 estimate 配置或独立 getter，直接复用现有 keyspace 级 `estimated_cpu_per_request_us` / `AdaptiveEstimator` 路径。

理由：

- low-priority 请求不一定天然比 normal DAG 更重，单独固定 default estimate 容易把低优请求整体估高或估低
- 当前实际 CPU usage 已经回写到 keyspace 级 `AdaptiveEstimator`，继续让 low-priority 请求走单独 estimate getter 会让“读路径”和“写回路径”不一致
- 共享 estimate 路径能让 low-priority 与 normal DAG 一起收敛到同一个 keyspace 的真实 CPU 分布
- 估算偏低时会触发 runtime token 追加，估算偏高时 Drop 时归还，正确性不依赖估算精度

如果后续 `tikv_cpu_throttle_low_priority_dag_actual_to_estimated_ratio` 指标显示 low-priority 与 normal DAG 的 CPU 分布长期显著不同，可以考虑在 keyspace 侧的 `AdaptiveEstimator` 中引入 `(keyspace_id, request_class)` 维度。V1 不做这一步，避免把 estimate 模型复杂化。

### 4.7 Interaction with Existing Features

### 与 read pool priority 的关系

保留现有 `CommandPri::Low` 调度逻辑，不替代 read pool 的 low-priority queue。

新增 low-priority global bucket 的作用是：

- 在现有 CPU throttle admission 阶段，进一步限制 low priority DAG 的总 CPU 预算

也就是说：

- read pool priority 解决“排队优先级”
- low-priority global bucket 解决“总 CPU 预算”

### 与 keyspace CPU throttle 的关系

新增 bucket 是补充，不替代现有 keyspace throttle。

#### Burst 模式交互

low priority DAG 的 keyspace 层 burst 语义与普通请求保持一致，**不做特殊排除**。

原因：low-priority global bucket 本身已经是类级别的硬上限（`ratio × global_cpu_us`），它在 burst 路径之前检查。因此：

- 当某个 keyspace 的低优请求耗尽自身 keyspace quota 后，如果 burst 条件满足（global 有余量），仍可走 keyspace burst 路径从 global bucket 借 token
- 但整个低优类别的总消耗永远不超过 low-priority bucket 的上限，因为 **low-priority bucket 检查在前，burst 分配在后**
- 即使走 burst 路径，也必须先通过 low-priority bucket 分配，否则直接被拒绝

这里的“硬上限”边界需要明确：

- 它约束的是 low-priority 这一类请求在同一 interval 内可持有 / 消耗的总 token
- 它**不是**“low-priority 请求永远不能从 global bucket 记账”
- burst 只决定真实 keyspace quota 不足时，后续 token 从哪条底层路径记账；不会凭空绕过 low-priority bucket
- 初始 admission 和运行期追加 token allocation 都必须先通过 low-priority bucket，因此 burst 不会把 low-priority 总量抬高到 `ratio` 之上

这也意味着，low-priority global budget 耗尽时，低优请求无论是否走 burst 路径都会被拒绝——这仍然是一个有效的硬上限，只是不额外限制 keyspace 层的 burst 弹性。

排除 burst 是多余的约束：如果 low-priority global bucket 还有剩余（说明整体低优 CPU 未超限），人为阻止 keyspace 层 burst 只会让可用 token 被闲置。

### 与 PD service_limit 的关系

不建议在 V1 把 low-priority global bucket 接入 PD service_limit。

原因：

- 这是一个节点内的请求类别预算，不是 PD 侧的 keyspace quota
- 混入 PD service_limit 会让配置来源和责任边界变复杂

建议 V1 仅使用本地静态配置。

### 4.8 V1 Admission Placement

当前 unary DAG 的执行路径是：

```text
parse request
  -> spawn into read_pool
  -> inside read_pool task:
       wait CPU token
       execute DAG
```

V1 建议保持这个 admission placement，不在 `spawn_handle()` 之前新增 pre-spawn admission。

V1 的理由是：

- 核心目标是限制 low priority DAG 的总 CPU 消耗，这一点由 bucket 本身保证，不依赖 admission check 是放在 pre-spawn 还是 read pool 内部
- 它与现有 keyspace CPU throttle 的实现模式对称，改动面更小
- 避免在 V1 引入 permit 生命周期、remote offload 回退、以及额外 deadline 对齐等复杂度

这也是一个显式取舍。V1 暂不解决下面这类问题：

- low priority DAG 已经进入 read pool，但仍在内部等待 low-priority global budget
- 大量 low priority DAG 在 read pool 内部 sleep + retry，导致 task slot、调度开销或内存占用增加

另外需要说明一点：V1 里 remote offload 的最终决定时机晚于 token 分配。

也就是说，某些 low priority DAG 可能已经按本地路径拿到了 low-priority token，随后在 handler build 阶段才决定走 remote handler。对这类请求，V1 不需要额外 special case：

- 它们会沿现有 settle / Drop 语义归还未使用 token
- 由于本地实际 CPU 消耗通常接近 0，low-priority token 会被全额或近乎全额归还

因此，V1 只需要保证 settle 语义正确，不要求为 remote offload 单独增加一套 admission 分支。

因此，V1 需要配套 observability 来回答下面的问题：

- low priority DAG 的 in-pool wait 是否显著
- unified read pool 的 `running_tasks` / queue size / `MaxPendingTasksExceeded` 是否在 low priority flood 下明显升高
- normal priority DAG 的调度等待是否因此受到连带影响

如果这些现象在线上被持续观测到，再推进 V2 的 pre-spawn admission 会更合适。

## 5. Implementation Plan

### Phase 1: Model and Config

目标：把 low-priority global bucket 作为一个独立控制对象引入，而不影响现有 keyspace quota 模型。

变更方向：

- 扩展 `CpuThrottleSettings` / `CpuThrottleConfig`
- 增加 low priority DAG 专属配置项
- 明确 ratio 到 bucket capacity 的换算规则
- 保持现有 keyspace quota、PD service_limit、fair allocation 逻辑不变

涉及文件：

- `components/resource_control/src/config.rs`
- `components/resource_control/src/cpu_config.rs`
- `etc/config-template.toml`

### Phase 2: Add Low-Priority Global Bucket

目标：在 CPU throttle manager 中引入新的 bucket，但不把它注册成 keyspace bucket。

变更方向：

- 在 `CpuThrottleManager` 中新增 low-priority DAG global bucket
- low-priority bucket 的 base budget 明确从 `global_cpu_us` 推导，不从瞬时 `current_refill_rate_us` 推导
- 新增请求分类逻辑，用于识别 low priority DAG
- 为 low-priority bucket 增加独立的 allocate / release / actual usage settle 流程
- 明确 low-priority bucket 在双 bucket admission 中支持 partial-allocation rollback
- 在现有 `CpuThrottleManager::adjust_refill_rates()` 调用链中加入 low-priority bucket 的级联更新，而不是额外新增独立触发器
- 不复用 `keyspace_id` 作为 low-priority bucket 的身份

#### CpuTokenHandle 扩展方案

扩展现有 `CpuTokenHandle`，新增一个可选的 low-priority bucket 引用：

```text
CpuTokenHandle {
  ...（现有字段不变）
  low_priority_bucket: Option<Arc<CpuTokenBucket>>,
  low_priority_allocated_us: AtomicU64,
}
```

settle（Drop）时，如果 `low_priority_bucket` 为 `Some`，则与 keyspace bucket 一起归还未用 token：

```text
if let Some(lp_bucket) = &self.low_priority_bucket {
    lp_bucket.release(allocated - actual)
}
```

这样 low priority DAG 的双 bucket 生命周期统一在一个 handle 内管理，调用方无需感知额外结构。non-low-priority 请求的 `low_priority_bucket` 为 `None`，不影响现有路径。

涉及文件：

- `components/resource_control/src/cpu_throttle.rs`
- `components/resource_control/src/limiter.rs`

### Phase 3: Integrate Unary / Batch DAG Path

目标：在 coprocessor unary DAG 的现有 CPU throttle 路径中接入 low-priority global bucket。

变更方向：

- 在 `endpoint.rs` 中识别 `CommandPri::Low + RequestType::CoprocessorDag`
- low priority DAG 走“existing in-pool admission path + low-priority global bucket”
- 保持 normal/high priority DAG 走原路径
- batch task 内部复用 unary DAG 路径，不新增第二套逻辑
- 不引入 pre-spawn permit
- 真实 keyspace CPU throttle 继续保留在现有执行路径内部
- retry loop 以“整次双 bucket admission”为单位；如果 low-priority bucket 已成功但 keyspace bucket 失败，必须先释放 low-priority token，再 sleep + retry

涉及文件：

- `src/coprocessor/endpoint.rs`

### Phase 4: Observability

目标：让 low priority budget 的效果可观测、可调优。

建议新增指标：

- `tikv_cpu_throttle_low_priority_dag_bucket_available_us`
- `tikv_cpu_throttle_low_priority_dag_bucket_capacity_us`
- `tikv_cpu_throttle_low_priority_dag_wait_duration_seconds`
- `tikv_cpu_throttle_low_priority_dag_allocations_total`
- `tikv_cpu_throttle_low_priority_dag_request_cpu_time_seconds`
- `tikv_cpu_throttle_low_priority_dag_actual_to_estimated_ratio`
- `tikv_cpu_throttle_low_priority_dag_cpu_token_wait_duration_seconds`
- `tikv_cpu_throttle_low_priority_dag_keyspace_wait_duration_seconds`

关键要求：

- low-priority 维度单独打点
- 不复用 keyspace label 伪装成 fake keyspace
- 能区分等待发生在 read pool 内部的 CPU token retry 阶段，还是 keyspace throttle 阶段
- 能把 low-priority wait 与 unified read pool 的 `running_tasks` / queue size / `MaxPendingTasksExceeded` 关联起来看

判断 V1 是否成立的关键观测是：

- low priority DAG 的主要等待时间是否集中在 read pool 内部的 CPU token retry 或 keyspace wait
- unified read pool 的 `running_tasks` / queue size / `MaxPendingTasksExceeded` 是否在 low priority flood 下明显升高
- normal priority DAG 的调度等待是否因此受到连带影响

如果后两项显著，说明仅靠 in-pool admission 已无法满足隔离诉求，应尽快推进 V2 的 pre-spawn admission。

涉及文件：

- `components/resource_control/src/metrics.rs`

### Phase 5: Tests

目标：验证控制语义正确，且不会伤害现有 keyspace throttle。

建议测试分层：

1. 单元测试
   - low-priority global bucket 的配额换算
   - low-priority global bucket 由 `global_cpu_us * ratio` 初始化
   - dynamic adjustment 时，low-priority bucket 的 current refill rate 与 global bucket 按相同比例收缩
   - `adjust_refill_rates()` 被调用时，low-priority bucket 的 current refill rate 会与 global bucket 同步级联更新
   - low-priority bucket 的 allocate / release / actual settle
   - keyspace bucket 分配失败时，low-priority bucket 的 partial-allocation rollback
   - `enable_burst = true` 且 keyspace quota 耗尽时，只要 low-priority bucket 仍有余量，low-priority DAG 仍可沿现有 burst 路径继续分配
   - 即使 burst 条件满足，只要 low-priority bucket 耗尽，low-priority DAG 仍必须被拒绝
   - non-low-priority 请求不受影响
   - low-priority 请求同时受 real keyspace quota 和 low-priority global quota 约束

2. endpoint 集成测试
   - low priority DAG 在 quota 用尽后被等待或拒绝
   - low priority DAG 在 V1 中沿现有 read pool 内部路径等待 low-priority bucket，这是显式设计选择
   - 当 low-priority global budget 充足但 keyspace bucket 紧张时，low priority DAG 仍可能在 read pool 内部等待 keyspace token
   - 上述场景在 V1 中视为已知行为，测试需要明确验证并记录
   - 当 low-priority bucket 先分配成功、keyspace bucket 后失败时，请求在 retry 期间不会继续持有 low-priority token
   - same keyspace 下 normal DAG 不被 low-priority budget 直接吞掉
   - 不同 keyspace 的 low priority DAG 共享同一个 global low-priority budget
   - remote coprocessor 不在 V1 覆盖范围内；若请求在 handler build 后转为 remote，则通过现有 settle 语义归还 low-priority token，不引入额外 pre-admission permit 语义

3. 回归测试
   - 现有 keyspace cpu throttle 用例继续通过
   - batch DAG 路径行为一致

建议优先覆盖 unary / batch 路径，stream 放到后续 phase。

## 6. V2 Planning

### 6.1 Pre-spawn Admission

Pre-spawn admission 不是 V1 达成核心 CPU cap 目标的必要条件，但如果后续观测到 read pool 内部出现明显的 low-priority 积压，它就是最自然的 V2 演进方向。

适合启动 V2 的信号包括：

- 大量 low priority DAG 在 read pool 内部因为 low-priority global budget 不足而长时间 sleep + retry
- unified read pool 的 `running_tasks` / queue size / `MaxPendingTasksExceeded` 因 low priority flood 持续升高
- normal priority DAG 的调度延迟、排队或拒绝出现明显连带影响

候选路径：

```text
parse request
  -> pre_admit_low_priority_dag()
  -> spawn into read_pool
  -> inside read_pool task:
       execute DAG
       settle permit with actual CPU usage
```

V2 初版仍建议只前移 low-priority global bucket，而不是在同一阶段把真实 keyspace bucket 一起前移。

#### 6.1.1 落点

建议把 `pre_admit_low_priority_dag()` 放在 coprocessor endpoint 内部，而不是放到更外层的 gRPC service。

推荐位置：

- `parse_and_handle_unary_request()` 负责做 cheap classify
- `handle_unary_request()` 之前或其外层 future 中做真正的 pre-admission

这样做的原因：

- coprocessor endpoint 已经是 DAG unary/batch 路径的统一入口
- 不需要把 admission 逻辑扩散到 server/cloud-server 两套 service 层
- 可以复用现有 coprocessor deadline、error mapping 和 metrics 语义

#### 6.1.2 Local / Remote 判定边界

V2 里，`pre_admit_low_priority_dag()` 仍然不能精确判断最终一定是 local 还是 remote。

原因是 remote offload 的真正决定时机在：

- `parse_request_and_check_memory_locks_impl()` 构造 DAG handler builder 之后
- builder 在拿到 snapshot 时调用 `try_remote_dag_handler(...)`
- 只有这里才会真正设置 `tracker.req_info.is_remote = true`

因此，V2 初版不应尝试在 pre-admission 阶段严格复刻 local/remote 判定，而应采用请求类别级别的控制，并在后续实际走 remote handler 时及时释放或回退 permit。

#### 6.1.3 Permit 模型

建议 `pre_admit_low_priority_dag()` 返回一个真正的 permit，而不是只返回布尔值。

推荐抽象：

```text
LowPriorityDagAdmissionPermit
  - reserved_us
  - admission_deadline
  - bucket handle / token handle
  - settle(actual_cpu_us)
  - release_unused()
```

这样可以保证：

- pre-admission 是可记账的
- permit 生命周期清晰
- observability 和后续调优有基础

#### 6.1.4 Admission Timeout

如果进入 V2，建议再引入：

- `low-priority-dag-max-wait`

它的语义是：

- low priority DAG 在 read pool 之外最多等待多长时间来获取 low-priority global budget

建议 deadline 取值为：

```text
min(real request deadline, now + low-priority-dag-max-wait)
```

这样做的效果是：

- low priority DAG 不会在入口无限等待
- 也不会过早突破请求自身 deadline 语义

### 6.2 Keyspace Estimate Contamination（可选演进）

如果线上观测到 normal DAG 的估算值因 heavy low priority DAG 而持续偏高，可以考虑在 keyspace 侧的 AdaptiveEstimator 引入 `(keyspace_id, request_class)` 维度，让 normal DAG 和 low priority DAG 的估算彼此隔离。

这个改动落在 keyspace bucket 的估算路径，与 pre-spawn admission 和 low-priority global bucket 均无耦合，可独立评估是否值得做。

### 6.3 V1 是否要覆盖 stream DAG

建议：

- V1 不覆盖
- 放到后续阶段单独补

原因：

- stream DAG 当前没有完全复用 unary DAG 的 CPU throttle 执行链路
- 先做 unary/batch 可以降低引入风险

## 7. Open Questions

### 7.1 是否要接入 fair allocation

V1 不建议。

原因：

- low-priority global bucket 本身就是一个类别预算
- 再叠加 fair allocation 会把语义复杂化

如果后续观察到不同 keyspace 的 low priority DAG 之间也需要更细公平性，再考虑第二阶段扩展。

## 8. Recommended V1

建议先实现一个尽量小而完整的版本：

- 新增 `low-priority-dag-global-enabled`
- 新增 `low-priority-dag-global-ratio`
- 只覆盖 `unary/batch DAG + CommandPri::Low`
- low priority DAG 复用现有 read pool 内部 admission 路径
- V1 不引入 pre-spawn admission
- low-priority bucket 是额外约束，不是额外容量
- 真实 keyspace bucket 先不前移，这是一个显式取舍
- 需要通过 wait-cause 与 read pool 负载指标判断是否需要 V2 pre-spawn admission
- 不使用虚拟 keyspace
- 不接入 PD service_limit
- 不覆盖 stream DAG
- 单独补 observability 和 targeted tests

这个版本的优点是：

- 直接满足“限制 low priority DAG 总 CPU 消耗”这个核心目标
- 与现有 keyspace throttle 模式一致
- 对现有 keyspace throttle 入侵最小
- 语义清晰
- 风险可控
- 后续可以自然扩展到 V2 pre-spawn admission、stream DAG 或其他 request class

## 9. Summary

这个需求是合理且值得做的，但更合适的实现不是“全局虚拟 low_priority_keyspace”，而是：

- **一个新的 request-class global CPU bucket**

它应当作为 low priority DAG 的额外全局 CPU 约束，与真实 keyspace quota 叠加生效：

- 真实 keyspace 继续负责隔离
- low-priority global bucket 负责限制 low priority DAG 的总 CPU 预算

V1 建议先把这个 bucket 以最小改动接入现有 in-pool admission 路径，把 quota 语义、记账、观测和回归测试做稳。

如果后续观测证明 read pool 内部确实出现明显的 low-priority 积压，并开始影响 normal priority 的调度与准入，再推进 V2 的 pre-spawn admission 会更合适。
