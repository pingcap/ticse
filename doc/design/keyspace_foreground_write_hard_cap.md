# Keyspace 前台写路径 Hard Cap 设计

## 背景

TiKV shared-pool / Essential / Premium 场景下，多个 tenant/keyspace 会共享同一组 TiKV scheduler、raft、WAL、memtable、apply 和 RocksDB 资源。写路径需要先解决一个明确的稳定性问题：单个 TiKV 节点上，任意单个 tenant/keyspace 的前台写入不能无限消耗本节点资源。

本文聚焦第一版 hard cap：

- 单个 TiKV 节点上，单个 keyspace 的长期 admitted 前台写入字节速率不能超过配置值，例如 `50MiB/s`；
- 同一 keyspace 的长期 admitted command-derived key 写入速率也不能超过配置值；
- 单个系统合法的大请求可以在执行瞬间超过 per-second refill budget，但超出的部分必须记录为 debt，并在同 keyspace 后续请求继续 admitted 前偿还；
- hard cap 有独立开关，可以在不启用任何其他写路径 admission 策略时单独运行；
- 准入检查只放在 scheduler 写入口、txn-file command 转换之后、latch 获取之前，避免写路径后续多个位置重复排队或拒绝。

自适应写压力治理、LSM-aware 动态容量、集群级 tenant write quota 等属于未来扩展计划，不作为本文 v1 正文机制的一部分。

## 目标

1. 对每个 TiKV 节点上的每个 keyspace 执行 store-local 长期 bytes/sec hard cap。
2. 对每个 TiKV 节点上的每个 keyspace 执行 store-local 长期 keys/sec hard cap。
3. 在 scheduler 写入口、latch 获取之前完成 admission，不持有 latch 或 scheduler task slot 等待 token。
4. 为 hard cap 提供独立开关和 observe / enforce 两种模式。
5. 状态规模与活跃 keyspace 数量成正比，而不是与总 keyspace 数量成正比。
6. 支持阈值、burst、等待预算和模式热更新，不需要重启 TiKV。

## 非目标

1. 本方案不提供跨 store 或集群级公平性。cap 是 store-local、keyspace-local 的。
2. 本方案不动态推导节点物理安全写容量。配置 cap 是产品或 operator 给出的绝对上限。
3. 本方案不引入 per-keyspace write pool。物理 scheduler/write execution pool 仍然共享。
4. 本方案不替代现有 scheduler pending/inflight protection、client retry、region balance、store scale-out 或集群级容量治理机制。
5. 本方案不把 bytes/sec 和 keys/sec 合并成单一抽象单位。两个维度保持独立、可解释。

## 术语

- **Tenant**：本文等价于 keyspace。运行时状态以 `keyspace_id` 为 key。
- **Store-local cap**：配置值在每个 TiKV 节点上独立生效。一个 keyspace 可以在承载其写流量的每个节点上消耗最多该 cap。
- **Foreground write**：进入 TiKV scheduler 写路径的客户端写请求。
- **Hard-cap gate**：按 per-store、per-keyspace bytes/sec 和 keys/sec 执行绝对上限。
- **Admission permit**：请求通过 admission 后持有的准入凭证。permit 在请求完成、取消或失败时做一次性 reconcile/drop。
- **Keys**：从请求 key/mutation 数量估算出的 write keys。TiKV 并不总是能直接知道 SQL row 数，因此第一版使用 command-derived key count 作为 estimator。这个值不是精确 SQL rows，而是更贴近 TiKV scheduler、latch、raft/apply 固定开销的 key/mutation 维度。

## 总体设计

前台写 hard cap 的路径如下：

```text
write request
  -> extract admission input
       keyspace_id
       estimated_write_bytes
       estimated_write_keys
       deadline
  -> existing hard protection
       global pending bytes
       per-keyspace pending bytes
       scheduler too-busy / recovery rejection
  -> normalize write command
       build TxnFileCommand when needed
  -> write hard-cap admission, after normalization and before task slot/latch
       per-keyspace byte bucket
       per-keyspace key bucket
       per-keyspace pending queue
       normalized dominant-cost virtual-time dispatch
  -> create WriteAdmissionPermit
  -> get_task_slot / new_task_context
  -> latch acquire
  -> execute / try_spawn
  -> process_write
  -> permit.reconcile(actual_bytes, actual_keys)
```

controller 只有一个写路径 checkpoint。hard cap 不在 latch 之后或 process-write 内部再次做 admission，避免出现多个队列、多个 timeout 语义和重复扣 token。

### 准入 hook 位置

hard-cap admission 必须挂在 `Scheduler::schedule_command` 中 normalized write command 之后，而不是 `run_cmd` 中现有 `too_busy` 检查附近。

原因是 `TxnFileCommand` 在 `schedule_command` 内由普通写命令转换而来，转换完成后会以转换后的 `Command::TxnFile` 重新进入 `schedule_command`。如果 hard-cap hook 放在 `run_cmd` 或转换前的位置，txn-file 写入会按转换前 shape 估算，或者绕过转换后命令的准入。

实现顺序应固定为：

```text
schedule_command(...)
  -> if cmd.can_build_txn_file():
       build TxnFileCommand
       schedule_command(Some(cid), txn_file_cmd, ...)
       return
  -> apply write-hard-cap admission on the converted/current command
  -> get_task_slot / new_task_context
```

admission 输入必须来自转换后的 command。`Command::write_bytes()`、`estimate_write_keys()` 和大请求 accounting 都在这个位置计算。

### Bypass 策略

v1 hard cap 只约束普通 foreground tenant writes。以下命令默认 bypass hard-cap gate，但应记录低基数 bypass metrics：

- `cmd.readonly() == true` 的 read/read-phase command；
- `cmd.priority() == High` 的系统、内部、清理类或高优先级写命令；
- recovery / shutdown / region validation 已经拒绝的命令。

这与现有 `need_flow_control()` 语义保持一致，避免 GC、resolve、split/merge、内部清理等系统路径被 tenant hard cap 误伤。如果后续产品需要限制某类 high-priority tenant write，应作为显式 allowlist/denylist 配置，而不是默认纳入 v1 hard cap。

### Controller 层次

1. **Existing hard protection**：保留现有 global/per-keyspace pending write bytes、scheduler too-busy、recovery rejection 等极端保护。
2. **Hard-cap buckets**：每个活跃 keyspace 拥有 byte bucket 和 key bucket。
3. **Active-keyspace scheduler**：按 keyspace 分组排队，并选择 normalized dominant-cost virtual time 最小且 ready 的 keyspace，避免一个被 throttle 的 keyspace 阻塞其他 ready keyspace，同时让大请求支付与成本成比例的公平性代价。
4. **Permit lifecycle**：按 estimated bytes/keys reserve，请求结束后按 actual bytes/keys reconcile，把估算误差转成返还或 debt。

### 运行模式

| Hard cap | Mode | 行为 |
| --- | --- | --- |
| off | any | 保持现有行为。 |
| on | observe | 只计算 would-wait / would-reject，不 delay、不 queue、不 reject。 |
| on | enforce | 执行 byte/key token bucket admission，必要时 queue 或返回 `SchedTooBusy`。 |

当 `hard-cap.enabled = true` 时，controller 被实例化。v1 hard-cap controller 不依赖任何未来扩展组件。

## Hard Cap 模型

每个活跃 keyspace 拥有两个独立 token bucket：

```text
hard_byte_bucket[keyspace_id]
hard_key_bucket[keyspace_id]
```

二者独立是刻意设计：

- byte rate 保护 WAL、memtable memory、raft log bytes 和大 value 流量；
- key rate 保护大量小写入造成的 scheduler、latch、raft/apply 固定开销；
- 两个维度都直接暴露给产品和运维，不隐藏进单一抽象单位。

通常只有两个 bucket 都能按预估值完成 reserve 时，admission 才成功：

```text
allow = try_reserve_hard_cap(estimated_write_bytes, estimated_write_keys)
```

`try_reserve_hard_cap` 必须在 controller lifecycle lock / 同一 admission 临界区内完成两个 bucket 的 check + reserve。实现可以先判断两个 bucket 是否都足够再一起扣减，也可以在第二个 bucket reserve 失败时回滚第一个 bucket 的 reservation；无论哪种方式，都不能留下只扣 byte 或只扣 key 的半扣状态。

超大请求是正常 “token 足够” 规则的唯一例外。如果某个请求的 estimated byte 或 key cost 大于对应的 bucket capacity，只要现有 storage 系统认为它是合法请求，hard-cap controller 就不额外定义单请求大小上限。相反，当该请求是当前 keyspace 队首请求、bucket 没有历史 debt、且 bucket 已经 refill 到 full 时，controller 可以让 bucket balance 变成负数来 reserve 该请求。负数 balance 就是 bucket debt；后续 refill 必须先偿还 debt，再增加 available tokens。只要 debt 存在，同一 keyspace 的后续请求不能继续无条件扩大 debt，必须先等待 refill。

enforce mode 下两个维度都是必需的。`hard-cap.enabled = true` 表示 byte line 和 key line 都是启用的硬限制；如果未来产品形态希望只限制其中一个维度，应建模为显式 per-dimension switch，而不是把阈值 `0` 静默解释为 unlimited。

### Bucket Refill

对于每个活跃 keyspace：

```text
byte_refill_rate = max-bytes-per-sec
key_refill_rate  = max-keys-per-sec

byte_capacity = byte_refill_rate * byte-burst-seconds
key_capacity  = key_refill_rate  * key-burst-seconds
```

推荐默认值：

```text
refill-interval = 100ms
max-bytes-per-sec = "50MiB"
max-keys-per-sec = 0
byte-burst-seconds = 1.0
key-burst-seconds = 1.0
```

`max-keys-per-sec = 0` 仅在 `hard-cap.enabled = false` 时允许存在，使默认配置可以保持 dormant。启用功能前，产品或 operator 必须设置正数 key cap。

bucket 根据 elapsed time 连续 refill，并计算精确的 next-ready wake time。`refill-interval` 为配置兼容和校验而保留，但不再控制 write scheduling；它不是 virtual-time round 或 quantum，也不改变归一化公平成本。

### 大请求

hard cap 是速率限制，不是请求大小限制。v1 不新增 hard-cap 专属的单请求最大大小配置。请求合法性仍由现有 storage 机制负责，例如普通 proposal 的 raft entry size validation，以及大事务的 txn-file/chunk 机制。

当一个系统合法请求大于当前 bucket capacity 时，controller 只通过 queue-head overdraw 规则 admit；监控还可以把超过一秒配置 quota 的请求归类为大请求：

```text
large_byte_request = estimated_write_bytes > max-bytes-per-sec
large_key_request  = estimated_write_keys  > max-keys-per-sec

byte_overdraw_request = estimated_write_bytes > byte_capacity
key_overdraw_request  = estimated_write_keys  > key_capacity

if request is keyspace queue head
   AND relevant bucket has no debt
   AND relevant bucket is full
   AND all non-overdraw dimensions are ready:
    admit and record debt
else:
    wait until the condition is true, or fail with SchedTooBusy after effective_wait
```

例如 `max-bytes-per-sec = 50MiB` 且 `byte-burst-seconds = 1.0` 时，一个 idle keyspace 如果 byte bucket 已经 refill 到 50MiB，可以 admit 一个 200MiB 的 txn-file request。admit 后 byte bucket 变成 `-150MiB`，后续 refill 必须先偿还这笔 debt，同一 keyspace 才能继续 admit 更多消耗 byte 的写请求。长期 admitted rate 仍然被 cap 限制，但该请求会制造一个有意允许的瞬时写资源峰值。这类请求必须进入独立 metrics 并打结构化日志，使 operator 能确认瞬时需求超过配置 refill budget 的场景。

## 准入语义

### 快速路径

只有所有 hard-cap 维度都 ready，或请求满足大请求 overdraw 条件时，fast path 才能立即 dispatch：

```text
hard_cap_ok =
  hard-cap disabled
  OR (
    byte dimension is normally ready or large-request overdraw-ready
    AND key dimension is normally ready or large-request overdraw-ready
    AND same keyspace pending queue is empty
  )

dispatch_now =
  existing hard protection ok
  AND hard_cap_ok
  AND pending/inflight caps ok
```

`same keyspace pending queue is empty` 表示同一个 keyspace 下没有更早进入 hard-cap pending queue、正在等待 token 或 dispatch 的请求。如果该 keyspace 已有 pending backlog，新请求即使当前 token 够，也必须进入该 keyspace 的 FIFO queue，不能通过 fast path 插队到老请求前面。这个约束只维护同 keyspace 内的顺序；其他 keyspace 是否有 backlog 不影响本 keyspace 的 fast path。

即使走 fast path，只要创建了 `WriteAdmissionPermit`，byte bucket 和 key bucket 都必须按当前 request 的 `estimated_write_bytes` / `estimated_write_keys` reserve 或 overdraw。fast path 不是 bypass path。

### 排队路径

如果请求不能通过 fast path，且 hard-cap queued caps 允许，则进入对应 keyspace 的 pending queue。所有 keyspace queue 共享同一个 hard-cap controller 和 dispatch loop。

hard-cap queue 位于 `get_task_slot` / `new_task_context` 之前，所以 queued request 不会进入现有 `running_write_bytes` / `running_write_bytes_by_keyspace` 统计。controller 必须自己维护显式队列边界：

```text
max-queued-requests
max-queued-bytes
max-queued-keys
max-queued-requests-per-keyspace
max-queued-bytes-per-keyspace
max-queued-keys-per-keyspace
```

queued state 按 ownership 拆分：scheduler registry 拥有不可复制的执行 payload，controller queue 只拥有 admission metadata：

```text
scheduler.queued_write_admission[cid] = QueuedWrite {
  command,
  callback,
  prepared_latches,
  tracker,
  trace_context,
}

controller.QueuedWriteAdmission {
  cid,
  deadline,
  keyspace_id,
  estimated_write_bytes,
  estimated_write_keys,
  enqueue_time,
}
```

scheduler 必须在调用 controller `submit` 前发布 `QueuedWrite`。immediate Admit/Reject 会 remove 该 entry，并把 ownership 返回提交路径；Queued 则保留 registry ownership，等待后续 action。这个顺序关闭了并发 permit completion、timer drain 或 config update 在 command/callback owner 尚不存在时就 pop controller item 的窗口。调用 `submit` 前已释放 scheduler-map lock，因此它不会与 controller lifecycle lock 嵌套。每个 controller action 都能在 schedule 或 reject 前 exactly-once remove 已注册 owner。

进入 queue 时增加 global/per-keyspace queued request、byte、key 计数；dispatch、timeout、shutdown、cancel 任一路径都必须 exactly-once 移除计数并执行 callback。不能把 callback 留在无 owner 状态，也不能在 shutdown 时丢弃 queued request 而不返回错误。

如果 global queued cap 满，或某个 keyspace 的 per-keyspace queued cap 满，返回现有 `SchedTooBusy`。hard-cap reason 只进入 metrics/log，不扩展 client-visible error。

dispatch loop 在以下事件发生时唤醒：

- byte bucket refill；
- key bucket refill；
- permit completion 释放 inflight；
- config hot update 改变 limit。

对 queued request，下一次 eligible dispatch time 是两个 token 维度都 normally ready 或 overdraw-ready 的最晚时刻：

```text
wait_until = max(
  byte_bucket.next_ready_or_overdraw_ready_at(estimated_write_bytes),
  key_bucket.next_ready_or_overdraw_ready_at(estimated_write_keys),
)
```

只有两个维度都 ready 时，请求才会被 dispatch。对大于 bucket capacity 的请求，ready 表示该 bucket 已经偿还历史 debt 并 refill 到 full capacity，因此可以产生一笔新的 debt。这能避免同一 keyspace 连续无限扩大大请求 debt。

### Controller Action 与锁语义

hard-cap controller 拥有可变 admission state，但不能在持有 lifecycle lock 时执行外部副作用。具体来说，持锁期间不能执行 callback，不能回调 `Scheduler::schedule_command`，不能进入 `get_task_slot` / `new_task_context`，不能 spawn task，也不能等待 timer。

每个 controller entrypoint 都应遵循同一模式：

1. 获取 lifecycle lock；
2. 校验并更新 controller state，包括 bucket tokens、queued counters、pending/inflight counters、debt 和 config generation；
3. 构造一个或多个显式 `WriteAdmissionAction`；
4. 释放 lifecycle lock；
5. 在锁外执行这些 action。

具体 action 名称是实现细节，但 v1 至少需要以下几类 action：

```text
AdmitWithPermit(command, callback, prepared_latches, permit)
AdmitWithoutPermit(command, callback, prepared_latches)
Reject(callback, SchedTooBusy, reason)
WakeAt(deadline)
```

`AdmitWithPermit` 用于 hard-cap enforce 后继续正常 scheduler path。`AdmitWithoutPermit` 用于 bypass request、observe/off mode，以及 mode 从 enforce 切到 observe/off 时 drain 出来的 queued request。`Reject` 使用现有 client-visible `SchedTooBusy` 执行 callback，hard-cap reason 仍只进入 metrics/log。

这种拆分用于避免 re-entrant deadlock 和 callback ownership bug。state transition 和 counter 变化相对于其他 hard-cap operation 是原子的；scheduler re-entry 和 callback execution 只能在释放 lifecycle lock 后发生。

### Keyspace 级调度公平性

controller 不能把所有 queued request 放进一个全局 FIFO。全局 FIFO 会产生跨 keyspace 的队头阻塞：如果队首请求属于一个 token 不足的 keyspace，后面属于其他 ready keyspace 的请求也会被卡住。

v1 使用 active-keyspace admission state 加 per-keyspace pending queue。top-level scheduler 使用 **normalized dominant-cost virtual time**：

```text
active_keyspaces: map<keyspace_id, ActiveKeyspaceAdmissionState>
virtual_time_floor: 新建/重新激活 keyspace 的单调 join frontier

ActiveKeyspaceAdmissionState {
  pending_queue,
  hard_byte_bucket,
  hard_key_bucket,
  virtual_time,     # 宽无符号整数；不截断超大请求 debt
  pending_bytes,
  pending_keys,
  pending_count,
  inflight_bytes,
  inflight_keys,
  inflight_count,
}
```

调度规则：

- 每个 keyspace 拥有自己的 byte bucket 和 key bucket。一个 keyspace 不能消耗另一个 keyspace 的 hard-cap token。
- 同一个 keyspace 内，v1 `pending_queue` 使用 FIFO。hard-cap controller 不按 command priority、deadline 或 estimated cost 在 keyspace 内部重排请求。command priority 在 admission 后交给现有 scheduler 使用，不用于重排 per-keyspace hard-cap queue。后来的同 keyspace 请求不能绕过队首请求。
- top-level dispatch 扫描非空 keyspace，选择 `virtual_time` 最小者。实现复用 `tikv_util::fairness` 的通用最小 virtual-time 选择规则，但 queue、bucket、counter 和单一 lifecycle lock 仍由 write controller 拥有。
- 选中 keyspace 后只检查该 keyspace 的队首请求。如果 byte 或 key bucket blocked，本轮扫描记录 `min(bucket_ready_at, admission_deadline)`，跳过该 keyspace，并继续寻找其他 ready keyspace。只有所有非空 keyspace 都 blocked（或达到 bounded action batch）时，才返回记录到的最早 wake time。
- token reservation、FIFO pop、virtual-time charge、pending/inflight accounting 和 permit creation 在 write-admission lifecycle lock 内作为一个原子 transition 完成。返回的 `Admit`/`Reject` action、callback 和 scheduler re-entry 均在锁外执行。
- `VT_SCALE` 表示一秒 normalized service。cost 直接使用配置的每秒 byte/key quota，与 token bucket 的连续 refill timing 解耦：

```text
VT_SCALE = 1_000_000

byte_cost = ceil(estimated_write_bytes * VT_SCALE / max(max-bytes-per-sec, 1))
key_cost  = ceil(estimated_write_keys  * VT_SCALE / max(max-keys-per-sec, 1))

dominant_cost = max(
  byte_cost,
  key_cost,
)

virtual_time = saturating_add(virtual_time, dominant_cost)
```

- 热路径使用 ceiling division、fixed-point `u128` virtual time 和 saturating arithmetic，不保存 floating-point 状态。没有单请求大小上限，也不照搬 read path 的一秒 maximum virtual-time lag：超大 write 增加完整 dominant cost，后续同 keyspace work 必须携带完整公平性 debt。
- enforce mode 下所有 admission（包括 empty-queue fast path）都在 reserve token 时 charge virtual time。fast path 仍然 work-conserving：本 keyspace 无 backlog 且自己的 bucket ready 时，不等待无关 keyspace；一旦在 contention 下排队，之前 fast-path charge 会决定公平位置。
- 新建或重新激活的 keyspace 从单调 system virtual-time floor 开始；该 floor 由 active keyspace 最小 virtual time 推进且不会后退。因此 idle keyspace 既不会承受无限历史惩罚，也不会积累无界追赶 credit。
- 所有 keyspace cap 相同时，该算法提供 equal dominant-resource fairness。未来如果存在 per-keyspace cap override，refill rate 已通过 cost denominator 体现权重，不再叠加第二个 multiplier。
- 每次 dispatch loop iteration 应产出有上限的 actions 数量，保持 lifecycle lock 持有时间可预测。
- 如果某 keyspace 已有 pending backlog，同 keyspace 新请求必须进入该 per-keyspace queue，不能通过 fast path 绕过队列。

byte bucket 和 key bucket 仍然分别执行硬限制；virtual time 只决定跨 keyspace 调度顺序，不把 bytes/sec 和 keys/sec 合并成产品可见的单一 quota。大于 bucket capacity 的请求可以从 full bucket reserve 并形成 token debt；同 keyspace 后续请求必须等待 token debt，而完整 virtual-time charge 独立保持跨 keyspace 公平性。

不采用“最近窗口最少消耗者优先”作为 v1 主调度策略。该策略依赖回看窗口：窗口太短容易抖动，窗口太长会让 tenant 因过去 burst 被惩罚过久；idle tenant 重新 active 时也可能因为近期消耗接近 0 而获得过强优先级。它还需要排序或 heap，并且 bytes/keys 两个维度很难自然合并成一个稳定的“最近消耗最低”排序值。最近窗口 bytes/keys 消耗可以作为 metrics、debug 信号，或未来调度器的 tie-breaker，但不作为 v1 主调度算法。

因此 v1 在单 TiKV 节点内提供的公平性是：

- hard-cap token 隔离：tenant A 不能偷 tenant B 的 byte/key quota；
- 调度机会隔离：一个被 throttle 的 keyspace 不会因为位于全局队首而阻塞其他 ready keyspace；
- dominant-cost dispatch fairness：大 bytes 或大 keys 请求会比小请求推进更多 virtual time，因此不会按 request count 获得相同资源份额；
- 配置权重公平：如果未来存在 per-keyspace cap override，byte/key bucket 的 refill rate 就是该 keyspace 的权重。

它不承诺跨 store 或集群级公平，也不承诺当所有 keyspace cap 之和超过节点物理写容量时还能保持低延迟。

### 超时和拒绝

hard cap 使用同一等待语义：

```text
effective_wait = min(max-admission-wait, remaining_request_deadline)
```

默认值：

```text
max-admission-wait = "10ms"
```

如果请求在 `effective_wait` 之前仍无法 admitted，返回现有 client-visible `SchedTooBusy` / `ServerIsBusy`。v1 不扩展 storage error type 或 protobuf reason；client 看到的 reason 仍是当前固定 scheduler busy 语义。

hard-cap 内部 reason 只进入 metrics 和结构化日志，并应从 v1 开始枚举完整集合：

- `write_hard_cap_bytes`
- `write_hard_cap_keys`
- `write_hard_cap_both`
- `write_hard_cap_large_request_bytes`
- `write_hard_cap_large_request_keys`
- `write_hard_cap_large_request_both`

如果多个维度同时紧，metrics/log 中记录第一个导致请求无法在 deadline 前 admitted 的维度，并在 debug log 中记录所有 blocked dimensions。large-request reason 在请求以超过 per-second refill budget 的 estimated cost 被 admitted 或 queued 时记录，不表示请求被拒绝。未来如果产品要求 client-visible hard-cap reason，需要单独设计 storage error/protobuf 映射，不能只修改本文 controller。

### 观察模式

`mode = "observe"` 必须保持行为中立。controller 只计算 estimated bytes、estimated keys、would-wait time、would-overdraw / would-large-request reason 和 shadow bucket state，但不 queue、不 reject、不 delay，也不 reserve 真实 hard-cap token。

该模式只用于校准 key estimator 和产品阈值。observe mode 下写路径行为应与现有行为等价，除了 metrics/log 开销。

### Mode 切换语义

mode 变化属于 hot config update，并在与 admission、dispatch、permit reconcile/drop、idle cleanup 相同的 lifecycle lock 下应用。controller 仍然使用上文 action 模式：持锁更新 controller state，然后在锁外执行任何 queued request action。

切换规则如下：

- `off` 或 `observe` 切到 `enforce`：没有真实 hard-cap pending queue 需要继承。config generation 改变后的新普通 foreground write 使用真实 byte/key bucket 并创建 permit。已经 admitted、且没有 permit 的旧请求不做 retroactive charge。
- `enforce` 切到 `observe` 或 `off`：新请求立即停止 hard-cap delay 和 reject。持有 lifecycle lock 时 drain 所有 hard-cap queued requests，exactly-once 移除它们的 queued request/byte/key counters，并返回 `AdmitWithoutPermit` actions。释放锁后执行这些 actions。drained requests 不创建 hard-cap permit。
- `observe` 切到 `off`：observe mode 没有真实 queue 和真实 permit，shadow accounting 可以立即丢弃。
- `off` 切到 `observe`：只初始化 shadow bucket state。不 queue、不 reject、不 delay，也不创建真实 permit。

mode 切换前已经创建的 permit 仍必须 exactly-once reconcile 或 drop。从 `enforce` 切到 `observe` 或 `off` 时，只要旧 permit 仍 inflight 或 debt 尚未清零，就不能丢弃 active keyspace state。如果这些 permit 完成前又重新启用 `enforce`，新 enforced request 继续作用于同一个 active keyspace state，并看到保留的 inflight/debt。idle state 只有在 pending/inflight 都为 0、debt 清零且 TTL 过期后 retire。

## 准入凭证生命周期

hard cap permit 包含两个 token reservation：

```text
WriteAdmissionPermit {
  keyspace_id,
  config_generation,
  estimated_write_bytes,
  estimated_write_keys,
  hard_byte_permit: TokenPermit,
  hard_key_permit: TokenPermit,
  reconciled: AtomicBool,
}
```

正常完成时：

```text
permit.reconcile(actual_write_bytes, actual_write_keys)
```

规则：

- `reconcile()` 和 `drop()` 必须由 one-shot flag 保护，确保 inflight 和 tokens 只释放一次。
- `WriteAdmissionPermit` 只能在 byte bucket 和 key bucket 都成功 reserve 后创建；两个 bucket 的 check + reserve 必须具备原子语义，不能暴露半扣 token 状态。
- 如果实际 bytes/keys 小于预估值，返还多 reserve 的部分。
- 如果实际 bytes/keys 大于预估值，不阻塞 completion path。将 delta 记录为 bucket debt，使后续 refill 先偿还 debt，再增加 available tokens。
- 如果请求执行前被取消，`drop()` 返还全部 estimated byte/key reservation，且不更新 estimation EWMA。
- 如果 latch acquisition 等待，permit 保留。latch wait 是正常路径，不是失败。
- `config_generation` 只用于 metrics/log 和排查。permit 不持有独立旧 generation bucket；reconcile 必须回到当前 keyspace admission state，在 lifecycle lock 下应用返还或 debt。

hard cap 复用 `ActiveKeyspaceAdmissionState` 中的 pending/inflight accounting：

```text
pending_bytes
pending_keys
pending_count
inflight_bytes
inflight_keys
inflight_count
```

## 估算和对账

### 预估字节数

第一版使用现有 `Command::write_bytes()` 路径。该路径已经用于 scheduler pending-write accounting 和 storage metrics。

对于 `TxnFileCommand` 等转换后的 command，应在转换后的 write command 上执行 admission，使估算基于真实写入形态。

### 预估 key 数

增加一个 admission-only helper：

```text
estimate_write_keys(cmd: &Command) -> u64
```

建议第一版映射：

| Command kind | Estimated keys |
| --- | ---: |
| `Prewrite` / `PrewritePessimistic` | `mutations.len()` |
| `Commit` / `Rollback` | `keys.len()` |
| `AcquirePessimisticLock` / `AcquirePessimisticLockResumed` | `keys.len()` |
| `PessimisticRollback` | `keys.len()` |
| `PessimisticRollbackReadPhase` | read phase，不进入 hard-cap gate；后续生成的 write command 重新准入 |
| `ResolveLockLite` | `resolve_keys.len()` |
| `ResolveLock` | 如果已有 concrete resolve keys，用 `resolve_keys.len()`；如果是 txn-file resolve，用 txn-file visible key/lock count；否则 fallback |
| `ResolveLockReadPhase` | read phase，不进入 hard-cap gate；后续生成的 write command 重新准入 |
| `Cleanup` / `TxnHeartBeat` / `CheckTxnStatus` / `CheckSecondaryLocks` | `1`，除非命令被 high-priority/system allowlist bypass |
| `TxnFileCommand` | 转换后估算；优先使用 txn-file chunk/iterator 暴露的 visible key/lock count，否则 `max(1, write_bytes / key-estimate-fallback-bytes)` |
| Raw batch put/delete | batch key count |
| Single-key raw/txn write | `1` |
| Range commands | visible key/range count, fallback `1` |
| Unknown write command | `max(1, write_bytes / key-estimate-fallback-bytes)` |

helper 必须使用 saturating arithmetic。对于会消耗 scheduler/write 资源的 foreground write，它不应返回 `0`。

mapping 必须在 `Command` 已完成 txn-file 转换之后执行。任何 read phase command 如果在执行后产生 `NextCommand` 写命令，该写命令重新进入 `schedule_command` 时再执行 hard-cap admission。

### 实际 key 数

TiKV 无法对每类 command 都拿到精确 SQL row 数。v1 用 admission 时同一套 command-derived key count 做 key reconcile。如果后续 command 暴露更精确的实际 key/mutation 数量，或 SQL 层透传逻辑 row 数，可以用于 reconcile，并按 command kind 更新 estimator EWMA。除非有 SQL 层透传，否则该维度应按 keys/sec 理解，而不是精确 SQL row-rate。

## 配置

```toml
[resource-control.write-admission]
max-admission-wait = "10ms"
active-keyspace-ttl = "60s"
max-queued-requests = 10000
max-queued-bytes = "512MiB"
max-queued-keys = 1000000
max-queued-requests-per-keyspace = 1000
max-queued-bytes-per-keyspace = "64MiB"
max-queued-keys-per-keyspace = 100000

[resource-control.write-admission.hard-cap]
enabled = false

# store-local per-keyspace absolute limits.
max-bytes-per-sec = "50MiB"
# Must be set to a positive product value before enabling hard cap.
max-keys-per-sec = 0

refill-interval = "100ms"
byte-burst-seconds = 1.0
key-burst-seconds = 1.0

# Fallback for commands whose key count cannot be inferred exactly.
key-estimate-fallback-bytes = "1KiB"

mode = "enforce"  # "observe" | "enforce"
```

校验规则：

- `max-bytes-per-sec >= 0`
- `max-keys-per-sec >= 0`
- queued request、byte、key caps 必须为正；
- 如果 `hard-cap.enabled = true`，`max-bytes-per-sec` 和 `max-keys-per-sec` 都必须为正；
- burst seconds 必须为正；
- `refill-interval` 必须为正；
- `key-estimate-fallback-bytes` 必须为正；
- `mode` 必须是 `observe` 或 `enforce`。

热更新：

- threshold、burst、fallback 和 mode 变化应支持 hot update；
- mode 变化遵循 “Mode 切换语义” 中的显式规则，包括关闭 enforce 时在 lifecycle lock 外 drain queued requests；
- reconfiguration 会递增 hard-cap config generation，但 generation 不代表独立容量池；
- v1 首选原地更新 active keyspace bucket 参数，并在同一把 lifecycle lock 下串行化 admission、reconfiguration、permit reconcile/drop 和 idle cleanup；
- 新请求和旧 permit 都作用于同一个 active keyspace state。调低 cap 时不能创建一个满 token 的新 bucket 让新请求立即消耗完整新 burst；
- 原地更新时保留 available tokens、inflight、pending 和 debt，并按新 capacity clamp available tokens；
- idle state 只有在 pending/inflight 都为 0、debt 清零且 TTL 过期后 retire。

### 配置所有权和热更新路径

runtime controller owned by storage txn scheduler。它需要访问 `Command`、`SchedulerTaskCallback`、task slot 和 scheduler shutdown 生命周期，所以不应放在 read/CPU resource-control worker 内部。

配置 namespace 可以继续放在 `[resource-control.write-admission]`，表示这是 resource-control policy 的一部分；但实现必须明确热更新桥接路径：

```text
resource_control::ConfigManager
  -> validate [resource-control.write-admission]
  -> publish typed ResourceEvent::UpdateWriteAdmission(...)
  -> storage scheduler subscriber
  -> Scheduler::update_write_admission_config(...)
```

storage scheduler 持有 controller，并在 lifecycle lock 下应用新配置。write hard-cap 不复用现有 read/CPU token bucket；它只复用 resource-control 的配置发布/观测归属。

## 可观测性

metrics 默认暴露低基数聚合信号，并可选暴露 Top-N keyspace 明细。

建议 metrics：

```text
tikv_write_hard_cap_admission_total{result,reason}
tikv_write_hard_cap_wait_duration_seconds{reason}
tikv_write_hard_cap_estimated_bytes_total
tikv_write_hard_cap_estimated_keys_total
tikv_write_hard_cap_actual_bytes_total
tikv_write_hard_cap_actual_keys_total
tikv_write_hard_cap_debt{dimension="bytes|keys"}
tikv_write_hard_cap_large_request_total{dimension="bytes|keys"}
tikv_write_hard_cap_large_request_cost{dimension="bytes|keys"}
tikv_write_hard_cap_overdraw_amount{dimension="bytes|keys"}
tikv_write_hard_cap_active_keyspaces
tikv_write_hard_cap_config_generation
```

可选 Top-N/debug metrics：

```text
tikv_write_hard_cap_keyspace_rate{keyspace_id,dimension="bytes|keys"}
tikv_write_hard_cap_keyspace_pending{keyspace_id,dimension="bytes|keys"}
tikv_write_hard_cap_keyspace_inflight{keyspace_id,dimension="bytes|keys"}
tikv_write_hard_cap_keyspace_tokens{keyspace_id,dimension="bytes|keys"}
```

对于 Essential / 高密度部署，默认不应导出完整 per-keyspace metrics。默认导出 Top-N 加 `others`，或只在 debug mode 下启用完整 keyspace labels。

`reason` label 从 v1 起固定全集枚举：

```text
write_hard_cap_bytes
write_hard_cap_keys
write_hard_cap_both
write_hard_cap_large_request_bytes
write_hard_cap_large_request_keys
write_hard_cap_large_request_both
write_hard_cap_queue_full
write_hard_cap_keyspace_queue_full
write_hard_cap_bypass
```

这些 reason 是 metrics/log-only，不改变 client-visible `ServerIsBusy` reason。

结构化日志应包含：

```text
keyspace_id
reason
estimated_write_bytes
estimated_write_keys
available_byte_tokens
available_key_tokens
max_bytes_per_sec
max_keys_per_sec
large_request_dimensions
overdraw_bytes
overdraw_keys
debt_bytes_after_admit
debt_keys_after_admit
wait_ms
deadline_remaining_ms
config_generation
```

监控 dashboard 需要显式展示大请求面板：admitted large request 的 rate/count、large request cost 的 max/P99 与 `max-bytes-per-sec` / `max-keys-per-sec` 的对比、当前 debt 和预估 debt repayment time，以及产生 large-request overdraw 的 Top-N keyspaces。该面板是必需的，因为大请求可以在执行瞬间超过配置的 per-second refill budget，但通过 debt 保持长期 hard cap。

## 与现有 Scheduler 保护的关系

现有 scheduler hard protection 仍然生效：

- global running write bytes；
- per-keyspace running write bytes；
- scheduler too-busy checks；
- recovery rejection 和 region/key validation。

新的 hard-cap admission 应在 `get_task_slot` / `new_task_context` 之前执行。这样 queued admission request 不会占用 task slot，也不会膨胀 `running_write_bytes`。

hard cap 不替代 pending/inflight caps。token bucket 控制长期速率；pending 和 inflight caps 控制 queue memory 与 admitted concurrency。

## 发布计划

### Phase 0: Observe Mode

- 实现 hard-cap admission controller 和 shadow buckets。
- 配置 `hard-cap.enabled = true` 且 `mode = "observe"`。
- 不 queue、不 reject。
- 记录 would-wait、would-overdraw、large-request metrics、estimated bytes、estimated keys 和 command-kind estimator quality。
- 为真实 workload 校准 `max-keys-per-sec` 和 key estimation。

### Phase 1: Enforce Mode

- 使用保守 cap 启用 `mode = "enforce"`。
- 验证单个 TiKV 上单个 keyspace 的长期 admitted rate 受配置的 bytes/sec 和 keys/sec 限制。单个大请求可以在瞬间超过 per-second refill budget，但必须产生 debt、限制同 keyspace 后续 admission，并出现在 large-request metrics/logs 中。
- 验证固定 client-visible `SchedTooBusy` 行为，以及 metrics/log hard-cap reason。
- 验证 byte/key cap 调低和调高的 hot update。

### Phase 2: Production Rollout

- 对 Essential / Premium 分别确认默认配置和 override 来源。
- 默认保持低基数 metrics；按需打开 Top-N/debug keyspace labels。
- 根据 observe/enforce 结果调整 key estimator、large-request observability 和告警阈值。

## 测试计划

单元测试：

1. Byte bucket 对单个 keyspace 执行 `max-bytes-per-sec`。
2. Key bucket 独立于 bytes 执行 `max-keys-per-sec`。
3. 普通请求只有 byte bucket 和 key bucket 都有 token 时才通过。
4. 系统合法的 byte-heavy 大请求可以从 full bucket admit，产生 byte debt，并记录 large-request metrics/logs。
5. 系统合法的 key-heavy 大请求可以从 full bucket admit，产生 key debt，并记录 large-request metrics/logs。
6. `permit.reconcile()` 对 overestimated bytes/keys 只返还一次。
7. underestimated bytes/keys 产生 debt 且不阻塞 completion。
8. `permit.drop()` 只释放一次 reservation。
9. hot update 调低 cap：原地更新 bucket 参数，保留 inflight/debt，available tokens 被新 capacity clamp，不产生满 token 新 bucket。
10. observe mode 不 delay、不 reject、不改变真实 token。
11. `TxnFileCommand` 转换后才执行 admission；转换前普通 command 不额外扣 hard-cap token。
12. queued request timeout / shutdown / cancel 都 exactly-once 释放 queued counters 并执行 callback。
13. 从 enforce mode 切到 observe/off 时，drain queued requests，exactly-once 移除 queued counters，不为 drained requests 创建新 permit，并在 lifecycle lock 外 dispatch。
14. controller entrypoints 返回显式 actions，且持有 lifecycle lock 时不执行 callback、不 re-enter scheduler。
15. normalized dominant cost 使用 ceiling division，对 bytes-heavy 请求按 byte 维度计费，对 keys-heavy 请求按 key 维度计费。
16. 在 ready 队首中按累计 virtual time 选择；minimum-VT keyspace blocked 时会被跳过，不阻塞 ready peer。
17. 所有非空 keyspace 都 token-blocked 时，dispatch 返回 bucket/deadline 的最早 wake time。
18. 超大请求把完整 `u128` virtual-time debt 记账，不受一秒 lag clamp 截断，后续 dispatch 偿还该排序 debt。
19. 新建和重新激活 keyspace 从单调 virtual-time floor 加入，idle 后不会获得无界追赶优先级。
20. per-keyspace `pending_queue` 使用 FIFO；同 keyspace 内后来的更小、更高优先级或更早 deadline 请求，都不能在 hard-cap controller 内绕过队首请求。
21. enforce-mode fast path 每次 admission 都与 token reservation 原子 charge virtual time；hot rate update 及 observe/enforce/off transition 保留 counter、debt 和 permit reconciliation 正确性。
22. scheduler ownership 在 controller queue 可见前完成注册；即使 config drain 并发发生在 `submit` 返回 Queued 与 caller 处理结果之间，也会 exactly-once 消费 command/callback；immediate Admit/Reject 则返还 tracker/trace/callback ownership，且不残留 registry entry。

集成测试：

1. 单 keyspace heavy write 在单 store 上被限制到 `50MiB/s`。
2. 单 keyspace 小 key 高 QPS 写入在 bytes 很低时仍会被 keys/sec 限制。
3. 同一 store 上两个 keyspace：一个 capped heavy keyspace 不消耗另一个 keyspace 的 hard-cap tokens。
4. queue timeout 返回现有 `SchedTooBusy` / `ServerIsBusy`，同时 metrics/log reason 正确。
5. admission wait 不持有 latch 或 task slot。
6. observe mode 记录 would-throttle metrics，但不 reject。
7. hot update 修改 byte/key thresholds 不需要 TiKV 重启。
8. 单 keyspace 灌满 hard-cap admission queue 时，只拒绝该 keyspace 或 global queue 满时的新请求，不阻塞其他 ready keyspace。
9. high-priority/system/internal write 命令 bypass hard cap，且只记录 bypass metrics。
10. equal caps 且请求成本混合时，发送大 bytes-heavy 请求的 keyspace 每次 dispatch 推进更多 virtual time，小请求 keyspace 不会被 request-count round-robin 不公平压制。
11. bytes rate 相近但 key count 差异很大时，keys-heavy keyspace 按 key 维度计费，不能通过 request-count scheduling 压制 small-key tenants。
12. 大 txn-file 写入，例如 50MiB/s cap 下的 200MiB request，在 keyspace idle 时可以 admitted，产生 debt，出现在 large-request 监控中，并在 debt 偿还前 throttle 同 keyspace 后续写入。

性能检查：

- hard cap 关闭：scheduler write fast path 无可测回退；
- hard cap observe mode：只增加低成本估算和 shadow accounting；
- hard cap enforce mode 但 idle：O(1) active-state lookup 和低成本 token check；
- hard cap enforce mode 且 active keyspace 较多时：通用 fairness 规则扫描 active-keyspace `HashMap`，bounded action batch 保持 lifecycle lock 持有时间可预测；
- Essential 密度：active-keyspace admission state 可以承受数千个 configured keyspaces，常驻状态受 active keyspaces 数量约束。

## 未来扩展计划

以下能力可以复用同一个 pre-latch admission checkpoint，但不进入 v1 hard-cap 正文机制：

1. **Pressure-driven cost gate**：当节点写路径出现 WAL、memtable、L0、pending compaction、apply backlog 等真实压力时，用一个共享容量 gate 动态降低总 admitted write traffic。它应作为 hard cap 之外的独立 gate，保持独立开关。
2. **LSM-aware dynamic capacity**：根据写路径物理压力动态调整有效 refill rate，使物理安全容量低于产品 hard cap 时能够自动收紧 admission。
3. **大请求分片或执行期 shaping**：对大 batch、`TxnFileCommand` 或导入类写入，如果未来需要降低瞬时资源峰值，可以后续设计可恢复的 chunking/re-admission 或 write-path shaping。这与 v1 hard-cap admission debt 是独立能力。

未来扩展必须继续遵守同一个原则：scheduler 写入口只有一个 admission checkpoint；不同 gate 可以共享 active-keyspace state、pending queue 和 permit lifecycle，但不能在写路径后续新增第二套独立 admission 队列。

## 待确认问题

1. Essential 和 Premium 的 large-request monitoring 默认告警阈值应如何设置？
