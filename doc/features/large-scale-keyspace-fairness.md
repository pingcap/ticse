# 海量 keyspace 下的 keyspace fairness：Active Set + Shared Lane

> 状态：设计草案（2026-10-23）
> 适用范围：unified read pool（`readpool.unified.keyspace-fairness`）、
> write scheduler（`storage.scheduler-keyspace-fairness`）、
> cloud_worker `coprocessor-fairness`，三者共用 `YatpKeyspaceFairQueue`。
> 本设计只针对 keyspace fairness 路径，不涉及非 fair 模式。

## 1. 背景与问题

### 1.1 现状

Keyspace fairness 由 `tikv_util::fairness`（`MultiGroupFairQueue`、`FairRegistry`）和
`tikv_util::yatp_pool::YatpKeyspaceFairQueue` 实现：

- 每个 keyspace 一个 fair group，按 virtual time（VT）选最小者调度。
  VT 由 `KeyspaceFairnessRecorder` 按每次 poll 的 wall time 或 CPU time 记账。
- read pool 另有一个全局 CPU gate（`FairGlobalCpuAdmissionController`）做节点级保护。
- 每个 keyspace 的控制只有 VT 份额和 `max-tasks-per-keyspace`。

`FairRegistry` 的设计前提是“少量或中等数量、相对稳定的 group”（见 `fairness.rs`
文档和 `MAINTAINER_GUIDE.md` 第 8.2 节）。

### 1.2 在 10^5 – 10^6 个 keyspace 时的瓶颈

| 位置 | 每个 keyspace 的常驻成本 | 随 N 增长的工作 |
|---|---|---|
| `MultiGroupFairQueue` | 一个 group，内含 inner queue，multilevel 下有 3 个 `SegQueue` | 每次 `pop` 在 read lock 下扫描全部 group，`find_entry_with_min_vt`，O(G)；每个新 keyspace 首次 push 都要拿 registry write lock，阻塞所有 worker |
| group 生命周期 | 空闲 120s 后才删，cleanup 每 60s 一次 | G ≈ 最近 2–3 分钟有过请求的 keyspace 数。1M keyspace 每 3 分钟各发 1 个请求，G 就接近 1M |
| `KeyspaceMetrics`（开启时） | 每个 pool、每个 keyspace 约 99 个时间序列 | 每 60s 扫描一次全部 handle |

粗略量级：`pop` 扫描 G 个 group，每个 group 都要读其 inner queue 的 `len`，
即 G 次随机内存访问。G=10K 时每次 pop 约 0.1–0.8ms，与默认 1ms 的 time slice
同一量级；G=100K 时调度器本身就会崩溃。具体数值待第 10 节的 bench 确认。

### 1.3 根因

fair queuing 的份额本来只在当前竞争者之间分配（`share_i = C / Σ_{backlogged} 1`），
空闲 keyspace 在算法上不占份额。问题出在实现：group 的生命周期跟随“最近是否有流量”，
而不是“是否需要独立账本”。于是每个有过请求的 keyspace 都持有一个 group，
调度成本随 keyspace 总数增长，而不是随真正竞争资源的 keyspace 数增长。

## 2. 目标与非目标

线上的典型问题是一两个 keyspace 负载特别大，把资源吃满；多个 keyspace 同时很忙的情况极少。
本设计主要防这类极端情况，同时让海量 keyspace 不再带来按 N 增长的开销。

目标：

- 调度相关状态和周期性工作为 O(K + S)，与 keyspace 总数 N 无关。
  K 为 active keyspace 上限，可配置，建议 16；S 为 shared lane 数，由 S = K/2 推出。
  下文的具体数字都以 K = 16、S = 8 为例。
- 长尾 keyspace 在热路径上没有任何独占状态：没有 fair group、没有独立的 metrics 序列、
  没有常驻 map entry。
- 近似保持 max-min fairness：
  - 重负载 keyspace 不能饿死长尾；
  - 长尾请求延迟低；
  - 新出现的重负载 keyspace 在约 1–2s 内被隔离。
- 复用现有组件：`MultiGroupFairQueue`、`FairRegistry`、`FairnessRecorder`、
  `KeyspaceFairnessRecorder`、`FairGlobalCpuAdmissionController`。
  read pool、write scheduler、cop-worker 三处一次实现，同时受益。

非目标：

- **租户硬上限**：只做 work-conserving 的公平调度，空闲时单个租户可以用满资源。
  节点级保护继续由现有的全局 CPU gate 负责。
- **租户权重**：所有租户等权。
- 写路径端到端的 CPU 归因（raftstore、apply）。

## 3. 核心思路

在 max-min fairness 下，需求低于公平份额的 keyspace 会被完全满足。
它不需要独立的 VT 账本，只需要被及时调度。只有需求超过公平份额的 keyspace
才需要独立账本，才需要和其他 keyspace 互相约束。

- 重负载 keyspace：用量占比 ≥ θ = 1/K = 6.25% 时晋升为 active，独占 group，
  彼此之间按 VT 公平竞争。用量占比 ≥ 1/K 的 keyspace 最多只有 K 个，所以 K 个名额够用。
- 长尾 keyspace：按 hash 汇入 S = 8 个 shared lane。每个 lane 就是一个普通 group，
  权重为 1，和 active group 一样按 VT 竞争。

**为什么 S = K/2**。判断晋升用的是实际用量，而 keyspace 在 lane 中时，它的用量被
lane 的份额封顶。长尾饱和、有 b 个 active 同时忙时，一个 lane 最少只能拿到 1/(S + b)。
设重负载 keyspace 在自己 lane 中执行的比例为 f（流量很大时 f 接近 0.8–1），
它能被识别的条件是 `f / (S + b) ≥ 1/K`，即 `b ≤ K·f − S`：

| b | S = 16 时 lane 最少份额 | S = 8 时 lane 最少份额 |
|---|---|---|
| 1 | 5.9%（< θ，无法晋升） | 11.1% |
| 2 | 5.6%（< θ） | 10.0% |
| 4 | 5.0%（< θ） | 8.3% |
| 8 | 4.2%（< θ） | 6.25%（临界） |

S ≥ K 时，只要有一个 active 在忙，藏在 lane 里的重负载就可能永远达不到阈值。
取 S = K/2，可以保证在不超过约 K/2 个 active 同时忙时，重负载仍能晋升。

S 更小（例如 K/4）能进一步放宽识别条件，但长尾保底更低（b = 1–2 时从 80%–89% 降到
67%–80%），晋升前受影响的长尾比例翻倍，每个 lane 的热点也翻倍。目标场景下重负载会
占满自己 lane，K/2 的识别余量已经足够，因此取 K/2。如果以后需要更强的识别能力，
优先降低 θ，而不是减少 lane 数。

**长尾保底**。有 b 个 active keyspace 忙时，长尾整体至少拿到 `S / (S + b)` 的份额：
b = 1–2（目标场景）时约 80%–89%，b = 16（极端情况）时仍有 33%。
一两个重负载 keyspace 因此无法压制长尾，而 work-conserving 保证空闲时重负载可以用满资源。

## 4. 设计

### 4.1 总体结构

```
spawn / push(task, keyspace_id)
   │  route = classifier.route(keyspace_id)        // ArcSwap 快照查表，无锁
   ├─ Active(ks) ─► group Keyspace(ks)    最多 K 个
   └─ Tail       ─► group Lane(h(ks) % S)，S = K/2
   task cell 记录本次进入的 group

pop：MultiGroupFairQueue 在 ≤ K+S 个 group（K = 16 时为 24）中选 VT 最小者，算法不变
   若弹出的任务来自 lane，而它的 keyspace 已晋升 → 转推到 Keyspace(ks)，继续 pop（懒迁移）

poll 记账（KeyspaceFairnessRecorder → FairnessRecorder<u32>，接口不变）：
   group = route(ks)
   inner.increase_vt / decrease_vt(group, vt)
   record_usage(ks, used_us)
      active：该 keyspace 的精确计数器
      tail  ：lane 计数器 + 系统抽样

classifier tick（每 1s，CAS 门控，在 push 路径上顺带执行，沿用现有 maintenance 模式）：
   读取 active 计数器增量，drain tail 抽样
   → 晋升：创建 group 且 VT 起点为 max_vt，把来源 lane 的 VT 降到下界
   → 满员时替换占比最低的 active
   → 发布新快照
```

改动集中在 `tikv_util::yatp_pool`，外加一个小的 trait 扩展和一个 `FairRegistry` 接口。
read pool、scheduler、cop-worker 只需要新增一项配置。

### 4.2 Group key 与路由

```rust
/// Scheduling group of a keyspace task in the keyspace fair queue.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub enum KeyspaceGroupKey {
    /// A keyspace with its own virtual-time ledger.
    Keyspace(u32),
    /// A shared lane for long-tail keyspaces, selected by keyspace hash.
    Lane(u16),
}
```

- `MultiGroupFairQueue<K, …>` 本身就是泛型，直接换 key 类型即可，`fairness.rs` 的核心算法不用改。
- metrics 使用另一个枚举 `KeyspaceMetricsKey`，8 个 lane 合并为一个 `Tail`，见 4.8 节。
- `ActiveKeyspaceClassifier` 持有 `ArcSwap<ActiveSnapshot>`，其中
  `ActiveSnapshot` 是按 keyspace id 排序的 `Vec<Arc<ActiveKeyspace>>`，只包含 ≤ K 个条目，
  查找用二分，不需要哈希。
  `ActiveKeyspace` 只有一个字段 `used_us: AtomicU64`，即精确用量。
  所有租户等权，`ActiveKeyspace` 不带权重，也不带 gate；metrics handle 由
  `KeyspaceMetrics` 按 key 缓存，不放在这里。
  快照只在成员变化时重建，频率 ≤ 1 次/s。`Arc<ActiveKeyspace>` 跨快照复用，
  计数不会丢。
- `route(keyspace_id)`：在快照中命中返回 `Keyspace(ks)`，未命中返回
  `Lane(lane_of(ks))`。`lane_of` 用乘法 hash，不直接取模，以免连续分配的 keyspace id
  落在一起。
- `max-active-keyspaces = 0`（默认）时不创建 classifier，每个 keyspace 都是
  `Keyspace(ks)`，行为与现状一致。

### 4.3 Shared lane

- lane 数 S = K/2（整数除法），由 K 推出，不单独配置。lane 和普通 group 完全一样：
  - inner queue 沿用 pool 的策略：read pool 用 multilevel，scheduler 和 cop-worker 用 FIFO；
  - 权重为 1，VT 记账方式与 active group 相同，不需要任何缩放。
- 取 S = 8 的原因：
  1. **晋升可识别**：S < K 才能保证 lane 中的重负载能达到晋升阈值，见第 3 节。
  2. **长尾保底**：长尾整体至少拿到 `8 / (8 + 忙碌 active 数)` 的份额。
  3. **晋升前隔离**：重负载 keyspace 在晋升前只能消耗自己所在 lane 的那一份，
     其它 7 个 lane 的 VT 更低，会先被调度。受影响的只有同一 lane 的约 1/8 长尾，
     持续 1–2 个 tick。
  4. **分散热点**：`SegQueue`、`len` 原子量和 VT CAS 不会集中在一条 cache line 上。
- **lane 内部**：同一 lane 的长尾 keyspace 之间不做公平调度，按 inner queue 的顺序执行。
  它们的用量都低于晋升阈值，这样处理在目标场景下足够。
- **未采用的方案**：lane 权重按近期成员数动态调整（例如用 linear counting 估计 distinct 数），
  可以在长尾整体超载时更接近严格 max-min。目标场景是一两个重负载 keyspace，
  固定权重已能保证长尾 ≥ 80%，因此不引入。

### 4.4 用量统计

用量只用于分类，与 VT 解耦，避免 precharge 和 lag clamp 干扰统计。

- 给 `FairnessRecorder` 加一个默认空实现的方法：
  ```rust
  /// Records the measured usage of one poll, independent of virtual time.
  fn record_usage(&self, _k: K, _used_us: u64) {}
  ```
  `KeyspaceFairnessRecorder::observe_poll` 中已经算出了 `used_us`（wall 或 CPU，
  取决于 `use-wall-time`），在那里多调一次即可。
- **active**：`ActiveKeyspace.used_us.fetch_add(used_us)`，精确计数。
- **tail**：按 lane 用量生成带权记录，再用蓄水池抽样限制内存：
  ```
  prev = lane.used_us.fetch_add(used_us)
  crossings = (prev + used_us) / Q − prev / Q        // Q = 1000µs
  if crossings > 0 { reservoir.record(ks, crossings) }
  ```
  `UsageReservoir` 每个窗口最多保留 1024 条 `(keyspace_id, quanta)` 记录。
  前 1024 条全部保存；第 n 条记录随机生成 `j ∈ [0, n)`，若 `j < 1024` 则替换
  第 j 个槽位，否则丢弃新记录。顺序执行时每条输入记录的保留概率都是 `min(1, 1024/n)`，
  不会只留下窗口前段的记录。一次长 poll 的记录可以代表多个 quantum，必须保留其权重。
  槽位使用固定长度的 `AtomicU64` slice，高 32 位为 keyspace id，低 32 位为 quanta，
  每个缓冲区占 8 KiB；累计记录数用原子计数。quanta 超过 `u32::MAX` 时饱和，
  对应单条记录约 49.7 天的用量。抽中后直接原子写入，省去槽锁和记录序号；
  接受并发乱序写入时旧记录覆盖新记录的可能偏差，用于近似热点分类。
- 每个生产者持有当前缓冲区的 `ArcSwap` guard。tick 切换两个复用的缓冲区，
  等旧 guard 释放后聚合旧窗口；等待期间新窗口继续接收记录。
  因此槽位数组无须全局 mutex，但暂停的旧窗口生产者可能延迟一次分类。
  设窗口共生成 n 条记录、保留 m 条，估计用量为 `Σ retained_quanta × Q × n/m`；
  无记录时估计用量为零。active 和 lane 的精确用量分母不做缩放。
  因此即使生成记录数远大于容量，候选者用量也不会被固定容量封顶。
  聚合用一个 tick 内复用的 `HashMap<u32, u64>`：每次 tick 先 `clear()` 再填充，大小 ≤ 1024。
  判定完成后不保留任何 tail keyspace 的信息，因此 tail keyspace 没有跨 tick 的常驻状态。

### 4.5 分类 tick

tick 每秒一次，在 push 路径上用 CAS 门控，复用 `maintain_queue_if_needed` 的模式，
工作量 O(K + S + 当轮 sample 数)。

1. **汇总**：
   - `total` = Σ active 增量 + Σ lane 增量（都是精确值）；
   - `total_eff = max(total, 1s)`，即至少按 1 个 worker 跑满计。
     这样空闲节点上不会因为分母很小而误判晋升。
2. **晋升**：
   - tail 候选的占比 = `estimated_used_us_i / total_eff`，占比 ≥ θ = 1/K 即晋升。
     K = 16 时 θ = 6.25%；目标场景中把资源吃满的 keyspace 远高于这个值。
   - 判定只用上一个窗口，不做平滑，求快。新的重负载 keyspace 在 1–2 个 tick 内被隔离。
   - 晋升时依次：
     1. 创建该 keyspace 的 group，并把它的 VT 抬到至少 `max_vt`：重负载 keyspace
        不应获得新 group 的 1s 信用；
     2. 把来源 lane 的 VT 降到下界（`decrease_vt(Lane(l), u64::MAX)`，现有接口会截到
        `max_vt − max_vt_lag`）：这个 lane 偏高的 VT 主要是重负载 keyspace 造成的，
        应还给同 lane 的长尾；
     3. 发布快照。
     原因见 4.6 节“新 group 的初始 VT”。
3. **满员时替换**：
   - 已有 K 个 active 时，找出上一个窗口占比最低的 active。它的占比 < θ/2 才替换，
     否则候选者本轮留在 lane 中。
   - 一定能找到可替换者：候选占比 ≥ θ 时，其余 K 个 active 的占比之和 ≤ 1 − θ，
     至少一个 ≤ (1 − θ)/K < θ。只有约 K+1 个 keyspace 同时接近 θ 时（极少见），
     替换才会因为 θ/2 的条件而不发生。
   - 被替换者要重新涨到 θ 才能再次晋升，θ/2 与 θ 之间的 2 倍间隔用于防止反复替换。
4. **发布**：成员有变化才重建快照并 `ArcSwap::store`。

**不做主动降级**。变轻的 active keyspace 继续持有独立 group，这不会损害公平性
（独立账本对它自己和别人都不比 lane 差），代价只是占用一个名额。名额只在满员且有新的
重负载候选时才需要，届时由第 3 步按需替换。这样成员变化只发生在晋升和偶尔的替换上，
不需要 `low_ticks`、保持期等状态。

**group 生命周期**：除晋升时由 tick 创建 group 外，其余不变。group 在 push 时按需创建，
空闲 120s 后由现有的 inactive cleanup 回收。
- 空闲的 active 成员的 group 也可能被回收，下次 push 时重建，多一次 registry write lock。
  它空闲了 120s 以上，从下界起步拿到信用与现状一致。
- 被替换成员留下的 group 变空后，同样由 inactive cleanup 回收。

阈值基于实际总用量，而不是 worker 数，因此不受 read pool 在线扩缩容影响。

### 4.6 成员变更时的一致性

- **任务守恒**：task 在 push 时决定落在哪个 group，并记录在 task cell 中。
  除下面的懒迁移外不会在 group 之间移动。`MultiGroupFairQueue` 现有的有界一致性保证
  （不丢任务、`len` 覆盖）不变，只是 group 集合更小了。
- **晋升后的积压：pop 时懒迁移**。重负载 keyspace 在晋升前的 1–2s 里可能已经往 lane
  中塞了大量任务（`max-tasks-per-keyspace` 默认 65536）。如果这些任务留在 lane 里执行：
  - 记账按当前路由记到新 group，lane 的 VT 不增长，lane 一直最优先，积压等于借了
    lane 的优先级在跑；
  - 同 lane 的长尾排在积压后面，可能被阻塞数秒。

  因此 `YatpKeyspaceFairQueue::pop` 中：若弹出的任务记录的 group 是 `Lane(_)`，
  而它的 keyspace 当前路由为 `Keyspace(ks)`，就把它推入 `Keyspace(ks)`（更新记录的 group）
  并继续 pop。每次 pop 最多迁移 32 个，超过则直接执行当前任务。
  - 任务始终在队列中：pop 使 `len` 减一，转推使 `len` 加一。期间若另一个 worker 看到
    `len == 0`，说明这个任务是队列中唯一的任务，它会由正在迁移的 worker 执行，
    不会出现有任务却无人处理的情况。
  - 转推直接调用内层 `MultiGroupFairQueue::push`，不经过 `YatpTaskQueue::push`，
    因此不会在 pop 中重入 tick。
  - 被替换的 keyspace 留在独立 group 里的任务不迁移，在原 group 中执行完即可。
- **晋升**：迁移后，同一 keyspace 的新旧任务可能交错执行，不保证跨 group 的 FIFO：
  - read pool 本来就有 multilevel 重排；
  - write scheduler 的正确性由 latch 保证，fairness 文档也只承诺 keyspace 内 FIFO；
  - 需要在 `scheduler-keyspace-fairness.md` 中注明这一例外。
- **替换与 push 竞争**：push 可能拿到旧快照，路由到刚被替换掉的 keyspace 的 group。
  该 group 若已被回收，`ensure_entry_with_op` 会重建它（拿一次 write lock，很少发生），
  任务不会丢。这个 group 之后由 inactive cleanup 回收。
  因此 G ≤ K + S + 最近约 3 分钟内被替换掉的成员数，而替换本身很少发生。
- **记账跨越切换**：precharge 记在 lane，晋升后 observe 的修正记到新 group。
  误差不超过每个在途 poll 的 precharge（≤ 100µs），可以接受。
- **新 group 的初始 VT**：现有规则下新 group 从 `max_vt − max_vt_lag` 起步。
  晋升时如果沿用这条规则：
  - 晋升前重负载 keyspace 的消耗都记在来源 lane 上，该 lane 的 VT 处于 `max_vt`；
  - 新 group 带着 1s（整个 pool 的累计时间）的信用，在追平之前来源 lane 一直排不上；
  - 16 个 worker 上约 60ms 墙钟时间，4 个 worker 上约 250ms，每次晋升发生一次。

  因此晋升时 VT 起点设为 `max_vt`，并把来源 lane 的 VT 降到下界（见 4.5 节）。
  为此给 `FairRegistry` 增加了 `ensure_entry_vt_at_least_max`：确保 entry 存在，并把它的
  VT 抬到至少 `max_vt`（已存在时取 `max(vt, max_vt)`），通过
  `MultiGroupFairQueue::ensure_group_at_max_vt` 暴露。

### 4.7 热路径开销（tail keyspace）

| 操作 | 新增开销 |
|---|---|
| push | 一次 `ArcSwap::load`，一次二分查找（≤ K 个条目），一次 lane hash，task cell 多写一个 group 字段 |
| pop | 比较一次记录的 group 与当前路由；只有晋升后的积压才会触发迁移 |
| 每次 poll 记账 | 两次 `route`（precharge 和 observe 各一次），一次 lane `fetch_add`；跨过 1ms 用量边界时用 `ArcSwap` 读取蓄水池、原子递增记录数，满后做一次随机选择，抽中后原子写入目标槽位 |
| 内存 | 0（无常驻状态） |

相比现状省掉的部分：

- 每个新 keyspace 一次 registry write lock，一次 group 分配（含多个 `SegQueue`）；
- 开启 metrics 时每个 keyspace 约 99 个时间序列；
- O(G) 的 pop 扫描。

`route` 的结果可以缓存在 `KeyspaceFairnessRecorder` 中，按快照 epoch 失效。
是否需要，等 bench 结果再决定。

### 4.8 fairness 路径上其它 per-keyspace 状态

`KeyspaceMetrics` 的 key 从 `u32` 改为：

```rust
/// Label target of per-keyspace pool metrics.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub enum KeyspaceMetricsKey {
    /// Metrics of one keyspace, labeled by its keyspace id.
    Keyspace(u32),
    /// Aggregated metrics of all long-tail keyspaces in shared lanes,
    /// labeled `tail`.
    Tail,
}
```

它与 `KeyspaceGroupKey` 是两个类型，因为语义不同：调度需要区分 8 个 lane，
metrics 只需要区分“独立的 keyspace”和“长尾整体”。映射为 `Keyspace(ks) → Keyspace(ks)`，
`Lane(_) → Tail`。

| 状态 | 处理 |
|---|---|
| `KeyspaceMetrics` 的 per-keyspace handle（read pool 在 `read_pool.rs:1273`、scheduler 在 `sched_pool.rs` 按 spawn 获取） | handle 由队列按 route 提供（`metrics_for_keyspace(ks)`）。label 名仍是 `keyspace_id`：active keyspace 取 keyspace id，长尾取 `tail`。8 个 lane 的 inner queue 和长尾任务共用同一个 `Tail` handle。每个 pool 的基数 ≤ K+1。未开 fairness、只开 metrics 的 pool 没有 classifier，始终使用 `Keyspace(ks)`，行为不变 |
| `UNIFIED_READ_POOL_REJECT_TASKS{keyspace}`（`max-tasks-per-keyspace` 拒绝时打点，永不删除） | active-set 模式下不带 keyspace label，统一记为 `-`：active set 的成员会变化，按 keyspace 打的 label 会随成员轮换不断累积。`max-active-keyspaces = 0` 时仍按 keyspace id 打标签，与现状一致 |
| `KeyspaceTaskLimiter`（`read_pool.rs:102`） | 保留。entry 数只与在途任务和待清理的零计数相关，不随 N 增长 |

## 5. 配置

| 配置项 | 默认值 | 说明 |
|---|---|---|
| `readpool.unified.keyspace-fairness.max-active-keyspaces` | 0 | 即 K。0 表示不开启本模式，每个 keyspace 一个 group，与现状一致。大于 0 时开启本模式，θ = 1/K，S = K/2。取值为 0 或 [2, 256]，仅启动时生效。建议 16 |
| `storage.scheduler-keyspace-fairness.max-active-keyspaces` | 0 | 同上，作用于 write scheduler |
| cloud_worker `coprocessor-fairness.max-active-keyspaces` | 0 | 与 read pool 共用 `FairnessConfig`，自动获得 |

- 下限 2 保证 S ≥ 1；上限 256 让 pop 最多扫描 384 个 group，避免配置过大又回到 O(G) 的问题。
- 仅启动时生效：K 决定 S，在线修改 S 会改变长尾的 lane 映射，没有必要支持。

以下作为常量，不开放配置：tick = 1s、Q = 1ms、替换阈值 θ/2、`total_eff` 下限 1s。
bench 证明有必要时再开放。

read pool 的全局 CPU gate 及其配置不变。

## 6. 可观测性

- `tikv_yatp_pool_fair_queue_active_keyspace_count{name}`：当前成员数。因为没有主动降级，
  运行一段时间后通常接近 K，它表示“曾经重负载且未被替换”，不表示“当前重负载”。
- `tikv_yatp_pool_fair_queue_keyspace_promotions_total{name}`、`…_replacements_total{name}`
- `tikv_yatp_pool_fair_queue_lane_task_migrations_total{name}`：懒迁移的任务数。
- 晋升和替换打 info 日志，内容包括 keyspace、占比，以及被替换者及其占比，频率受 tick 限制。
- 已有的 `fair_queue_group_count` 继续保留，用来验证 G ≤ K + S。

## 7. 复杂度对比

| | 现状 fair queue | active-set（K = 16，S = 8） |
|---|---|---|
| group 数 G | 最近约 120–180s 内有流量的 keyspace 数 | ≤ 24（外加少量刚被替换的残留） |
| `pop` | O(G) | O(24) |
| registry write lock | 每个新 keyspace 一次 | 晋升时（tick 中），以及空闲成员 group 被回收后重建时，很少发生 |
| per-keyspace metrics 序列 | 约 99 × 活跃 keyspace 数（每个 pool） | 约 99 × 17 |
| 每个 tail keyspace 的常驻状态 | group、inner queue、metrics handle | 无 |

## 8. 风险与边界情况

- **新的重负载 keyspace 在晋升前**：它只能消耗所在 lane 的那一份，其它 7 个 lane 不受影响。
  同一 lane 的约 1/8 长尾会排在它的任务后面，持续 1–2 个 tick；晋升后剩余积压由懒迁移移走。
  如果需要更快隔离，可以把 tick 缩短到 500ms。
- **多个 keyspace 同时很忙（极少见）**：
  - 超过约 K/2 个 active 同时忙、且长尾饱和时，lane 份额可能低于 θ，新的重负载
    keyspace 可能晋升不了。它自己能拿到的份额与一个独立 group 相当，吃亏的是同 lane 的约 1/8 长尾。
  - 超过 16 个同时满足晋升条件时，多出的留在 lane 中，与同 lane 的长尾共享一份。
  - 16 个 active 都忙时，长尾整体仍保底 33%。
- **lane 内部无公平**：同一 lane 内的长尾 keyspace 按 inner queue 顺序执行。
  略低于 θ 的中等负载 keyspace 会和同 lane 的小租户竞争；按构造它的占比 < 6.25%，影响有限。
- **懒迁移上限**：每次 pop 最多迁移 32 个，超过时直接执行当前任务，该任务借用一次 lane
  的优先级。积压会在随后的若干次 pop 中迁完。
- **keyspace 0**（scheduler 内部回调默认使用）：与普通 keyspace 一样参与分类，不特殊对待。
- **空闲节点**：`total_eff` 有 1s 下限，避免在分母很小时把轻负载 keyspace 误判为重负载。
- **阈值附近抖动**：没有主动降级，抖动只可能来自满员时的替换。被替换者占比 < θ/2，
  要涨回 θ 才能再次晋升，2 倍间隔足以防止反复替换。
- **陈旧成员**：变轻的 active keyspace 一直占着名额和一组 metrics 序列，直到被替换。
  名额上限是 K，代价有界。
- **抽样误差**：蓄水池保留的 1024 条记录覆盖整个窗口，并按保留概率还原用量；
  阈值附近的判定仍会有随机误差，K 越大时越明显。记录权重不同时，不能只按命中条数估计 CPU 占比。
  并发乱序写入同一原子槽位时旧记录可能覆盖新记录，因此不保证严格均匀采样。
  上游仍把每个 quantum 归给跨过边界的 poll，因此固定交错顺序造成的归因偏差仍然存在。
- **write scheduler 的 FIFO 例外**：见 4.6，需在文档中注明。

## 9. 实施计划

改动集中在 `tikv_util`，另加三处配置接线：

1. `FairnessRecorder::record_usage`（默认空实现）；`KeyspaceFairnessRecorder::observe_poll` 调用它。
2. `FairRegistry` / `MultiGroupFairQueue`：新增“确保 group 存在，并把 VT 抬到至少
   `max_vt`”的接口。
3. 新增 `yatp_pool/active_keyspace.rs`：`KeyspaceGroupKey` 和 `ActiveKeyspaceClassifier`
   （快照、lane、抽样和 tick）。
4. `KeyspaceMetrics` 的 key 从 `u32` 改为 `KeyspaceMetricsKey`：
   - 改动 `get_keyspace_metrics`、创建和注销 label 的闭包，以及 slot 选择；
   - 调用方包括 `yatp_pool/metrics.rs`、`task_metrics.rs`、`read_pool.rs`、`sched_pool.rs`、
     `benches/yatp_fair_pool`、`tools/yatp-sim` 以及相关测试，非 fair 路径一律传 `Keyspace(ks)`。
5. `YatpKeyspaceFairQueue`：
   - 改用 `KeyspaceGroupKey`；
   - push 时路由，`KeyspaceFairTaskCell` 记录所在 group；
   - pop 时懒迁移；
   - 实现带路由的 recorder wrapper；
   - maintenance 中执行 tick；
   - 新增 `metrics_for_keyspace(ks)`。
6. 三处 `max-active-keyspaces` 配置与校验；read_pool 和 sched_pool 在 fair 模式下改用
   `metrics_for_keyspace`；active-set 模式下 `UNIFIED_READ_POOL_REJECT_TASKS` 不带 keyspace label。
7. 更新 `MAINTAINER_GUIDE.md` 第 8.2 节，以及 `scheduler-keyspace-fairness.md`
   （FIFO 例外、group 数上界）。

## 10. 验证方案

- **单元测试**（`tikv_util`，mock 时间）：
  - 晋升、满员替换（含 θ/2 条件不满足时不替换）；
  - 晋升后新 group 的 VT 不低于 `max_vt`，来源 lane 的 VT 回到下界；
  - 懒迁移：lane 中已晋升 keyspace 的积压被移入其 group，同 lane 其它 keyspace 的任务
    顺序不变，单次 pop 的迁移数不超过上限；
  - 并发 push/pop 与晋升、替换、懒迁移交错时不丢任务、`len` 正确
    （参照 `fairness.rs` 现有的并发测试）；
  - `max-active-keyspaces = 0` 时行为与现状一致；
  - 配置校验：0 和 [2, 256] 通过，1 和超过 256 被拒绝；S 按 K/2 推出。
- **Bench**（`benches/yatp_fair_pool`）：
  - 新增按 keyspace 数（10 / 1K / 100K / 1M）和偏斜分布（1–2 个重负载加大量长尾）的场景；
  - 现状 fair 与 active-set 成对运行；
  - 对比 pop 耗时、slice QPS、G，以及长尾与重负载各自的调度等待。
- **yatp-sim**：
  - 1 个重负载 + 100K 轻负载；
  - 2 个重负载 + 100K 轻负载；
  - 新重负载 keyspace 突发并大量积压（测晋升延迟、懒迁移，以及同 lane 长尾的延迟）；
  - 阈值附近抖动；
  - 长尾饱和时出现新的重负载（验证 S = 8 下仍能晋升）；
  - 20 个重负载 + 100K 轻负载（超出 K 的极端情况，验证长尾保底）。
  每个场景都要有一个除此之外完全相同的对照组。
- **集成测试**（`tests/cloud_engine`）：大量 keyspace 读，断言 G ≤ K + S，且重负载被隔离。

### 10.1 read pool CPU 负载验证

`src/read_pool/keyspace_fairness_load_tests.rs` 用真实的 unified read pool 模拟 CPU 负载，
默认 ignore，手动运行：

```text
cargo test -p tikv --lib read_pool::keyspace_fairness_load_tests -- --ignored --nocapture
```

场景：4 个 worker；一个重负载 keyspace 用 64 个闭环客户端持续提交 2ms CPU 的任务，
把 worker 占满；轻负载 keyspace 以每秒 1000 个、每个 100µs CPU 的速率轮流提交任务。
测量前每个轻负载 keyspace 都先发过一次请求。测试断言：

- active-set 在 10K、100K keyspace 下的效率不低于少量 keyspace 时（任一种公平模式）的 90%，
  轻负载 p99 不超过其 2 倍加 2ms；
- group 数 ≤ K + K/2，重负载 keyspace 已晋升；
- 轻负载 p99 至少比不开公平调度低 3 倍，重负载吞吐不低于不开公平调度时的 80%。

一次本地运行的结果（debug 构建，8 核 macOS）：

| 场景 | keyspace 数 | group 数 | 效率 | 重负载任务/s | 轻负载 p50 | 轻负载 p99 |
|---|---|---|---|---|---|---|
| 不开公平调度 | 16 | - | 0.991 | 1933 | 32.01ms | 63.09ms |
| 每 keyspace 一个 group | 16 | 17 | 0.984 | 1917 | 850µs | 1.45ms |
| 每 keyspace 一个 group | 10K | 10001 | 0.575 | 1100 | 792µs | 2.17ms |
| active set | 16 | 9 | 0.984 | 1918 | 864µs | 1.43ms |
| active set | 10K | 9 | 0.981 | 1912 | 854µs | 1.91ms |
| active set | 100K | 9 | 0.980 | 1910 | 849µs | 1.84ms |

每 keyspace 一个 group 时，10K keyspace 让 pop 扫描 1 万个 group，吞吐下降约 42%；
active set 在 100K keyspace 下与 16 个 keyspace 时基本一致。p999 只有约 4 个样本，
受机器噪声影响较大（各公平模式下在 2–11ms 之间波动），没有作为断言条件。
