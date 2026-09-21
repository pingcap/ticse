# CSE WatchGCStates 适配方案

状态：CSE 实现、目标测试与代码审查已完成；性能收益需通过后续测量验证，Starter 生产配置尚未启用。启动配置默认关闭、由 Starter 部署显式开启，修改后重启生效；保留三级兼容与重连逐条恢复，首版不处理 GC 管理模式变更。PD 生命周期事件补齐和动态新建普通 unified keyspace 的及时发现均记为明确 TODO，本次不实施，也不作为本次适配的前置依赖；其他上游变更仍须逐项确认。

## 目标

减少 Starter 海量 keyspace 场景下反复获取、解析和替换全量 GC 状态的成本。正常稳定连接期间，网络传输和缓存写入应与实际状态变化量相关；首次连接和断线恢复仍需加载全量。当前协议不能减少每个订阅者保存全量 keyspace 状态所需的内存，也不能保证所有 keyspace 高频更新时仍有巨大流量收益。

## 已核实的事实

调研基准为 2026-09-16 的 [PD PR #11264](https://github.com/tikv/pd/pull/11264)，当时状态为 OPEN，head 为 `c6168a08ef661dec5e009fef24d5db8badf07782`；本地对应工作树为 `/home/zwx/dev/tikv/pd/.wt/wfxr/watch-gc-states`。

- 改造前，CSE 的 `rfstore::PdRunner` 周期调用 `GetAllKeyspacesGCStates`，将整个 `ClusterGcStates` 交给 kvengine；默认更新周期为 60 秒。开关关闭时保留该路径。参见 [PD worker](../../components/rfstore/src/store/worker/pd.rs) 与 [缓存读写](../../components/kvengine/src/compaction.rs)。
- 改造前，kvengine 使用 `RollingRetriever<Arc<ClusterGcStates>>` 保存全量状态。GC 决策读取 `gc_safe_point` 和 `is_keyspace_level_gc`，未使用解析得到的 txn safe point 或 barrier 列表。
- 缺失普通 keyspace 时返回零；unified GC 需要结合 null scope 解析。default keyspace 可以独立管理 GC，与 null scope 不同：Watch 中缺失 default 时也必须返回零；完整 GetAll Snapshot 保留 default 缺失时回退 null 的既有行为。已知 default 的独立或 unified 状态仍按其自身标记解析。
- Watch 请求只有 header 和 `skip_loading_initial`，没有过滤条件或恢复游标。响应包含有序的 upsert/removed，没有 revision、初始加载完成标记或应用层心跳。首次连接与重连都应设置 `skip_loading_initial=false`。参见 [协议](https://github.com/pingcap/kvproto/blob/65b4e27a438d/proto/pdpb.proto)。
- PD 初始扫描并非全局原子快照，可与实时变化交错；服务端保证单个 keyspace 不出现较新状态之后又发送较旧状态的情况。不能把第一条响应、空响应或短暂无消息视为初始加载结束。
- Watch 刻意省略 barriers。客户端消费 PD 已计算的 effective safe points，不应自行根据 barrier TTL 推算 GC 边界；Watch 的空 barrier 列表也不能用于证明没有 barrier。
- 当前 PR 的 live publish 只接入实际变化的 txn/gc safe point；keyspace 创建、禁用、删除和 GC 管理模式变化的发布仍是 TODO。协议支持 removed，不等于服务端已经完整实现该事件来源。
- PD 切主会断开 stream；慢消费者队列满也会断开 stream。两者都需要重新连接并重新加载，不能按“不支持 API”降级。

## 建议实现

```mermaid
flowchart LR
    PD[PD leader WatchGCStates] --> Client[pd_client 建流与响应校验]
    Client --> Sync[rfstore 单个 GC 状态同步任务]
    Sync --> Cache[kvengine 共享增量缓存]
    Cache --> GC[现有 get_gc_safe_point 调用者]
    Sync --> Metrics[订阅健康与受限 keyspace 指标]
```

每个 rfstore Store 保持一个受生命周期管理的同步任务；每个 keyspace、region 或 compaction 均不单独订阅。`pd_client` 负责 RPC、header/error 校验和 leader 连接能力；rfstore 负责重连、兼容模式、取消以及唯一状态写入者；kvengine 提供小批量更新和有效 safe point 查询。

### 缓存与更新成本

增加明确的批量增量更新入口，按 response 中的顺序处理 upsert 和 removed。upsert 替换该 scope 的状态；removed 撤销该 scope，随后按既有缺失规则读取。不得把删除解释为 safe point 无穷大，也不能简单对所有新旧状态取 `max` 来替代模式变化和删除语义。

建议将当前整张不可变 HashMap 发布方式改为共享缓存上的短时读写锁，避免每批增量复制全量状态。批量更新只修改涉及的条目，禁止持锁做网络请求、await、日志格式化或全量指标遍历；查询在同一个读锁内读取 keyspace 和 null scope。现有 GC 决策集中在 compaction/后台调度，先使用这一简单实现并验证锁竞争，不在首版预先引入分片锁或持久化 map。

缓存仅提供三个必要操作：原有 `get_gc_safe_point` 查询、为 GetAll 路径提供的全量替换，以及当前 generation 的批量增量应用。缓存以内部 `Snapshot`、`Watch`、`Legacy` 来源记录当前已发布视图的读取规则，不跟随 rfstore 正在尝试的 API 改变。成功全量发布在同一锁内选择 Snapshot 并交换 map；接纳 Watch 首响应时，在校验 generation 后同一锁内清空旧 map、选择 Watch 并应用第一个有界 chunk，后续批次保持 Watch。旧 map 在锁外释放。仅预留或推进 generation 不改变旧视图及其读取规则；过期响应的数据和来源变更一起拒绝。轮询专用的旧全量更新入口保留显式 Legacy 选择，直到原有 selector 关闭它。

现有全量路径里的 unified-GC warning 扫描、debug 日志构造和指标扫描都不能在每次增量时原样执行。warning 与日志只处理变化条目；safe point 指标按本地可报告 keyspace 集合进行查询，并保留存储大小阈值及旧标签清理规则。流接收循环不执行慢 I/O，也不引入无界事件队列。

### 重连与代际隔离

建议以单个同步任务串行消费当前 stream，并给每次订阅分配本地 generation。切换 stream 或数据源后，旧任务、旧响应和在途全量请求不得再修改当前视图。此 generation 仅是 CSE 的隔离机制，不是 PD 的 revision 或恢复游标。

已确认在接纳新一代订阅首响应时安装空缓存，逐条应用 initial/live 状态；Watch 中普通未知 keyspace 和未知 default 都返回零，代价是恢复期间相关 keyspace 暂停推进 GC。该规则适用于整个订阅生命周期，包括 removed(default) 之后；不能从首响应、空响应或静默推断初始加载完成。default 的 unified 标记到达后才可解析到 null，独立标记则使用自己的 safe point。已知状态在 null 缺失时的既有行为不变。这样不需要假设存在 initial-end，也不会永久保留重连前已失效的 scope。旧缓存的释放应在锁外进行，避免大规模析构阻塞读者。决策理由见 [ADR](../../docs/adr/0001-gc-watch-recovery.md)。

建议在断线退避期间保留最近已接收状态；在下一次收到有效响应、接纳新一代订阅时，原子地使旧缓存失效并应用第一批状态，其余条目逐条恢复。这与首版 scope/mode 不变、safe point 单调推进的前提一致，不需要保留旧视图等待不存在的 initial-end。旧订阅终止后不再允许任何迟到响应写缓存。

EOF、leader 变化、Unavailable 和慢消费者 ResourceExhausted 触发带抖动的退避重连，并刷新 leader。流没有消息可能只是没有状态变化；不得按消息静默时间周期性重连。流不得沿用短时 unary RPC 的整体超时。退出时取消订阅与退避等待。

### 已确认的兼容边界

已确认增加启动配置 `raftstore.enable-watch-gc-states`，默认 `false`，仅由 Starter 部署配置显式设为 `true`，修改后重启 CSE 生效。CSE 根据配置决定是否尝试 Watch，不在运行时自行推断 Starter/Premium 部署类型；其他部署保持默认关闭。

Starter 配置示例：

```toml
[raftstore]
enable-watch-gc-states = true
```

| 开关 | 同步路径 | 能力重探测 |
| --- | --- | --- |
| `false`（默认） | 保持 GetAll → Legacy | 沿用 GetAll 的重探测，不发起 Watch 探测或后台订阅 |
| `true`（Starter 显式开启） | Watch → GetAll → Legacy | Watch 不支持时低频重试 Watch；GetAll 也不支持时沿用 legacy 兼容策略 |

开关启用时保留三级能力路径以支持滚动升级和回滚。Watch 不支持时只退到 GetAll，只有 GetAll 也不支持时才进入现有 legacy 路径。建议使用显式数据源模式；不能复用目前的 `fallback_to_legacy_gc_api` 布尔值来表示 Watch 不支持。

`PdRunner` 已接收 rfstore 配置，可直接读取新开关；旧 `[gc]` 配置在 NextGen 中已标记弃用，不扩展该入口。新字段使用现有 `#[online_config(skip)]` 机制，在线修改请求应明确返回不可修改，不出现配置视图已更新但后台任务未切换的情况。回退部署时将 Starter 配置改为 `false` 并滚动重启。

只有明确的 API 不支持错误允许能力降级；传输错误、限流或切主不触发降级。保留低频能力重探测，避免永久停留在旧路径。stream 句柄创建成功不代表远端已经支持 API，错误可能在首次接收时出现；从兼容路径升级时，应收到并校验有效响应后再切换缓存来源。切换期间保持单一有效写入来源，并处理 legacy 后台任务与引擎读取路径的生命周期关系。

若保留 GetAll 降级路径，可在对应 kvproto 支持时设置排除 keyspace/global barriers 的请求字段，避免传输 CSE 当前不使用的数据。正常 Watch 状态不应继续每分钟调用 GetAll。

### 兼容状态转换

| 当前路径与事件 | 行为 |
| --- | --- |
| 开关关闭 | 完全沿用 GetAll/Legacy 的选择，不创建 Watch 任务或探测请求 |
| 开关开启、首次启动 | 发起带 initial loading 的 Watch；在获取状态前按空缓存的既有语义读取 |
| Watch 返回明确的 UNIMPLEMENTED/能力不兼容 | 进入 GetAll；只有 GetAll 也不支持才进入 Legacy |
| Watch EOF、切主或暂时失败 | 结束当前订阅，带抖动退避并刷新 leader 后重连；不切入 GetAll，也不跳过 initial loading |
| GetAll 或 Legacy 下到达能力重探测时机 | 保持当前有效来源，执行不写缓存的 Watch 探测；收到有效响应后再接纳新 generation，隔离旧来源的在途响应 |
| GetAll 暂时失败 | 保持最近状态并按原有周期重试；不因为传输错误进入 Legacy |
| Store shutdown | 取消活动 Watch、首响应等待和退避计时，阻止退出后的缓存写入 |

建议沿用现有 600 秒兼容重探测量级，为 Watch 探测加入抖动，避免多个 Store 同步建流和全量重载。探测期间不阻塞现有来源的周期更新；首响应等待必须可取消并受探测等待时限控制，但不能把这一时限设置为整个长期 stream 的 RPC deadline。能力重探测只决定是否切换来源，不产生可与当前来源混写的增量。

Legacy 继续使用既有缓存与查询规则，保持现有 `enable_safe_point_v2` 兼容含义；新的 Watch 开关不替代它。若既有 legacy watcher 保留到进程退出，其独立缓存更新不得越过当前来源选择影响已接纳的 Watch 缓存。首版无需借此重构其他 legacy 行为。

## 首版范围与正确性边界

首版按每个 keyspace 的 GC 管理模式保持不变设计，不处理运行期间 keyspace-level 与 unified 之间的切换。沿用现有 Watch 协议，正常 Watch 期间停止周期性 GetAll；本次不补齐 PD 生命周期发布，不引入额外 metadata watch 或定期全量重建来补偿该缺口。CSE 仍按现有协议正确消费收到的 upsert/removed，不能把“当前 PD 尚未发布 removed”实现为忽略该事件。

**数据安全结论是有条件的：**同一 GC scope 的 safe point 按 PD 正常 API 单调推进时，缓存中的旧值不大于当前已授权的回收边界，未知值零则更保守，因此漏掉生命周期通知本身不会使该 scope 越过已授权边界回收。这不代表客户端视图完整，也不代表与原轮询行为完全等价。该论证不覆盖 scope/mode 改变、外部重置 GC 状态，或另有旧时间戳数据恢复约定的场景；不能用“没有正确性问题”一概描述。

| 未处理场景 | 首版行为 | 正确性与运行影响 |
| --- | --- | --- |
| 新建 keyspace-level keyspace | 未知时返回零；第一次实际 txn/gc safe point 推进时收到完整状态 | 保守延后 GC；若 safe point 从未推进，没有事件并不造成越界回收 |
| 初始加载后新建普通 unified-GC keyspace | 没有自身 upsert；null scope 更新不会补发该 keyspace 的 unified 标记，因此按零读取，直到重连初始加载 | 不会多删数据，但可能长期不 GC；已确认及时发现留作 TODO，首版不补偿此活性缺口 |
| 禁用、归档或移除已知 keyspace | 没有 removed，保留旧状态；独立 GC 仍可按旧 safe point 回收，已知 unified keyspace 仍按 null scope 边界解析 | 在 scope 与 GC 状态未重置的前提下，不越过其授权边界；但不再保留“下次成功全量查询缺项后返回零”的停 GC 行为，故不能承诺禁用即冻结物理 GC |
| 长期稳定连接中反复创建/删除 keyspace | 已收到的条目不因删除主动淘汰 | 缓存规模取决于本代曾收到状态的 keyspace 数，而非当前活跃数；会增加内存和诊断视图残留，不能承诺有限时间内清理 |
| keyspace-level 改为 unified | 可能继续使用旧的独立状态 | 明确不支持；旧 scope 与新 scope 的 safe point 无统一大小关系，既可能延后 GC，也可能超过新 scope 的边界，不提供安全保证 |

动态新建 unified keyspace 的缺口具体指该 keyspace 未被本次初始扫描覆盖，例如在扫描完成后才创建。初始扫描会为已有 unified keyspace 发送 `is_keyspace_level_gc=false` 的标记；后续 live 更新只发布实际推进的 GC scope，统一边界推进时发布的是 null scope，不会为每个 unified keyspace 补发标记。创建元数据又尚未触发生命周期 upsert，所以 CSE 虽能收到全局 safe point，却不知道这个新 keyspace 应使用它。未知普通 keyspace 不能直接回退到全局边界，否则可能将尚未发现的独立 GC keyspace 按过高边界回收。若创建恰好发生在初始扫描期间，仍可能被扫描覆盖，因此不能绝对表述为“订阅建立以后新建的都收不到状态”。

自然断线重连时会丢弃旧代缓存，重新加载当前有效状态，从而清除当时已失效的条目。但健康流可以长期不断开，因此自然重连不是有时间上限的生命周期同步机制。Watch 缺失 default 时始终保守返回零；完整 Snapshot 的 default 缺失回退 null 规则不适用于分批恢复。

PD 正常的 DISABLED → ENABLED 转换不重置 safe point；已核实的物理删除路径只删除 keyspace metadata/name mapping。上述事实支持同 scope 的单调性论证，但不能扩展成对任意外部恢复或状态重置操作的承诺。GC 管理模式变更、显式复用 keyspace ID 并重置其 GC 状态等需求，必须重新审查缓存有效性。

依据：[PD safe point 不变量及推进校验](https://github.com/tikv/pd/blob/c6168a08ef661dec5e009fef24d5db8badf07782/pkg/gc/gc_state_manager.go#L75)、[keyspace 状态转换](https://github.com/tikv/pd/blob/c6168a08ef661dec5e009fef24d5db8badf07782/pkg/keyspace/keyspace.go#L1145)、[unified 模式切换的现有测试](https://github.com/tikv/pd/blob/c6168a08ef661dec5e009fef24d5db8badf07782/pkg/gc/gc_state_manager_test.go#L2514)，以及 [CSE 缺失 scope 的解析](../../components/kvengine/src/compaction.rs)。

### TODO：PD 发布完整的 GC 状态生命周期事件（本次不处理）

- **内容：**keyspace 进入/退出有效 GC 状态集合，以及 GC 管理模式变化时，发布现有协议的 upsert/removed。
- **排序要求：**事件由当前 GC leader 管理，与 initial loading 和 safe point 推进保持单 keyspace 顺序；覆盖相关元数据写入路径，不能只在某个 HTTP handler 添加通知。
- **解决的问题：**动态发现普通 unified keyspace、清理禁用/删除条目，以及正确反映 GC 模式变化，恢复更完整的客户端视图语义。
- **本次处理：**明确延期；不修改 PD/kvproto，不增加生命周期补偿流程，不作为首版前置条件。未来实施仍需先确认具体上游改动。
- **协议影响：**该 TODO 可使用现有 upsert/removed 字段；恢复游标、订阅过滤和 initial-end 均是独立需求，不随此 TODO 自动纳入。

如后续选择 GetAll 补偿，不能把全量结果与无 revision 的 Watch 简单并行合并：较旧全量响应可能覆盖较新增量，缺失条目清理也可能误删新建 scope，必须另行设计数据源切换和排序。

### TODO：及时发现动态新建的普通 unified keyspace（本次不处理）

本次初始扫描未覆盖的新建普通 unified keyspace，可能因缺少自身状态标记一直按零 safe point 停止 GC，直到自然重连重新加载。已确认首版接受这一活性限制，不新增定期全量查询、定时强制重连或额外元数据订阅进行补偿；未知普通 keyspace 仍返回零，不推测其应使用全局边界。

这不会因缺少标记而多删数据，但可能导致历史版本持续积累，不能保证发现时间或 GC 恢复时间有上限。初始扫描已覆盖的 unified keyspace 继续按 null scope 推进；动态新建 keyspace-level keyspace 则在首次实际 safe point 推进时获得完整状态。此决定不修改 PD 的创建约束，也不把用户显式指定的 unified 模式自动改成 keyspace-level。

后续可通过上述 PD 生命周期 upsert 补齐发现能力；具体实现届时单独确认。

### 可观测性边界

建议记录当前数据源模式、活动订阅数、重连次数及原因、收到的事件数、批次应用耗时与缓存条目数，并复用受存储大小阈值约束的 safe point 指标。可记录首次收到有效状态的时间，但当前协议无法可靠报告“全量同步已完成”或精确的端到端事件滞后；最近一条消息距今的时间也不是订阅失效的证据。

## 验证计划

- 协议消费：多批 initial、initial/live 交错、同响应重复 scope、upsert/removed 顺序、缺失 scope、null/default/unified 解析。独立 default 在重连时必须呈现 10 → 0 → 10，即使首批 null 已到 100；通过真实 compaction 验证读取时间戳 50 仍能取得版本 20，并验证 default 自身 safe point 推进后正常 GC。
- 恢复与兼容：初始加载中断、EOF、切主、慢消费者、无消息的健康流、退出取消、旧 generation 响应拒绝、三级能力降级与恢复；普通错误不得触发降级。
- 配置：默认关闭时无 Watch RPC、能力探测或后台任务，保持既有 GetAll → Legacy 行为；显式开启时才尝试三级路径，覆盖旧版 PD 的降级与后续升级重探测。
- 启动配置：默认值及 TOML 解析正确，在线修改明确拒绝；重启后切换 Watch 与原轮询路径，不遗留旧进程订阅。
- 生命周期：验证收到 removed 时撤销条目、重连淘汰旧代状态；验证新建独立 GC keyspace 在首次推进前按零处理、之后接收完整状态。明确记录当前 PD 不发通知时的缓存残留及新建 unified keyspace 停 GC 限制，不把自动清理或模式切换列为首版已实现的能力。
- 性能：比较相同 keyspace 数及变化速率下 PD CPU、网络字节、CSE 分配量、缓存更新耗时、内存峰值及重连初始加载成本。验证单条增量不会引发全量 map 复制或扫描。
- 集成测试复用 `tests/cloud_engine` 的 GC 行为覆盖；需要 failpoint 的场景放入 `tests/cloud_engine_failpoints`。实现阶段运行目标测试、`make format` 和无警告的 `make clippy`。

性能验收先检查结构性要求：健康 Watch 跨越多个旧轮询周期时，GetAll 调用次数为零；单批含 K 个变化时只处理这 K 个变化，不复制或扫描全部 N 个状态；缓存查询不调用 PD。再比较不同 N、变化比例和变化速率下的 CPU、网络、分配量及 GC 推进延迟；覆盖低变化率和所有 keyspace 都推进的负载，不预先承诺固定百分比收益。首次连接/重连仍有 O(N) 扫描与传输成本，长期连接缓存占用按本代已见 keyspace 数增长。具体规模和恢复时间阈值应来自 Starter 实际负载，实施前的方案不把未经测量的数字写为达标结果。

## 实施范围

| 位置 | 拟调整内容 |
| --- | --- |
| `Cargo.toml` / `Cargo.lock` | 更新至包含现有 WatchGCStates 协议与 Rust gRPC 绑定的 kvproto revision；不扩展上游协议 |
| `components/pd_client` | 新增建流接口及响应错误分类，复用 leader 发现能力；为测试提供可控的流接口 |
| `components/rfstore` | 配置开关、单个订阅任务、三级兼容和重探测、取消与代际隔离；分离指标更新与流接收 |
| `components/txn_types` / `components/kvengine` | 流状态转换、共享缓存批量增量更新及重建，保留现有有效 safe point 查询语义 |
| `components/test_pd_client` 及现有 GC 测试 | 增加流 mock，验证配置、恢复、降级、scope 解析和实际 compaction 行为；调整可能与后台订阅竞争的直接缓存注入助手 |
| Starter 部署配置 | 显式开启开关；通用默认配置与其他部署保持关闭 |

既有 compaction 调用者继续通过 `get_gc_safe_point` 读取，无需逐个增加订阅。远程 compaction 继续使用请求携带的 safe point，不在 cloud_worker 或每个任务中另起 Watch。

## 已确认决策

1. 已确认：新版 CSE 兼容不支持 Watch 的 PD，保留 Watch → GetAll → Legacy 的能力降级。
2. 已确认：允许必要的 PD/kvproto 补齐，但须先说明必要性并由用户逐项确认；尚未授权具体的上游改造。
3. 已确认：新一代订阅从空缓存逐 keyspace 恢复，期间未知状态按零 safe point 保守延后 GC；首版不为恢复新增初始加载完成协议。
4. 已确认：PD 生命周期事件补齐只记 TODO，本次不处理，也不作为本次适配前置条件；首版按 GC 管理模式不变设计，并明确遗漏事件的安全、活性和缓存清理影响。
5. 已确认：动态新建普通 unified keyspace 的及时发现记为明确 TODO，本次不处理。初始扫描已覆盖的 unified keyspace 继续支持，新建 keyspace-level keyspace 通过首次实际推进发现；不额外限制 PD 创建接口。
6. 已确认：增加 `enable-watch-gc-states` 开关，默认关闭，仅由 Starter 部署配置显式开启；关闭时保持 GetAll → Legacy，不探测 Watch。
7. 已确认：采用启动配置 `raftstore.enable-watch-gc-states`，修改后重启生效，不实现配置驱动的在线 Watch/轮询交接。

以上范围决策、建议实现、状态转换及验证计划已整体确认。实现与验证按 [实施计划](../../docs/superpowers/plans/2026-09-16-watch-gc-states.md) 推进；Starter 生产环境的开关启用由对应部署配置负责。
