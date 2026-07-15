# TiKV 原生 WitnessStorage 方案设计

## 1. 现状

### 1.1 WitnessStorage 接口与唯一实现

`components/rfstore/src/store/witness_storage.rs` 定义了：

```rust
pub trait WitnessStorage: Send + Sync {
    fn load(&self, region_id: u64) -> Result<Option<(WitnessHardState, StorageVersion)>>;
    fn cas_save(&self, region_id: u64, state: &WitnessHardState, expected: &StorageVersion) -> Result<bool>;
    fn delete(&self, region_id: u64) -> Result<()>;
    fn runtime_handle(&self) -> Option<tokio::runtime::Handle>;
}
```

当前唯一生产实现是 `EtcdWitnessStorage`，witness 状态存储在 PD 内置 etcd，key 格式 `/cse/witness/{region_id}/state`，CAS 基于 etcd `mod_revision`。

### 1.2 配置现状

集群级配置 `[cse] witness_storage_backend = "etcd"`（`components/rfstore/src/store/config.rs:548`），硬编码 tikv.toml，非动态。

### 1.3 2F1A 声明现状

PD placement rule 中通过 `role: witness` 或 `IsWitness: true` 声明 2F1A（`pkg/schedule/placement/rule.go:43`），作为临时实现。这不是最终方案——witness 不应绑定 placement rule。

### 1.4 正常态不访问 WitnessStorage

论文和 raft-rs 代码双重确认：正常模式下（2 voter 健康）leader 从不联系 witness，`WitnessStorage` 零访问。仅当 voter 故障、需要降低 replication set（witness 纳入 quorum）时才发生通信。详见 [2f1a-extended-raft-design.md](./2f1a-extended-raft-design.md) §2.4。

## 2. 为什么要改

| 痛点 | 说明 |
|:---|:---|
| etcd 不能支撑 100 台规模 | etcd 的设计上限约 8K QPS，在 100 台 CSE 规模下 witness 操作会成为瓶颈 |
| S3 不被团队接受 | 延迟高，CAS 语义复杂（条件 PUT），不适合高频协调场景 |
| 没有其他选项 | DynamoDB 绑定 AWS，不符合多云需求 |
| 配置不可动态 | `witness_storage_backend` 写死 tikv.toml，集群不一致，无法灰度切换 |
| 2F1A 声明混在 placement rule | witness 是 keyspace 自身的属性，不应放在"副本放哪"的规则中 |

## 3. 关键设计决策

### 3.1 Backend 选型 vs Keyspace 2F1A 声明正交

| 层次 | 配置内容 | 生命周期 | 存储位置 |
|:---|:---|:---|:---|
| **集群级** | 用什么 backend（etcd / tikv） | 集群生命周期，可动态变更 | PD 持久化 |
| **Backend 参数** | backend 所需参数（如 witness keyspace pool） | 跟 backend 共存亡 | PD 持久化 |
| **Keyspace 级** | 是否 2F1A（replica_strategy） | 每个 keyspace 独立 | keyspace metadata |

**不写入 tikv.toml 的原因**：
- 先有集群才有 witness keyspace，才能拿到 keyspace id → 写在本地是 chicken-egg
- 本地配置集群不一致，切换 backend 需要滚动重启所有节点

### 3.2 WitnessStorage 是全局单例，不按 keyspace 拆分

同一个集群内，所有 2F1A keyspace 共用同一个 `WitnessStorage` 实例（etcd 或 TiKV）。Backend 是集群的"基础设施选型"，不是 keyspace 的选择。

### 3.3 Per-keyspace Witness Keyspace 映射，终生不变

每个 2F1A keyspace 创建时，从 `tikv_witness_pool` 中选择一个 witness keyspace 绑定，**写入 keyspace metadata，永不修改**。witness 状态不跨 keyspace 搬迁——因为搬迁需要 drain 旧 witness keyspace 的数据，而 witness 状态没有"拷贝"语义（存储的是 `(term, vote, subterm, last_log_index, last_log_term)`，不同时刻不同值，不能简单搬过去）。

### 3.4 使用 TransactionClient 悲观事务实现 CAS

当前 CSE 内 `raw_compare_and_swap` 未实现 gRPC handler（`components/cloud_server/src/service/kv.rs` 中为 `fail_unimplemented!`），而事务操作（`kv_pessimistic_lock` / `kv_get` / `kv_commit` 等）已完整实现。因此选择 `tikv_client::TransactionClient` 的悲观事务来模拟 CAS：

```
begin_pessimistic() → lock_keys(key) → get(key)
  → 版本不匹配 → 释放悲观锁 → return false
  → 版本匹配 → put(key, new_val) → commit → return true
```

> **⚠️ 悲观锁释放的关键约束**：版本不匹配分支必须显式释放 `lock_keys` 取得的悲观锁。
> tikv-client 的 `commit()` 在事务无 mutation（只有 `lock_keys`、没有 `put`/`delete`）时**不会**下发任何请求，锁不会释放；`rollback()` 同理（它从 mutation 列表推导要回滚的 key，空列表则什么都不做）。
> 因此不匹配路径**不能**简单地 `commit()` 或 `rollback()`，而必须对被锁的 key 发起 pessimistic_rollback（例如先 `put(key, current_value)` 使 commit 走完整 2PC，或调用 `pessimistic_lock_rollback`）。
> 否则锁会持续到 TTL 过期（默认 3s，上限 20s），阻塞该 witness key 上的后续选举 CAS。

相比 raw KV CAS 的优势：
- 零 TiKV 改造——事务路径已工作，`tikv_client::TransactionClient` 在 CSE 内多处使用
- 版本号完全自定义——不再依赖 etcd `mod_revision`，在 value 内嵌 `u64` 版本计数器
- 错误处理丰富——tikv-client 内置 region routing、retry、conflict 处理

相比 etcd CAS 的代价：
- **延迟更高**：一次 CAS 至少 4–5 次 RTT（取 TSO + pessimistic_lock + get + commit 的 primary/secondary），且每次都打 PD TSO。etcd 原子 txn 是单次往返。好在这是降级路径（仅 voter 故障时触发），非热路径；但在 AZ 故障恢复、大量 region 同时降级时需注意 TSO 与 witness keyspace 的突发压力。
- **有副作用**：etcd CAS 失败即返回、无残留；事务 CAS 失败路径如不正确释放锁会有 TTL 残留（见上方约束）。

`StorageVersion` 不再直接是 value bytes，而是编码为 value 末尾的 8 字节小端 `u64` 版本号。**version 0 是哨兵值**，唯一含义是"key 不存在"（首次写入的 `expected` 也为 0，匹配 storage 中的 not-found）。version 一旦递增到 ≥1 不会倒退；`delete` 后 key 消失，下次 `load` 重新从 0 起步，语义等价于"新一轮选举周期"。

### 3.5 Pool-based 分配，避免集中式映射表

不维护 `{2F1A_keyspace_id → witness_keyspace_id}` 大映射表。而是每个 keyspace 自己的 metadata 中记录 `witness_keyspace_id`，创建时选定。唯一全局配置是 witness keyspace 列表（`tikv_witness_pool`）。

## 4. 怎么做

### 4.1 配置架构

#### 4.1.1 集群级配置（PD 持久化）

PD 新增配置项（通过 `pd-ctl config set` 操作）：

```json
{
  "witness_storage_backend": "tikv",

  "tikv_witness_pool": [42, 55, 67]
}
```

- `witness_storage_backend`：`"etcd"`（默认）或 `"tikv"`
- `tikv_witness_pool`：可用的 witness keyspace id 列表，只追加不移除

CSE 启动时从 PD 拉取此配置，初始化对应的 `WitnessStorage` 实现。

#### 4.1.2 Keyspace 级配置（Keyspace metadata）

`keyspacepb.KeyspaceMeta` 扩展字段（proto 层面或 Config map 中约定 key）：

```json
{
  "id": 1001,
  "name": "tenant-alpha",
  "config": {
    "replica_strategy": "2f1a",
    "witness_keyspace_id": "42"
  }
}
```

- `replica_strategy`：`"3f"`（默认）或 `"2f1a"`
- `witness_keyspace_id`：创建 2F1A keyspace 时自动填充，**终身不变**

#### 4.1.3 配置生命周期

```
Step 0: 集群启动，无 2F1A 支持
  └── witness_storage_backend = "etcd" (默认) 或 未配置

Step 1: 创建 witness keyspace（运维操作）
  └── pd-ctl keyspace create "tikv-witness-0"
      → 返回 id=42

Step 2: 配置 backend（运维操作，一次）
  └── pd-ctl config set witness-storage-backend tikv
  └── pd-ctl config set tikv-witness-pool '["42"]'

Step 3: CSE 从 PD 拉取配置 → 初始化 TiKvWitnessStorage

Step 4: 创建 2F1A keyspace
  └── pd-ctl keyspace create "tenant-alpha"
        --config replica_strategy=2f1a
      PD 自动从 pool 选取 witness_keyspace_id，永久绑定

Step 5: 扩容 witness keyspace
  └── pd-ctl keyspace create "tikv-witness-1"  → id=55
  └── pd-ctl config set tikv-witness-pool '["42", "55"]'
      → 新创建的 2F1A keyspace 会在 pool 中 hash 选取
      → 已存在的 keyspace 绑定不动
```

### 4.2 TiKvWitnessStorage 实现

#### 4.2.1 结构体定义

```rust
/// TiKV TransactionClient backed witness storage.
///
/// Witness state for each region is stored in a dedicated witness keyspace
/// (3-replica). Logical key format:
///
///   /w/{hash_prefix}/{region_id}
///
/// where hash_prefix = format!("{:04x}", region_id % POOL_HASH_MODULUS),
/// distributing CAS load across multiple regions within the witness keyspace.
///
/// 注意：TiKvWitnessStorage 使用 `ApiV2NoPrefix` 模式的 TransactionClient，
/// client 本身不绑定 keyspace——keyspace 路由完全靠 key 的物理前缀。
/// 因此 witness_key 必须在逻辑 key 前面拼上目标 witness keyspace 的
/// API V2 prefix（`ApiV2::get_txn_keyspace_prefix(witness_ks_id)`），
/// 这样 PD 才能把请求路由到正确的 keyspace range。
/// 因为所有 client 都是同一个 pass-through client，**只需一个** TransactionClient，
/// 不必按 witness keyspace 各建一个。
pub struct TiKvWitnessStorage {
    /// Single pass-through client (ApiV2NoPrefix). Keyspace routing is via
    /// key prefix, not via separate clients.
    client: tikv_client::TransactionClient,
    /// PD endpoints (reused from TiKV's own PD connection).
    pd_endpoints: Vec<String>,
    /// Tokio runtime that drives the client and serves block_on calls.
    /// IMPORTANT: the client must be created *on this runtime* (see §4.2.3),
    /// because tikv-client spawns background tasks (region cache refresh,
    /// connection mgmt) bound to the runtime that created it.
    rt: tokio::runtime::Runtime,
    /// Concurrency limiter (semaphore), mirroring EtcdWitnessStorage, to
    /// provide back-pressure during AZ-failure bursts when many regions
    /// degrade simultaneously and all issue CAS.
    concurrency_limiter: Arc<tokio::sync::Semaphore>,
}
```

#### 4.2.2 关键方法

Value 编码：`[protobuf(WitnessHardState)..N bytes][version: 8 bytes LE]`。

```rust
impl WitnessStorage for TiKvWitnessStorage {
    fn load(&self, witness_keyspace_id: u32, region_id: u64)
        -> Result<Option<(WitnessHardState, StorageVersion)>>
    {
        // 纯读路径：用 snapshot 读取即可，不需要悲观锁。
        // （原设计的 begin_pessimistic + txn.get + snapshot.get 多余且有 bug。）
        let key = self.witness_key(witness_keyspace_id, region_id);
        let _permit = self.acquire_permit()?;
        let snapshot = self.rt.block_on(async {
            let ts = self.client.current_timestamp().await?;
            Ok::<_, Error>(self.client.snapshot(ts, TransactionOptions::new_pessimistic()))
        })?;
        let val = self.rt.block_on(snapshot.get(key))?;
        match val {
            Some(bytes) => {
                let (hs, version) = decode_value(&bytes)?;
                Ok(Some((hs, StorageVersion(version.to_le_bytes().to_vec()))))
            }
            None => Ok(None),
        }
    }

    fn cas_save(
        &self, witness_keyspace_id: u32, region_id: u64,
        state: &WitnessHardState, expected: &StorageVersion,
    ) -> Result<bool>
    {
        let key = self.witness_key(witness_keyspace_id, region_id);
        let _permit = self.acquire_permit()?;
        let mut txn = self.rt.block_on(self.client.begin_pessimistic())?;
        self.rt.block_on(txn.lock_keys(vec![key.clone()]))?;
        let val = self.rt.block_on(txn.get(key.clone()))?;

        let current_ver = match &val {
            Some(bytes) => decode_value(bytes)?.1,
            None => 0,  // key not found
        };

        if current_ver != expected_ver {
            // 版本不匹配：必须显式释放悲观锁，不能简单 commit()
            // （commit() 在无 mutation 时不下发请求，锁不会释放，见 §3.4 约束）。
            // 用 put(key, current_value) 写回原值使 commit 走完整 2PC 释放锁；
            // 或调用 pessimistic_lock_rollback 显式回滚。
            self.release_lock(&mut txn, &val)?;
            return Ok(false);
        }

        let new_val = encode_value(state, expected_ver + 1);
        self.rt.block_on(txn.put(key, new_val))?;
        self.rt.block_on(txn.commit())?;
        Ok(true)
    }

        fn delete(&self, witness_keyspace_id: u32, region_id: u64) -> Result<()> {
        let key = self.witness_key(witness_keyspace_id, region_id);
        let _permit = self.acquire_permit()?;
        let mut txn = self.rt.block_on(self.client.begin_pessimistic())?;
        self.rt.block_on(txn.delete(key))?;
        self.rt.block_on(txn.commit())?;
        Ok(())
    }
}
```

#### 4.2.3 初始化

```rust
impl TiKvWitnessStorage {
        /// Creates the TiKvWitnessStorage from PD-persisted config.
    ///
    /// Called once at rfstore initialization.
    pub fn from_pd_config(
        pd_endpoints: &[String],
    ) -> Result<Self> {
        // 关键顺序：先建 runtime，再在 runtime 上创建 client。
        // tikv-client 创建时会 spawn 后台任务（region cache 刷新、连接管理），
        // 这些任务绑定在驱动创建的 runtime 上。若先创建 client 再 new runtime，
        // 或在临时 runtime 上创建 client，runtime 销毁后后台任务全部死亡。
        // 参见 EtcdWitnessStorage::create_etcd_witness_storage 的正确写法。
        let rt = tokio::runtime::Runtime::new()?;
        let client = rt.block_on(
            tikv_client::TransactionClient::new_with_config_api_v2_no_prefix(
                pd_endpoints.to_vec(),
                Config::default(),
            )
        )?;

        Ok(Self {
            client,
            pd_endpoints: pd_endpoints.to_vec(),
            rt,
            concurrency_limiter: Arc::new(tokio::sync::Semaphore::new(WITNESS_TIKV_MAX_CONCURRENCY)),
        })
    }
}
```

> **注意 `from_pd_config` 必须是同步函数（非 `async fn`）。** 如果它是 `async fn`，调用方 `from_pd_config(...).block_on()` 需要自己的 runtime，client 会在那个临时 runtime 上创建，与本设计的 `self.rt` 不是同一个，后台任务错位。

#### 4.2.4 Key 格式

```rust
// Hash prefix within witness keyspace to spread across regions.
// POOL_HASH_MODULUS = 1024 (configurable, pre-split witness keyspace into ~1K regions).
fn witness_key(&self, witness_keyspace_id: u32, region_id: u64) -> Key {
    let hash_prefix = format!("{:04x}", region_id % POOL_HASH_MODULUS);
    let logical_key = format!("/w/{}/{}", hash_prefix, region_id);

    // ★ 关键：拼上 witness keyspace 的 API V2 prefix（4 字节：TXN_KEY_PREFIX + ks_id_be3）
    //   否则 key 不属于任何 keyspace range，PD 无法路由。
    //   ApiV2NoPrefix 模式下 client 不做 prefix 编码，必须由调用方手动拼。
    //   witness_keyspace_id 由 PD 在 region heartbeat 中下发（见 §4.4.3），调用方直接传入。
    let prefix = ApiV2::get_txn_keyspace_prefix(witness_keyspace_id);
    Key::from([prefix, logical_key.into_bytes()].concat())
}
```

### 4.3 PD 侧改动

#### 4.3.1 新增配置 API

```
pd-ctl config set witness-storage-backend tikv
pd-ctl config set tikv-witness-pool '[42, 55]'
pd-ctl config show witness-storage-backend
```

配置持久化在 PD etcd 中，通过现有的 schedule config 或新增配置分组。

#### 4.3.2 Keyspace 创建逻辑

创建 2F1A keyspace 时，PD 自动分配 `witness_keyspace_id`：

```go
// pkg/keyspace/keyspace.go
func (manager *Manager) CreateKeyspace(request *CreateKeyspaceRequest) (*keyspacepb.KeyspaceMeta, error) {
    // ... 现有的 name 校验 + id 分配 ...

    // 如果是 2F1A，从 pool 中分配 witness keyspace
    if request.Config["replica_strategy"] == "2f1a" {
        pool := manager.GetWitnessPool() // 从配置读取
        if len(pool) == 0 {
            return nil, errors.New("2f1a enabled but no witness keyspace in pool")
        }
        // 通过 hash 从 pool 中选择
        witnessKsID := pool[newID % uint32(len(pool))]
        request.Config["witness_keyspace_id"] = strconv.Itoa(int(witnessKsID))
    }

    // ... 保存到 storage ...
}
```

#### 4.3.3 PD 向 CSE 下发配置

PD 在 region heartbeat response 中携带 `witness_storage_backend` 配置（或通过单独的配置同步通道）。CSE 在 `handle_raft_ready()` 中读取配置，初始化或更新 `WitnessStorage` 实例。

### 4.4 CSE 侧改动

#### 4.4.1 配置读取

从 PD 拉取 `witness_storage_backend` + 对应参数，而非读 tikv.toml。

```rust
// components/rfstore/src/store/config.rs
// 现有: pub witness_storage_backend: String,  // 来自 tikv.toml
// 改为: 从 PD 动态获取
```

#### 4.4.2 WitnessStorage 初始化

```rust
// store_fsm.rs 或 peer.rs 中
fn init_witness_storage() -> Option<Arc<dyn WitnessStorage>> {
    let pd_config = pd_client.get_witness_storage_config()?;

    match pd_config.backend.as_str() {
                "tikv" => {
            // from_pd_config 是同步函数，内部自己管理 runtime。
            // 不要在外面 block_on（会引入 runtime 错位问题，见 §4.2.3）。
            Some(Arc::new(
                TiKvWitnessStorage::from_pd_config(&pd_endpoints)?
            ))
        }
        "etcd" => create_etcd_witness_storage(...),
        _ => None,
    }
}
```

#### 4.4.3 WitnessStorage trait 扩展：witness_keyspace_id 的数据流

当前 `load` / `cas_save` 只接受 `region_id`。TiKV backend 需要知道**写到哪个 witness keyspace**，这需要 `witness_keyspace_id`。

**不维护本地映射表。** 原因：2F1A keyspace 可以在集群运行中随时创建，init 时拉取的映射表会漏掉新建的 keyspace；miss 后 fallback 到错误的 witness keyspace 会造成数据串。

**方案：PD 通过 region heartbeat 下发 `witness_keyspace_id`，CSE 存在 peer 上。**

- PD 侧：§4.1.2 中 keyspace metadata 的 `witness_keyspace_id` 在创建 2F1A keyspace 时确定。PD 在对该 keyspace 下 region 的 heartbeat response 中带上这个值。
- CSE 侧：peer 新增字段 `witness_keyspace_id: Option<u32>`——仅 2F1A region 非 None，正常 3F region 恒为 None（零开销）。
- 调用方：`process_witness_message` 处理 witness 消息时从 peer 取出 `witness_keyspace_id` 传入 trait 方法。

```rust
pub trait WitnessStorage: Send + Sync {
    fn load(&self, witness_keyspace_id: u32, region_id: u64) -> Result<Option<(WitnessHardState, StorageVersion)>>;
    fn cas_save(&self, witness_keyspace_id: u32, region_id: u64, ...) -> Result<bool>;
    fn delete(&self, witness_keyspace_id: u32, region_id: u64) -> Result<()>;
}
```

`EtcdWitnessStorage` 等已有实现需同步加该参数（etcd 路径不按 keyspace 区分，但 trait 签名需统一）。`delete` 的两个调用点（region destroy、移除 witness peer）也持有 peer 引用，同样可取出 `witness_keyspace_id`。

### 4.5 热点打散机制

单个 witness keyspace 内所有 key 分布在同一个 key range 上。如果不做处理，TiKV 不会自动 split 到多个 region，所有 CAS 请求落在同一个 region leader 上。

**做法**：创建 witness keyspace 后，手动 pre-split：

```
pd-ctl operator split-region <witness_ks_start_key> --count=1024
```

或由 PD 在创建 witness keyspace 后自动 pre-split。

key 中的 `hash_prefix`（`region_id % 1024` 的 hex）使得 key 均匀分布在 1024 个 range 上。每个 CAS 落在不同的 range → 不同的 region leader → 压力分散。

如果 1024 个 region 还不够（极端场景），增大分割粒度只需要增加 `POOL_HASH_MODULUS` 并再 split 一次（新的 region 自动接管部分 key range，不影响服务）。

### 4.6 跟 EtcdWitnessStorage 的共存与切换

**共存**：同一个集群内，`witness_storage_backend` 只能选一个。没有"部分 keyspace 用 etcd，部分用 tikv"的场景。

**切换**：
- etcd → tikv：tikv.toml 改配置 + 重启 CSE 节点。PD 持久化的 backend 配置变更后，CSE 滚动重启读取新配置。**但注意**：切换后已有的 witness state 在旧的 etcd 中，新的 tikv backend 看不到。这需要所有 2F1A region 重新选举（term 推进后，witness 状态被新数据覆盖），或做数据迁移（复杂且不安全，不推荐）。
- **建议**：切换仅在集群初始化时决定，后续不切换。如需更换，通过 2F1A → 3F → 2F1A（新 backend）的方式绕行。

## 5. 验收场景

### P0 Feature: TiKvWitnessStorage 基本读写

**Acceptance Scenarios:**

1. `load(witness_keyspace_id, region_id)` 对不存在的 key 返回 `(None, StorageVersion::initial())`
2. `cas_save(witness_keyspace_id, region_id, state, StorageVersion::initial())` 写入新 key（悲观事务：lock → get(not_found) → put → commit）→ 返回 `Ok(true)`
3. `cas_save(witness_keyspace_id, region_id, state, StorageVersion::initial())` 再次执行（key 已存在）→ 返回 `Ok(false)`（事务内 check 发现版本不匹配）
4. `load(witness_keyspace_id, region_id)` 返回刚写入的 `WitnessHardState` 和对应版本号
5. 两次 `cas_save` 并发写入同一 region，锁冲突——只有一个成功（第一个拿到悲观锁，写入后提交；第二个看到版本不匹配，返回 false）
6. `delete(witness_keyspace_id, region_id)` 删除后，`load` 返回 `None`

### P0 Feature: 与 raft-rs Witness 模块集成

**Acceptance Scenarios:**

1. Leader 处理 witness append 消息 → `TiKvWitnessStorage.cas_save` 被调用 → 成功
2. Candidate 处理 witness vote 消息 → `TiKvWitnessStorage.load` + `cas_save` 被调用 → CAS 成功则 vote 注入，失败则丢弃
3. 正常态（2 voter 健康）→ `TiKvWitnessStorage` 零访问
4. 选举期间，两个同时 candidate → 只有先 CAS 成功的获得 witness 投票

### P0 Feature: Pool-based 多 witness keyspace

**Acceptance Scenarios:**

1. Pool = `[42]` → 所有 2F1A keyspace 分配到 witness keyspace 42
2. Pool = `[42, 55]` → 新创建的 2F1A keyspace 可能分配到 42 或 55（取决于 hash）
3. 已存在的 2F1A keyspace 的 `witness_keyspace_id` 不变（即使 pool 扩容）
4. 多个 2F1A keyspace 分配到同一个 witness keyspace → 数据共存隔离（不同 key）

### P0 Feature: 配置生命周期

**Acceptance Scenarios:**

1. 集群启动无 witness 配置 → `witness_storage_backend` 默认为 etcd → `EtcdWitnessStorage` 正常初始化
2. `pd-ctl config set witness-storage-backend tikv` → PD 持久化，CSE 滚动重启后使用 `TiKvWitnessStorage`
3. `pd-ctl config set tikv-witness-pool '[42]'` → 新 2F1A keyspace 从 42 分配
4. 误配置 `tikv-witness-pool` 为空 → PD 拒绝创建 `replica_strategy=2f1a` 的 keyspace

### P0 Feature: 热点打散

**Acceptance Scenarios:**

1. Witness keyspace 创建时 pre-split 为 N 个 region（如 N=1024）
2. key 格式中的 hash prefix 使 key 均匀分布到各 region
3. N 个 2F1A region 同时降级 → CAS 操作均匀打散到各 region leader，无明显单点热点

## 6. 边界条件和特殊情况

### 6.1 Witness keyspace 不可用

如果 witness keyspace 整体不可用（3 副本全挂）：
- 正常态 2F1A region 不受影响（leader 不联系 witness）
- 降级态 region 写入受阻（CAS 超时），无法 commit 新 entry
- 恢复后，降级态 region 自动推进（新的 CAS 成功，写入不会丢失因为写入是幂等的）

### 6.2 Pool 扩容不影响已有映射

Pool 扩容只影响"之后"创建的 2F1A keyspace。已有的 witness_keyspace_id 绑定永久不变。这是设计约束——不需要做数据搬迁。

### 6.3 不同 backend 切换

见 §4.6。原则上不切换。如果必须切换，通过 2F1A → 3F → 2F1A（新 backend）绕行，不涉及 witness 数据的搬迁。

### 6.4 Witness keyspace 自身的 split 和调度

Witness keyspace 是 3 副本普通 keyspace，PD 正常调度其 region。TiKvWitnessStorage 通过 tikv-client 访问，client 自动处理 region split / leader 切换，对业务层透明。

### 6.5 事务 CAS 冲突下的选举

两个 candidate 同时竞选时：都 load 到相同的 witness 状态，各自得到 `VoteGrant(true)`。随后都发起悲观事务 CAS：

- 第一个获得悲观锁的 candidate：`lock → get → 版本匹配 → put(ver+1) → commit`，成功写入 vote response
- 第二个 candidate 等锁释放后读到新版本（`expected` 已不匹配），返回 `false`

失败的一方丢弃 vote response，因缺少 witness 选票而竞选超时，term+1 重新发起。这和 EtcdWitnessStorage 的行为一致。

> **行为差异提醒**：虽然冲突仲裁的语义一致（先到先得，后到者 CAS 失败），但事务 CAS 失败路径在锁释放完成前，第二个 candidate 无法读到新值并重试——这比 etcd 原子 txn 多一个锁释放的窗口（正常几百 ms，悲观锁 release 是一次 RTT）。选举路径对此可容忍（本来就是降级路径，不是毫秒级敏感）。

### 6.6 Witness storage 配置不能在 tikv.toml

- 导致 chicken-egg 依赖（需要集群创建后才有 witness keyspace id）
- 集群间不一致（滚动重启时不同节点看到不同配置）
- 所有集群级配置应由 PD 持久化

### 6.7 TiKvWitnessStorage 不 cache witness state

Witness 状态总是从 witness keyspace 读取。不做本地 cache——因为并发写入（选举期间）需要从 storage 读到最新版本才能做 CAS。Cache 会导致 CAS 持续失败（使用旧版本号），降低选举成功率。

### 6.8 Witness keyspace 的 MVCC 与 GC

每次 CAS 都会在 witness keyspace 产生新的 MVCC 版本。Witness value 很小（几十字节），但长期高频选举会让单个 key 积累大量历史版本，影响读放大。

需要确认：
- witness keyspace 的 GC safepoint 正常推进（依赖 PD 的 GC scheduler，与普通 keyspace 一致）
- 必要时调低 witness keyspace 的 GC life time（甚至可设为 0，因为 witness state 无需历史版本查询，永远只读最新值）

## 7. 与现有设计文档的关系

本文档是在 [2f1a-extended-raft-design.md](./2f1a-extended-raft-design.md) 基础上，补充 `TiKvWitnessStorage` 实现方案和配置架构。现有设计中的以下部分本设计不做改动：

- Witness 本地处理模型（§4.2.3）—— 不变，只是 WitnessStorage 实现替换
- Joint Consensus 切换（§3.5）—— 不变
- raft-rs 层改动（§4.1）—— 已完成
- 安全性分析（§6.1）—— 不变，CAS on storage version 原则同样适用

需要更新的部分：
- §3.2 Keyspace 级别 2F1A 实现机制 —— 补充 per-keyspace `replica_strategy` 字段
- §4.2.2 WitnessStorage Trait —— 补充 `witness_keyspace_id` 参数（PD heartbeat 下发，见 §4.4.3）
- §4.2 实现 —— 使用 `tikv_client::TransactionClient` 而非 `RawClient`
- 配置相关章节 —— 改为 PD 持久化而非 tikv.toml

## 8. Completeness Checklist 对照

对应 [2f1a-extended-raft-design.md](./2f1a-extended-raft-design.md) 中的现有规划：

| 现有设计项 | 状态 | 说明 |
|:---|:---:|:---|
| WitnessStorage Trait 定义 | ✅ Covered | 扩展 witness_keyspace_id 参数（§4.4.3） |
| EtcdWitnessStorage 实现 | ✅ Covered | trait 签名需同步加参数，逻辑不变 |
| TiKvWitnessStorage 实现 | ✅ Covered | 本设计核心（§4.2） |
| S3WitnessStorage | ⏸️ Deferred | 当前无需求，接口兼容 |
| Keyspace 级 2F1A 配置 | ✅ Covered | replica_strategy + witness_keyspace_id（§4.1.2） |
| PD placement rule 扩展 | 🔀 Merged | 合并到 keyspace metadata 方案（§3 说明） |
| CSE rfstore 适配 | ✅ Covered | 配置读取 + WitnessStorage 初始化（§4.4） |
| PD 调度适配 | ✅ Covered | keyspace 创建时分配 witness_keyspace_id（§4.3.2） |
| 2F1A ↔ 3F 切换 | ✅ Covered | 设计文档已规划，本设计不修改此部分 |
| 滚动升级 | ⚠️ 需注意 | region heartbeat 需新增 `witness_keyspace_id` proto 字段（仅 2F1A region 填充），旧版本 CSE 收到后忽略；tikv-client 是 workspace 已有依赖 |