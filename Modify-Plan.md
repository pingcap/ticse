# Copy/Unpack 限速器实现计划

## 目标

为 Copy 和 Unpack 流程添加吞吐量限速功能，限制 `raw_copy_object` 的速率。

## 背景说明

### raw_copy_object 的特性

```
标准 S3 (AWS):
┌────────┐    PUT + x-amz-copy-source    ┌────────┐
│ Client │ ───────────────────────────► │   S3   │
└────────┘         header only           │ (内部  │
                                         │  复制) │
客户端带宽消耗: ~0                        └────────┘

某些云厂商:
┌────────┐  download   ┌────────┐  upload   ┌────────┐
│ Client │ ◄───────── │ Source │           │ Target │
│        │ ──────────────────────────────► │        │
└────────┘            data                 └────────┘
客户端带宽消耗: file_size
```

**限速适用场景**: 针对部分云厂商 `copy_object` 操作会占用本地带宽的情况。

### 设计简化

1. **没有断点续传**: Copy/Unpack 没有断点续传机制，失败直接重试全部
2. **不需要 PD client**: 不需要从 TiKV calibrate 文件大小
3. **不需要考虑 Pack**: Pack 只输出单一元数据文件，不涉及大量文件复制

## 设计概述

```
┌─────────────────────────────────────────────────────────────────────────┐
│                         限速器迁移架构                                   │
├─────────────────────────────────────────────────────────────────────────┤
│                                                                          │
│  ┌──────────────────┐     ┌──────────────────┐                          │
│  │   Copy API       │     │   Unpack CLI     │                          │
│  │  (cloud_worker)  │     │   (cse-ctl)      │                          │
│  └────────┬─────────┘     └────────┬─────────┘                          │
│           │                        │                                     │
│           ▼                        ▼                                     │
│  ┌─────────────────────────────────────────────────────────────────┐    │
│  │                    packing.rs                                    │    │
│  │  ┌─────────────────────────────────────────────────────────┐    │    │
│  │  │  复用: native_br::limiter::ByteLimiter (通用 bytes 限速器)│    │    │
│  │  │  - restore / copy / unpack 共享同一 token-bucket         │    │    │
│  │  │  - ThroughputLimiter(restore) = ByteLimiter + Calibrator │    │    │
│  │  └─────────────────────────────────────────────────────────┘    │    │
│  │                                                                  │    │
│  │  CopyPackedRun::copy_ssts()                                     │    │
│  │    └─ (in task) limiter.consume(file_size).await                │    │
│  │    └─ raw_copy_object()                                         │    │
│  │                                                                  │    │
│  │  UnpackRun::move_files()                                        │    │
│  │    └─ (in task) limiter.consume(file_size).await                │    │
│  │    └─ raw_copy_object()                                         │    │
│  └─────────────────────────────────────────────────────────────────┘    │
│                                                                          │
└─────────────────────────────────────────────────────────────────────────┘
```

## 方案选择：不新增 SimpleLimiter，而是拆分 ThroughputLimiter 复用核心能力

我们已经在 restore 场景里引入了 `native_br::limiter::ThroughputLimiter`（内部基于 `tikv_util::time::Limiter`）。
Copy/Unpack 如果再新增一个 `SimpleLimiter/CopyLimiter`，会带来：
- 两套实现的行为/参数口径不一致（refill 周期、精度、unconsume 语义等）；
- 文件大小估算常量/逻辑重复（`TABLE_SIZE_MULTIPLIER` 等），未来容易分叉；
- 维护者需要理解“为什么同仓库有两个 limiter”，增加认知成本。

因此这里建议采用更一致的组合式架构：
- 抽取 **通用 bytes token-bucket**：`ByteLimiter`（只做 `consume/unconsume`，不含 PD/校准逻辑）；
- restore 的 `ThroughputLimiter` 变为组合：`ThroughputLimiter = ByteLimiter + StoresFiles(calibrator)`；
- Copy/Unpack 直接依赖 `ByteLimiter`，达到“同一 limiter 能力多处复用”的效果。

## 实现步骤

### Step 1: 抽取通用 ByteLimiter（复用 restore 的 limiter 核心）

**文件**: `components/native_br/src/limiter.rs`

```rust
/// 通用 bytes 限速器：仅负责 token-bucket consume/unconsume。
/// restore / copy / unpack 共享同一实现，避免重复造轮子。
pub struct ByteLimiter {
    limiter: Limiter,
}

impl ByteLimiter {
    pub fn new(max_throughput_bytes_per_sec: u64) -> Self {
        let limiter = Limiter::builder(max_throughput_bytes_per_sec as f64)
            .refill(Duration::from_millis(10))
            .build();
        Self { limiter }
    }

    pub async fn consume(&self, bytes: u64) {
        self.limiter.consume(bytes as usize).await;
    }

    pub fn unconsume(&self, bytes: u64) {
        self.limiter.unconsume(bytes as usize);
    }
}
```

并把 `ThroughputLimiter` 内部的 `limiter: Limiter` 替换为 `bytes: Arc<ByteLimiter>`（或持有 `ByteLimiter`），使 restore 与 Copy/Unpack 共享一致的限速行为。

### Step 2: 构建文件大小映射表

**文件**: `components/native_br/src/packing.rs`

**注意**: packed 的 `ChangeSet.snapshot` 中，只有部分文件类型携带可用于估算的字段；其他类型需要默认值或可选校准策略。
为避免“估算口径分叉”，建议复用 `native_br::limiter` 中与 restore 相同的估算常量/逻辑（例如 `TABLE_SIZE_MULTIPLIER`）。

| 文件类型 | 大小来源 | 备注 |
|---------|---------|------|
| L0 | `l0.size` | 精确值 |
| Table | `meta_offset * 1.022` | 估算（与 limiter.rs 一致）|
| Blob | `meta_offset` | 估算 |
| Columnar | `meta_offset * 1.022` | 估算 |
| Schema | 默认 1MiB | 通常很小 |
| TxnChunk | 默认 16MiB | 保守估计 |
| VectorIndex | 默认值 | snapshot 中不一定有 size |
| EncryptionDict | 默认值 | 通常很小，但需确认上界 |

```rust
/// 从 PackedBackup 的 shards 中提取 file_id -> size 映射
fn build_file_size_map(packed: &PackedBackup) -> HashMap<u64, u64> {
    // 复用 restore 的估算口径（与 native_br::limiter 一致）。
    // 建议将 TABLE_SIZE_MULTIPLIER 提升为 pub(crate) 以供 packing.rs 复用。
    use crate::limiter::TABLE_SIZE_MULTIPLIER;

    let mut sizes = HashMap::new();

    for shard in packed.get_shards() {
        if !shard.has_snapshot() {
            continue;
        }
        let snap = shard.get_snapshot();

        for l0 in snap.get_l0_creates() {
            sizes.insert(l0.id, l0.size as u64);
        }
        for table in snap.get_table_creates() {
            sizes.insert(table.id, (table.meta_offset as f64 * TABLE_SIZE_MULTIPLIER) as u64);
        }
        for blob in snap.get_blob_creates() {
            sizes.insert(blob.id, blob.meta_offset as u64);
        }
        for col in snap.get_columnar_creates() {
            sizes.insert(col.id, (col.meta_offset as f64 * TABLE_SIZE_MULTIPLIER) as u64);
        }
    }
    sizes
}

/// 获取文件大小，未知文件使用默认值
fn get_file_size(sizes: &HashMap<u64, u64>, file: &FileRef) -> u64 {
    sizes.get(&file.file_id).copied().unwrap_or_else(|| {
        match FileType::from_u8(file.file_type as u8).unwrap_or(FileType::Sst) {
            FileType::Schema | FileType::EncryptionDict => 1 * 1024 * 1024, // 1MiB
            FileType::TxnChunk => 16 * 1024 * 1024,                         // 16MiB default
            _ => 16 * 1024 * 1024,                                          // 16MiB default
        }
    })
}
```

### Step 3: 修改 CopyPackedRun

**文件**: `components/native_br/src/packing.rs`

修改 `CopyPackedRun` 结构体和 `copy_ssts` 方法：

```rust
pub struct CopyPackedRun<'a> {
    menv: MigratePackEnv,
    target_prefix: &'a str,
    new_name: String,
    reporter: Arc<dyn ReportCopyStepTrait>,
    limiter: Option<Arc<ByteLimiter>>,       // 新增：复用通用 ByteLimiter
    file_sizes: HashMap<u64, u64>,           // 新增
}

impl<'a> CopyPackedRun<'a> {
    pub fn new(
        env: MigratePackEnv,
        target_prefix: &'a str,
        reporter: Arc<dyn ReportCopyStepTrait>,
        max_throughput: Option<u64>,         // 新增参数（bytes/s）
    ) -> Self {
        let file_sizes = build_file_size_map(&env.packed);
        Self {
            // ...existing fields...
            limiter: max_throughput.map(|x| Arc::new(ByteLimiter::new(x))),
            file_sizes,
        }
    }

    async fn copy_ssts(&self) -> Result<Vec<FileRef>> {
        let max_conc = 128;
        let mut futures = FuturesUnordered::new();
        let mut new_files = vec![];
        let total_ssts = self.menv.packed.content_file_refs.len();

        for file in self.menv.packed.get_content_file_refs() {
            // ... existing report_step ...

            if futures.len() > max_conc {
                new_files.push(futures.try_next().await?.unwrap());
            }

            let source_key = self.menv.get_file_copy_source(file);
            let target_key = self.prefixed(file_key);

            // 获取文件大小并限速
            let file_size = self.file_sizes
                .get(&file.file_id)
                .copied()
                .unwrap_or(16 * 1024 * 1024); // 默认 16MiB

            // 重要：consume 必须放在 task 内部，否则会出现“先等一串、再批量启动”的突刺/反效果。
            let limiter = self.limiter.clone();

            let mut new_file = file.clone();
            futures.push(async move {
                if let Some(limiter) = limiter.as_ref() {
                    limiter.consume(file_size).await;
                }
                self.menv.dfs
                    .raw_copy_object(&source_key, &target_key, None, None)
                    .await?;
                new_file.set_file_abs_path(target_key);
                Result::Ok(new_file)
            });
        }
        // ... rest of the function ...
    }
}
```

### Step 4: 修改 UnpackRun

**文件**: `components/native_br/src/packing.rs`

修改 `UnpackRun` 结构体和 `move_files` 方法：

```rust
pub struct UnpackRun {
    menv: MigratePackEnv,
    pd_client: Arc<dyn PdClient>,
    id_remap: BTreeMap<u64, u64>,
    reporter: Arc<dyn ReportUnpackStepTrait>,
    limiter: Option<Arc<ByteLimiter>>,       // 新增：复用通用 ByteLimiter
    file_sizes: HashMap<u64, u64>,           // 新增
}

impl UnpackRun {
    pub fn new(
        env: MigratePackEnv,
        pd_client: Arc<dyn PdClient>,
        reporter: Arc<dyn ReportUnpackStepTrait>,
        max_throughput: Option<u64>,         // 新增参数（bytes/s）
    ) -> Self {
        let file_sizes = build_file_size_map(&env.packed);
        Self {
            // ...existing fields...
            limiter: max_throughput.map(|x| Arc::new(ByteLimiter::new(x))),
            file_sizes,
        }
    }

    async fn move_files(&mut self) -> Result<()> {
        // ... existing code ...

        for (file, new_id) in self.menv.packed.get_content_file_refs().iter().zip(new_ids.iter()) {
            // ... existing report_step and concurrency control ...

            // 获取文件大小并限速
            let file_size = self.file_sizes
                .get(&file.file_id)
                .copied()
                .unwrap_or(16 * 1024 * 1024);

            let limiter = self.limiter.clone();

            let dfs = self.menv.dfs.as_ref();
            futures.push(async move {
                if let Some(limiter) = limiter.as_ref() {
                    limiter.consume(file_size).await;
                }
                dfs.raw_copy_object(&source_key, &target_key, None, None).await?;
                Result::Ok(())
            });
        }
        // ... rest of the function ...
    }
}
```

### Step 5: 更新 Copy API 入口

**文件**: `components/cloud_worker/src/native_br.rs`

修改 `CreateCopyBackupRequest` 添加限速配置：

```rust
pub struct CreateCopyBackupRequest {
    id: u64,
    s3_override: S3Override,
    exotic_backup: String,
    copy_to: String,
    // 新增: 最大吞吐量（bytes/s）。建议后续升级为 ReadableSize 字符串参数，避免 MB/MiB 歧义。
    max_throughput: Option<u64>,
}

// 在 run_copy_packed 中传递参数
async fn run_copy_packed(br: Arc<NativeBrManager>, req: CreateCopyBackupRequest) {
    // ...
    let max_throughput = req.max_throughput;
    let mut copy_run = CopyPackedRun::new(mig_env, &req.copy_to, reporter, max_throughput);
    // ...
}
```

### Step 6: 更新 Unpack CLI 入口

**文件**: `cmd/cse-ctl/src/unpack_backup.rs`

修改 `UnpackBackupArgs` 添加限速配置：

```rust
pub struct UnpackBackupArgs {
    // ... existing fields ...

    /// Maximum throughput for file copy (0 = unlimited), unit: bytes/s.
    /// 建议后续改为 ReadableSize（例如 "500MiB"）以提升可用性。
    #[clap(long, default_value = "0")]
    pub max_throughput: u64,
}

// 在 execute_unpack_backup 中传递参数
pub fn execute_unpack_backup(args: UnpackBackupArgs) {
    // ...
    let max_throughput = if args.max_throughput > 0 {
        Some(args.max_throughput)
    } else {
        None
    };
    let mut unpack_run = UnpackRun::new(migrate_env, pd_client, reporter, max_throughput);
    // ...
}
```

---

## 修改文件清单

| 文件 | 修改内容 |
|------|----------|
| `components/native_br/src/limiter.rs` | 抽取 ByteLimiter，并让 ThroughputLimiter 组合复用 |
| `components/native_br/src/packing.rs` | build_file_size_map + 在 Copy/Unpack copy task 内接入 ByteLimiter |
| `components/cloud_worker/src/native_br.rs` | CreateCopyBackupRequest 添加 `max_throughput` |
| `cmd/cse-ctl/src/unpack_backup.rs` | UnpackBackupArgs 添加 `--max-throughput` |

---

## 测试验证

### 单元测试

1. 测试 `build_file_size_map` 正确提取文件大小
2. 测试 `ByteLimiter` 的 consume 行为

### 集成测试

1. Copy 限速测试:
   ```bash
   # 设置限速（bytes/s），例如 500MiB/s = 500*1024*1024
   curl -X PUT ".../copy_backup/1?max_throughput=524288000&..."
   ```

2. Unpack 限速测试:
   ```bash
   # bytes/s
   cse-ctl unpack-backup --exotic-path=... --max-throughput=524288000
   ```

3. 验证吞吐量:
   - 以 `sum(file_size)` 的估算值计算理论最短耗时：`t_min = total_bytes / max_throughput`
   - 检查实际耗时是否与 `t_min` 在合理误差范围内（考虑并发、重试、对象存储延迟）

---

## 设计决策说明

### 为什么要限速 raw_copy_object？

虽然标准 S3 的 CopyObject 是服务端操作，但：
1. **某些云厂商** (如部分国内云) 的实现会让数据经过客户端
2. **统一限速接口** 可以兼容不同云厂商
3. **请求频率控制** 即使不占用带宽，也可以控制 API 请求频率

### 为什么使用简化版限速器？

这里不再新增 `CopyLimiter/SimpleLimiter`，而是复用并拆分 restore 的 limiter：

| 对比 | ThroughputLimiter (restore) | ByteLimiter (copy/unpack) |
|------|-----------------------------|---------------------------|
| 组成 | `ByteLimiter` + `StoresFiles`（可选校准） | `ByteLimiter` |
| PD client | 需要（校准用） | 不需要 |
| unconsume | 需要（错误重试退款） | 可选（实现成本低，语义更完整） |
| 文件大小来源 | snapshot 元数据 + 可选 TiKV 校准 | PackedBackup 元数据 + 默认值 |

### 文件大小获取策略

| 来源 | 优点 | 缺点 |
|------|------|------|
| ChangeSet metadata | 已有数据，无额外请求 | Schema/TxnChunk 无 size |
| S3 HEAD 请求 | 精确 | 额外网络开销 |
| **采用方案** | ChangeSet + 默认值 | 平衡精度与性能 |

### 默认值设计

- `max_throughput = 0` 表示不限速（向后兼容）
- Schema/EncryptionDict 默认 1MiB（通常很小）
- TxnChunk 默认 16MiB（保守估计，可按实际再调）
- 其他未知文件默认 16MiB（SST 典型大小）
