# Iceberg 官方 Arrow/Parquet Writer 内存评估

## 结论

改用 Iceberg 官方 writer 是可行的，但直接替换现有 writer 并不会自动限制内存。安全实现必须同时满足：

- 扫描层继续输出通用 canonical Arrow，不引入 Iceberg 专用类型或 metadata。
- 仅在 sink 边界执行 `CanonicalArrowBatch -> IcebergArrowBatch` 转换。
- 使用有界、长生命周期 writer stage，禁止每个 batch 启动独立写任务。
- 对排队 Arrow 数据实施按字节计费的背压。
- 显式限制 Parquet row group 的字节数和行数。
- DFS `FileWrite` 使用真正异步且有界的 multipart streaming，不缓存完整 Parquet 文件。

Iceberg 0.10.1 的公开 writer API 只能提供受控的软内存上界，不能把当前 `memory_budget_bytes` 变成严格硬限制。

## 保留通用 Arrow 边界

推荐分层：

```text
TiDB executor
  -> canonical Arrow RecordBatch
  -> Iceberg sink-specific lowering
  -> Iceberg official writer
```

扫描层应继续保留：

- `Schemas::arrow_schema()`
- `type_codec`
- `ToArrow`
- 通用 Arrow `RecordBatch` 输出

以下逻辑只属于 Iceberg sink，不应进入扫描层：

- Iceberg field ID metadata
- unsigned integer 到 Iceberg 合法类型的转换
- duration 的 Iceberg 物理表示
- `FixedSizeList -> List`
- 其他由 Iceberg schema 约束产生的物理类型转换

建议 `IcebergSinkSchema` 明确保存：

```text
canonical_arrow_schema
iceberg_schema
writer_input_arrow_schema
```

`lower_batch` 应消费 canonical batch。兼容列直接复用 Arrow buffers，仅为不兼容列分配新 buffers；写入后立即释放 canonical 和 lowered batch。

典型转换的额外值缓冲：

| Canonical 类型 | Writer 类型 | 新缓冲相对源列大小 |
|---|---|---:|
| `UInt8` | `Int32` | 约 4x |
| `UInt16` | `Int32` | 约 2x |
| `UInt32` | `Int64` | 约 2x |
| `UInt64` | `Decimal128` | 约 2x |
| `FixedSizeList` | `List` | 通常共享 values，仅新增 offsets |
| Dictionary string | `Utf8` | 可能展开，不应无条件转换 |

## 当前实现的主要风险

当前流程近似为：

```text
canonical Arrow
  -> unbounded channel
  -> one task per batch
  -> Iceberg lowering
  -> complete Parquet Vec<u8>
  -> object upload
```

它没有有限峰值上界，原因包括：

- canonical Arrow batch 默认目标约为 128 MiB。
- 每批还可能多包含一次 8192 行 decode batch。
- 单个超大 variable-width value 可以继续突破目标。
- scan/write channel 无界。
- 每个 batch 都启动独立写任务。
- memory reservation 仅阻止启动新 scan task，不能阻塞已启动任务或 writer。
- lowering、Parquet encoder、完整文件和上传缓冲没有统一计费。
- snapshot strict-memory quota 当前无限。

当扫描快于编码或上传时，排队内存近似为：

```text
pending batch count * batch size
```

而 pending batch count 当前没有上限。

## 官方 writer 的实际内存行为

官方 `ParquetWriter` 不需要缓存完整数据文件，但仍会缓存完整 row group。

默认值不能作为内存限制：

```text
max row-group rows = 1,048,576
max row-group bytes = unlimited
rolling file target = 512 MiB
```

必须显式配置类似：

```rust
WriterProperties::builder()
    .set_compression(Compression::SNAPPY)
    .set_max_row_group_bytes(Some(row_group_bytes))
    .set_max_row_group_row_count(Some(row_group_rows))
```

仍需注意：

- `max_row_group_bytes` 是估算限制，不是 RSS 硬上限。
- 单个输入 batch 可能已经超过 row-group 限制。
- flush 时 encoded column chunks 会复制到输出缓冲，编码数据可能短暂双缓冲。
- `FileWrite::write` 会一次收到整个 encoded row group；较小的 multipart part 不能消除该 row-group buffer。
- Iceberg 当前公开 wrapper 不暴露底层 `AsyncArrowWriter::memory_size()` 或主动 `flush()`。

## 推荐管线

```text
有限数量 scan workers
  -> byte-accounted canonical Arrow queue
  -> fixed-count Iceberg lowering/writer lanes
  -> bounded async multipart FileWrite
  -> DataFile collection
  -> fast_append and catalog commit
```

初始建议值如下，最终值应通过真实宽表和大字段压测确定：

| 项目 | 建议起点 |
|---|---:|
| canonical Arrow batch | 16-32 MiB |
| 排队 batch | 1-2 个，并按实际字节计费 |
| writer 数量 | 每表 1 个 |
| Parquet row group | 32-64 MiB |
| row-group rows | 64K-256K |
| data-file target | 256-512 MiB |
| multipart part | 8-16 MiB |
| multipart concurrency | 1-2 |
| compression | 显式 Snappy |

不能只按消息数量限制 channel。发送方应先根据 batch 实际内存获取 byte permits；writer 消费并释放 batch 后再归还 permits。

DFS `FileWrite::write` 必须在 multipart 窗口已满时等待，不能把数据转发到另一个无界队列。现有 `kvengine::dfs::MultiPartUploader` 内部使用 `block_on`，不适合直接用于该异步 writer 路径，需要提取或重写为真正异步的 multipart state machine。

## 峰值内存模型

定义：

- `S`: snapshot 和 executor 工作内存
- `A`: 正在构建及排队的 canonical Arrow
- `L`: Iceberg lowering 新分配的 buffers
- `R`: Parquet row-group encoder 内存
- `E`: flush 后的 encoded row-group buffer
- `P`: multipart part size
- `K`: multipart 并发数
- `D`: `DataFile` descriptors 和 manifest 状态

峰值可近似表示为：

```text
S + A + L + R + E + K * P + D
```

flush 瞬间 `R + E` 可能接近两份 encoded row-group 数据；复杂字符串、dictionary 和嵌套类型可能产生更高峰值。

## Metadata 阶段

Iceberg 0.10.1 的 `FastAppend` 仍会在内存中保存或克隆 `DataFile` 和 `ManifestEntry`，Avro manifest 也不是完全流式写出。其内存随以下因素增长：

```text
data-file-count * leaf-column-count
```

因此还需要控制小文件数量，并为 data-file descriptor 数量设置监控或阈值。超大表可能需要分批 commit，或给 Iceberg 上游增加流式 manifest writer。

## 实施要求

正式切换官方 writer 前应完成：

1. 保留 canonical Arrow API，并增加独立 Iceberg lowering。
2. 删除 unbounded channel 和 batch-per-task 写入模式。
3. 使用固定数量、长生命周期 writer。
4. 对 Arrow queue 实施字节级背压。
5. 显式配置 Arrow batch 和 Parquet row-group 限制。
6. 实现有界异步 DFS multipart `FileWrite`。
7. 对 lowering、row group、multipart 和 metadata 分阶段记录内存指标。
8. 使用宽表、超大字符串、dictionary、vector 和大量小文件场景压测峰值 RSS。

如果必须提供严格硬内存上限，需要为 Iceberg writer 增加一个小型上游补丁，公开当前 encoder memory 和主动 flush 能力；仅使用 Iceberg 0.10.1 现有 public API 无法完整接入统一的严格 memory quota。
