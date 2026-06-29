# Columnar — 列式存储

> Columnar 是 KvEngine 内置的列式存储格式，将同一列的数据连续存储，优化分析型查询性能。
> 位于 `components/kvengine/src/table/columnar/`，共 7049 行。

## 概述

标准 TiKV 只支持行式存储（SSTable）。CSE 的 KvEngine 内置列式存储格式，将数据按列组织，适合：
- 大范围扫描 + 聚合（分析型查询）
- 统计信息收集（ANALYZE）
- 过滤条件下推（减少 I/O）
- 向量索引支持

列式存储与行式 SSTable 共存于同一 KvEngine，通过 `ColumnarCreate` ChangeSet 管理。

## 核心数据结构

### Schema / SchemaBuf（`columnar.rs`）

列式表的 Schema 定义：

```rust
pub struct SchemaBuf {
    pub inner: Arc<SchemaBufInner>,
    pub table_id: i64,
    pub property_sc: StorageClass,
    pub partitions: Option<Vec<(i64, StorageClass)>>,
}

pub struct SchemaBufInner {
    pub handle_column: ColumnInfo,      // 主键列（int_handle 或 common_handle）
    pub version_column: ColumnInfo,     // 版本列（MVCC commit_ts）
    pub columns: Vec<ColumnInfo>,       // 所有列定义
    pub pk_col_ids: Vec<i64>,           // 主键列 ID 列表
    pub vector_indexes: Vec<VectorIndexDef>,  // 向量索引定义
}
```

特殊列 ID：
- `HANDLE_COL_ID = -1`：主键列
- `VERSION_COL_ID = -1024`：MVCC 版本列

### ColumnarFile（`columnar.rs`，1747 行）

列式文件格式定义。

**文件格式**：

```
┌─────────────────────────────────────────┐
│              Pack 0                      │
│  ┌──────────┬──────────┬──────────────┐ │
│  │ Column 0 │ Column 1 │ ... Column N │ │
│  │ (values) │ (values) │   (values)   │ │
│  └──────────┴──────────┴──────────────┘ │
├─────────────────────────────────────────┤
│              Pack 1                      │
│  ┌──────────┬──────────┬──────────────┐ │
│  │ Column 0 │ Column 1 │ ... Column N │ │
│  └──────────┴──────────┴──────────────┘ │
├─────────────────────────────────────────┤
│              ...                         │
├─────────────────────────────────────────┤
│           Footer                         │
│  ┌───────────────────────────────────┐  │
│  │ MAGIC (0xc01e32ae)                │  │
│  │ Schema (列定义)                    │  │
│  │ Pack offsets                      │  │
│  │ Index offsets                     │  │
│  │ Table IDs                        │  │
│  │ Properties (smallest/biggest/ver) │  │
│  └───────────────────────────────────┘  │
└─────────────────────────────────────────┘
```

**Block / Pack**：

| 类型 | 描述 |
|------|------|
| `Block` | 读取结果：按列组织的一组行数据 |
| `Pack` | 存储单元：最多 `PACK_MAX_ROW_COUNT = 8192` 行 |
| `ColumnBuffer` | 列缓冲：可变长/定长值 + null bitmap |
| `ColumnMeta` | 列元数据：类型、offset、size |

**压缩**：

| 操作 | 函数 | 描述 |
|------|------|------|
| 压缩 | `compress_pack()` | 使用 LZ4 压缩 pack |
| 解压 | `decompress_pack()` | 解压缩 pack |
| 编码类型 | `ENCODING_TYPE_NONE = 0` | 当前无特殊编码 |

### ColumnarFileBuilder（`builder.rs`，1232 行）

列式文件构建器。

**构建流程**：

```
ColumnarFileBuilder::new(file_id)
  │
  ▼
add_table_builder(table_id, schema)
  │
  ▼
ColumnarTableBuilder::add_row(key, value)
  │
  ├─► 解码行数据（TiDB 行格式）
  ├─► 按 pack 组织（PACK_MAX_ROW_COUNT 行一个 pack）
  ├─► 每列独立编码 → ColumnBuffer
  │
  ▼ 写满 pack 时
flush_pack()
  ├─► compress_pack() → LZ4 压缩
  └─► 写入缓冲区
  │
  ▼ 完成
finish()
  ├─► 写入 Footer（Schema + offsets + properties）
  ├─► 计算 smallest/biggest key
  └─► 返回 ColumnarCreate 元数据
```

**Per-table 构建**：一个 ColumnarFile 可包含多个表的数据，通过 `TableOffsets` 索引：

```rust
struct TableOffsets {
    table_ids: Vec<i64>,      // 表 ID 列表
    packs_offsets: Vec<u32>,  // 每个 pack 的文件偏移
    index_offsets: Vec<u32>,  // 索引偏移
}
```

**Properties**：

| 属性 | Key | 描述 |
|------|-----|------|
| smallest | `PROP_KEY_SMALLEST` | 最小 key |
| biggest | `PROP_KEY_BIGGEST` | 最大 key |
| max_ver | `PROP_KEY_MAX_VERSION` | 最大版本 |
| snap_ver | `PROP_KEY_SNAP_VERSION` | 快照版本 |

### ColumnarReader（`reader.rs`，2490 行）

列式文件读取器。

**trait 定义**：

```rust
#[async_trait]
pub trait ColumnarReader: Send {
    fn schema(&self) -> &Schema;
    async fn seek(&mut self, handle: &[u8]) -> Result<()>;
    async fn read(&mut self, block: &mut Block, limit: usize) -> Result<usize>;
    fn reset(&mut self) -> Result<()>;
    fn get_remote_segments(&self) -> Result<(Vec<FileSegmentIdent>, usize)>;
}
```

**SstColumnarReader**：主要实现，结合 SSTable 索引和列式文件数据。

**读取流程**：

```
SstColumnarReader::seek(handle)
  │
  ├─► 在 SSTable 索引中定位 handle 对应的位置
  ├─► 获取 columnar file ID + offset
  │
  ▼
SstColumnarReader::read(block, limit)
  │
  ├─► 从 DFS 读取列式文件段（可能是远程 IA 段）
  ├─► decompress_pack() → 解压缩
  ├─► 解码各列数据到 Block
  │     ├─► 整型列: decode_v2_i64 / decode_var_i64
  │     ├─► 浮点列: decode_f64
  │     ├─► 字符串列: decode_bytes / decode_compact_bytes
  │     ├─► Decimal 列: DecimalDecoder
  │     ├─► JSON 列: JsonEncoder
  │     ├─► Duration 列: mysql duration
  │     └─► Vector 列: VectorFloat32Encoder
  │
  └─► 如果有 filter → 应用过滤
```

**支持的所有 TiDB 数据类型解码**：

| 类型 | FieldTypeTp | 解码方式 |
|------|------------|----------|
| Int | LongLong | decode_v2_i64 |
| UInt | LongLong(unsigned) | decode_v2_u64 |
| Float | Float | decode_f64 |
| Decimal | NewDecimal | DecimalDecoder |
| String | VarChar | decode_bytes |
| Bytes | Blob | decode_compact_bytes |
| JSON | JSON | JsonEncoder |
| Duration | Duration | mysql duration codec |
| Vector | VectorFloat32 | VectorFloat32Encoder |

### Filter（`filter.rs`，769 行）

列式存储的过滤条件下推。

```rust
pub enum FilterOperator {
    And(Vec<FilterOperator>),
    Or(Vec<FilterOperator>),
    Column { col_id: i64, op: FilterOp, value: Datum },
    // ...
}

pub enum FilterOpResult {
    Matched,
    NotMatched,
    Unknown,
}
```

**过滤流程**：

```
读取 Block 后:
  │
  ▼
FilterOperator::apply(block)
  │
  ├─► And: 所有子过滤器都 Matched → Matched
  ├─► Or: 任一子过滤器 Matched → Matched
  └─► Column: 比较 block 中对应列值与过滤值
        ├─► 确定匹配 → Matched
        ├─► 确定不匹配 → NotMatched（跳过该行）
        └─► 不确定 → Unknown（保留，上层再判断）
```

### Schema File（`schema_file.rs`，799 行）

Schema 文件的序列化和反序列化，用于持久化表结构到 DFS。

## 与 KvEngine 的集成

### 存储流程

```
KvEngine Flush / Compaction
  │
  ├─► 检查 schema 中是否有 columnar 列
  │
  ├─► 如果有 → 生成 ColumnarTableBuilder
  │     ├─► 行数据 → 列式编码
  │     └─► 构建 ColumnarFile → 上传 DFS
  │
  └─► ColumnarCreate 元数据写入 ChangeSet
        └─► 通过 Raft 同步到所有副本
```

### 读取路径

```
Coprocessor DAG / ANALYZE
  │
  ▼
KvEngine Snapshot
  │
  ├─► 检查是否有列式数据
  ├─► 创建 SstColumnarReader
  ├─► seek + read (Block)
  ├─► 应用 filter pushdown
  └─► 返回列式结果
```

### 与 SSTable 的关系

- Columnar 文件与 SSTable 一一对应（通过 SSTable 的 properties 关联）
- 一个 SSTable 可同时有行式数据和列式数据
- 列式文件存储在 DFS (S3)，通过 `ColumnarCreate` 引用
- Compaction 时列式文件同样需要重建

### Level 限制

- `MAX_COLUMNAR_LEVEL = 2`：列式存储只在 L0-L2 级别生成
- 更深层级不生成列式数据（因为数据已经很紧凑，列式收益降低）

## 源码索引

| 文件 | 行数 | 职责 |
|------|------|------|
| `columnar.rs` | 1747 | 核心数据结构（Schema、Block、Pack、ColumnBuffer）+ 文件格式 |
| `reader.rs` | 2490 | ColumnarReader trait、SstColumnarReader、全类型解码 |
| `builder.rs` | 1232 | ColumnarFileBuilder、列式文件构建、pack 压缩 |
| `filter.rs` | 769 | FilterOperator 过滤条件下推 |
| `schema_file.rs` | 799 | Schema 文件序列化 |
| `mod.rs` | 12 | 模块导出 |