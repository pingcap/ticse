# 是轮小记：使 `Iceberg Table Batch` 可化为 `Iceberg Parquet Bytes`

前轮既得：

```text
PackedBackup
-> PackedExportContext
-> ResolvedExportTable
-> Iceberg Table Batch
```

然 writer 一侧犹未启。`Iceberg Table Batch` 虽已近乎可写，却仍只是内存中之行列；若欲真趋 Iceberg artifact，至少当先能吐出一份 **parquet data file**。

故今轮所取者极小：**令一份 `Iceberg Table Batch` 自行编码为单个 parquet data file 之 bytes。**

其用法甚简：

```rust
let batch = ctx.build_iceberg_table_batch(&resolved[0]).await?;
let parquet = batch.encode_parquet_bytes()?;
```

所得 `parquet` 即今轮所谓 **Iceberg Parquet Bytes**：只持二物，`row_count` 与 `bytes`。前者可供后日 manifest/data-file metadata 所用，后者则可径交 DFS / object store 之写口。

## 所写者何物

今轮 writer seam 只受当前 batch 所支持之 primitive：

- `Long` -> parquet `INT64`
- `String` -> parquet `BYTE_ARRAY (UTF8)`

又有一事不可轻略：**field id**。

此前 `IcebergField` 只知名、nullable、type；今则更携 `field_id`，并由 TiDB `ColumnInfo.id` 化来。编码 parquet schema 时，此 id 一并写入 column schema。于是后之 Iceberg schema / manifest seam，不必再凭列序猜度列身，可据 stable id 而行。

## 先作一小试

且先不求真 snapshot，只以一份两行小 batch 试之：

```rust
let batch = IcebergTableBatch {
    database_name: "Analytics".to_owned(),
    table_name: "Orders".to_owned(),
    fields: vec![
        IcebergField {
            field_id: 1,
            name: "id".to_owned(),
            nullable: false,
            data_type: IcebergPrimitiveType::Long,
        },
        IcebergField {
            field_id: 2,
            name: "name".to_owned(),
            nullable: true,
            data_type: IcebergPrimitiveType::String,
        },
    ],
    rows: vec![
        vec![
            Some(IcebergValue::Long(7)),
            Some(IcebergValue::String("alice".to_owned())),
        ],
        vec![Some(IcebergValue::Long(8)), None],
    ],
};

let parquet = batch.encode_parquet_bytes()?;
let reader = SerializedFileReader::new(parquet.bytes.clone())?;
```

读回时，可立见其意：

```text
row_count == 2
schema field ids == [1, 2]
first row == (7, "alice")
second row name == null
```

是则可知：今之 seam 不但写得出 parquet，亦保留了 nullable 与 field id 两端之要义。

## 试于真 packed backup，而见其病

及欲以真 packed backup 验之，初仍沿旧 playground 之默认值，则所指者尚是前日已弃之处：bucket `backups` 与去首段 `backup/` 之旧 meta key。此路今日已不通。

故今轮便把真数据 playground 收束为一处 helper，专取：

```text
bucket = juncen-native-br
object key = backup/tpcc300/7628844331459966093/_meta/20261504/070237.meta
```

于是 caller 不复散写旧常量，真数据入口亦归于一源。

## 既正其病，再试其行

用新 helper 取 `PackedExportContext` 后，可仍循旧路先得 batch，再成 parquet：

```rust
let ctx = real_packed_export_context();
let batch = ctx.build_iceberg_table_batch(&resolved[0]).await?;
let parquet = batch.encode_parquet_bytes()?;
let reader = SerializedFileReader::new(parquet.bytes.clone())?;
```

此时至少可直观二事：

```text
reader.metadata().file_metadata().num_rows() == parquet.row_count
reader.metadata().file_metadata().schema().get_fields().len() == batch.fields.len()
```

是即说明：**真 packed backup 上，已可从 offline snapshot 中取出一张表，经 batch seam，化作一份真正的 parquet data file payload。**

## 与 caller 何益

前此 writer-side caller 若欲前行，须自造 parquet schema、手拼 def levels、并亲理 null/required 细故。今则只需记住：

```rust
let parquet = batch.encode_parquet_bytes()?;
```

batch 以下之 column writer 细节，已尽收于 library seam 之内。

## 后之最小一步

既已有 `Iceberg Parquet Bytes`，后继最小而自然者，当是：

**为此 parquet payload 加上一层极薄之 object-write seam**，使其可落于 `kvengine::dfs` 所代表之 DFS，并回传后续 Iceberg metadata 所需之最少 file facts（如 object key、file size、row count）。
