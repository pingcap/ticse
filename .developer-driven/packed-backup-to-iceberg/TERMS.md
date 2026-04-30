PackedBackup
`components/native_br/src/packing.rs` 产出的紧凑备份元数据；内含若干 shard 的 `ChangeSet` snapshot，可直接重建离线读视图。

SnapAccess
`kvengine` 对单个 shard snapshot 的离线读入口，可据 `ChangeSet` 直接构造 iterator。

Keyspace Prefix
ApiV2 在用户 key 之前所加的 keyspace 前缀；读 TiDB meta 与表行时，皆须保留此前缀来界定范围。

Handle Column
TiDB 表主键若作 handle，则其值藏于 row key，不一定存于 row value；导出时须自 key 取回。

Common Handle
TiDB 复合主键之 handle；其 datum 序列并不在 row value 中，而编码于 row key，须先 `decode_common_handle`，复以 `split_datum` 逐段析之。

Iceberg Warehouse
Iceberg 表之根目录；其下含 data files 与 metadata files。本题终局须以 `kvengine::dfs` 所代表之 DFS 为其承载，而非止于本地 filesystem。

Object Key
S3/MinIO bucket 内对象之相对路径。若 DFS 已定 bucket，则可以此 key 直取 packed meta，而不必再经过 `packed_backup/` 之命名约定。

ObjectLocation
`components/packed_to_iceberg` 内表示 Iceberg/DFS 对象位置之 verified type：持 bucket、storage_schema、与 object key segments。构造时验证 bucket 与 segments；构造后 `key()` 供 DFS 写入，`location()` 供 Iceberg metadata。

Export Library Seam
供 CLI、后台任务、或他种调用方共用之导出入口。此题终局之表面，应是 library seam，而非仅 `cse-ctl` 下一条命令。

SnapshotKvScanner
离线 snapshot 之 KV 扫描口。给定 `read_ts`、若干 `ShardMeta`、与 `SnapCtx`，即可跨 shard 按 key range 读可见 KV，并可作 `schema::KvScanner` 之用。

Table Row Key Range
某表 record key 之半开区间：起点为 `keyspace prefix + encode_row_key_prefix(table_id)`，终点为此前缀之下一字典序键。此法可直接交给 `SnapshotKvScanner`，既能容 int handle 与 common handle 之 row key，亦免 end key 过宽而扫入后表。

Deferred Tables
kvengine 中尚未实装入 shard data 之表文件，仅以 metadata 记其所在。欲作完整离线扫描，须于 `SnapAccess` 见之时，先行 `load_unloaded_tables`，然后再取新 snapshot。

TiDB Meta Key
置于 keyspace prefix 之后之 TiDB 元数据键。库信息在 `mDBs...` 之下；表信息在 `m + encode(DB:<id>) + 'h' + encode(Table:<id>)` 之下。`schema::load_schema` 便是循此而扫公开库表。

Iceberg Column Batch
介于 TiDB `Datum` 与 Iceberg file writer 之间的一段列式内存形：含 field 列表与 typed column vectors。今轮只纳 `Long` 与 `String` 两类 primitive，意在先定 writer 所见之批次外观，而未遽涉 DFS 与落盘。

Iceberg Parquet Bytes
由一份 `Iceberg Column Batch` 即席编码而成之单个 parquet data file 载荷；今只在内存中持其 bytes 与 row_count，后可续接 DFS/object-store 写入。

Iceberg Data File Facts
`Iceberg Parquet Bytes` 落至某 `Object Key` 之后所回之最少事实：object_key、file_size_bytes、row_count。此物尚非 Iceberg manifest entry，然后者可据此续成。

Iceberg Data File Descriptor
由 `Iceberg Data File Facts` 更进一步，写成 metadata-facing 之单文件描写：location、file_format、file_size_bytes、record_count。今轮于 MinIO/S3 先成 `s3://bucket/key` 之形，俾后续 manifest/table metadata 可据之而进。

Field ID Drift
由一份既定 schema 再入某些 Iceberg metadata builder 时，field id 可能被重排为新序。若 parquet/data-file 一侧已认旧 id，而 table metadata 一侧忽然改号，则后续 metadata artifact 便会内外不协。故在真正落 table metadata 之前，须先明定 id 之唯一法统。

Iceberg Table Metadata Artifact
新建 Iceberg 表时所生之第一份 metadata 真物；今轮所指，乃官方 `TableMetadata` 与其对应 JSON bytes，尚未写入 `metadata/` object key，然已可作后续 manifest、snapshot、与 DFS 落盘之根。

Iceberg Metadata File Facts
`Iceberg Table Metadata Artifact` 真写入 `metadata/00000-<uuid>.metadata.json` 之后，所回之最少事实：`object_key`、`metadata_location`、`file_size_bytes`。前者供 DFS/object-store 续用，次者供 Iceberg reader/catalog 指向此首份 metadata。

Initial Append Snapshot
新表之第一条 snapshot 边：以 `Append` 之义，把一份已写成之 `Iceberg Data File Descriptor` 挂到 table metadata 的 `current_snapshot` / `refs.main` 上，并预留一处 manifest list location。今轮先使 metadata 不复“空表”，而真正 manifest list avro 仍待后续续成。

Iceberg Snapshot Manifest Facts
把一条既有 snapshot 真落实为可追之 manifest artifacts 之后，所回之最少事实：manifest object key/location/size，与 manifest-list object key/location/size。reader 由 metadata 中之 `manifest_list` 入门，可循此再达首份 manifest 与其所列 data file。

Shard-Aligned Batch
以 `SnapshotKvScanner` 之 shard 边界，把一张表之 row key range 划为数段；每段各成一份 `IcebergColumnBatch` / data file。其利有二：一则单次内存只随单 shard 增减，二则后日可把诸 shard 分派于异 worker 并行导出。

Columnar Batch
以 column vector 为内存主形；export 侧每列携 `ColumnInfo` 与 `Vec<Datum>`，Iceberg batch 侧每列以 `IcebergColumn { field, values }` 成对保存 Iceberg field type 与 `Vec<Datum>`。Parquet writer 正合此形，可逐列写出而不必反复横扫 row vector。

TypeCodec
`components/packed_to_iceberg` 内 TiDB column metadata 到 Iceberg field type 的唯一映射器。value 不再另转中间 enum；Parquet writer 以 `Datum` 加 Iceberg type 直接写出。`DateTime` / `Timestamp` 均归 Iceberg timestamp。

PackedExportError
`components/packed_to_iceberg` 之 library error：以 `ErrorKind` 分纯文字 `RawMessage(String)` 与各 typed source variant；下层 source 以其本 Rust type 直接入 variant，并由 `thiserror` 生 `From` 与 `source()`。`Error` 持 context stack 与 `Backtrace::capture()` 所得 backtrace。

ResultContext
`packed_to_iceberg::ResultContext` 之 `with_context(...)` 辅助：受 `impl Display`，可用 `format_args!(...)` 延后格式化；对下层 error 先凭 `From<T>` 归入 `ErrorKind`，对既有 `Error` 则追加 context frame，不覆盖旧 frame。

Parquet Compression
Parquet writer property 中之 codec 选择。今 `IcebergColumnBatch::encode_parquet_bytes` 以 `SNAPPY` 写 column chunk，使 data file 较省对象存储空间，而 `IcebergParquetBytes` 之外观不变。

Parquet Type Conversion Error
`ErrorKind::ParquetTypeConversion` 所载之结构化转换故障。其内含 row index、column name、预期 datum 门类、实得 TiDB datum 门类、Iceberg primitive、或 Parquet physical type，调用方可 match 其 variant，而非解析 error string。

Shard-Streaming Publish
`PackedExportContext::publish_initial_table` 所行之 table publish 术：按 shard range 逐段 scan、逐段写 Parquet，仅留 Iceberg data-file descriptor 以成 manifest / metadata；不再先蓄全 table 之 `IcebergColumnBatch` 于 memory。

Row-Chunked Publish
于单个 shard range 内再以 row limit 分段；每段至多若干行，独成一份 Parquet data file。其义在使 `test.customer` 等大表不复以单 shard 化为巨型 Parquet payload，并使 playground 可见 max file rows / bytes。

Bounded Data File Write Queue
Row chunk 已转成 `IcebergColumnBatch` 后，交由一条有上界之队列并发 encode Parquet 与写 DFS。上界使 CPU 与 memory 不随 chunk 数无度增长；今以三个在途 data-file job 配合前台 scan，适合四 core playground。

Packed Export Publish Report
`PackedExportContext::last_publish_report()` 所示之最近 table publish 观测：按 row chunk 列出 shard/part、rows、Parquet bytes、scan/decode duration、Parquet encode duration、DFS write duration。因 bounded queue 并行，诸 duration 可相叠，sum 非 wall-clock。

Bounded Shard Scan Queue
packed publish 之 scan/decode 前级并行队列：以少数 shard worker 逐 range 产出 row chunk，并以小 buffer 向既有 bounded data-file write queue 送 batch。其旨在让多 shard table 之 decode 相叠，而不使在途 batch 无界增长。

Dynamic Scan Task Queue
Bounded Shard Scan Queue 内部之一条 shared range queue。各 scan worker 完成当前 range 后再取下一 range，因此较短 shard 的 worker 可转而帮助尚有待扫 range 的 shard；queue 只存 planned ranges，不存 row batch，memory bound 仍由 row chunk 与 handoff channel 决定。

Single-Table TPCC Probe
Ignored real playground for measuring one TPCC business table from the real MinIO packed backup. `PACKED_TO_ICEBERG_PLAYGROUND_TPCC_TABLE` names the table, defaulting to `orders`; the export path still goes through `PackedExportContext` and records row/file/timing facts.

Publish Progress Observer
`PackedExportContext` 上的 row-chunk 观测 hook；每个 streamed Parquet data file 写毕后，以 `PackedExportDataFileTiming` 告知调用者。并行 publish 时按完成先后触发，不保证 part 顺序；默认不用，则 publish 行为如旧。

TPCC Stock Table
TPC-C warehouse-item inventory table. At TPCC300 it has 30,000,000 rows and a comparatively wide row payload, so it is a large export pressure point for both scan/decode and Parquet encode.

TPCC Order Line Table
TPC-C per-order line-item table. In the current TPCC300 real fixture it has about 90,016,327 rows; rows are narrower than `stock`, but the row count makes scan/decode the dominant export pressure point.

Scan Worker Coverage
A bounded shard scan queue has scan-worker coverage for a table when its scan worker count is at least the table's shard scan range count, so no shard waits behind another shard in the same worker before its first row chunk can start.

Persistent Shard Scan
A shard worker scans one shard-aligned table range with one `SnapshotKvScanner::for_each_visible_kv_in_range` pass and yields row-limited chunks from that pass, instead of reopening the same shard range once per row chunk.

Row-Key Split Plan
A `PackedExportContext`-derived in-memory plan whose split points are actual visible row keys from the packed snapshot. Each planned range is half-open `[start_key, end_key)`, carries its counted visible rows, and can be handed to a later scan without overlap or gap.

Row-Key Split Publish
An opt-in `PackedExportContext` publish mode that first derives a Row-Key Split Plan, then gives those planned ranges to the bounded scan queue. Its planning cost and range count are reported in the Packed Export Publish Report; default publish remains shard-aligned until the caller enables this mode.

Shard-Interleaved Split Publish
Row-Key Split Publish 之 scheduling order：先按 shard 聚其 planned ranges，再以 shard round 交错成 scan task list，使 bounded scan workers 起步即覆盖不同 shards，而非同赴 shard 0。

Reusable Row-Key Split Plan
已由 `PackedExportContext::plan_table_row_key_splits` 取成之 in-memory range map，后续 publish 可复用之而不在 publish call 内重扫 visible row keys；其 ranges 仍须由同一 packed snapshot、同一 table 而来。

Lexicographic Byte Split
不先扫 visible row keys，只据 table+shard 既有 key bounds 取若干 byte-order split point。其半开 ranges 必须 chain 成原 bounds；row count 需另行 probe，且可大不均。

Common-Handle Integer Byte Split
`Lexicographic Byte Split` 之一种 TiDB row-key aware refine：若 shard bounds 现出 common handle 首个 integer datum（`INT_FLAG + ordered i64`），则于此 integer payload 内取 split point；首 shard 可由 table prefix 至首 boundary，尾 shard 可借前一 exact span 估尾界，仍不扫 visible keys。

Int-Handle Positive Window Byte Split
A `Lexicographic Byte Split` refine for TiDB record keys whose handle is the row-key suffix itself. When a one-shard table range only exposes the table prefix and next table prefix, the playground byte-split planner inserts ordered positive-int-handle split points at a fixed one-million-handle cadence, so tables such as TPCC `history` can feed several scan tasks without a visible-key prepass.

Common-Handle Positive Window Byte Split
A `Lexicographic Byte Split` refine for common-handle TiDB record keys whose first primary-key datum is a signed integer. When a one-shard table range only exposes the table prefix and next table prefix, the playground byte-split planner inserts `INT_FLAG + ordered i64` split points inside the first datum's low-byte window, so tables such as TPCC `orders` can feed several scan tasks without a visible-key prepass.

Byte-Split Publish
Playground-only publish experiment that feeds no-prepass byte split ranges into the existing bounded scan queue. It derives scan tasks from table/shard key bounds, not visible row-key planning, and remains non-default.

Playground Publish Concurrency
Test-only worker limits for the streamed publish pipeline. `PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_SCAN_CONCURRENCY` bounds scan/decode workers, while `PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_WRITE_CONCURRENCY` bounds Parquet encode plus DFS write workers; both remain opt-in and capped at the ten-core playground budget.

Table-Level Overlap Playground
Ignored real playground that runs two or more TPCC table publishes at the same time. Each table gets its own normally constructed `PackedExportContext`, and `PACKED_TO_ICEBERG_PLAYGROUND_OVERLAP_TABLES` names per-table `table:scan_workers:write_workers:ranges_per_shard` slots whose total must stay within the ten-core playground cap.

Scan/Decode CPU Profile Playground
Ignored real TPCC playground that reads a bounded selected-table sample through `PackedExportContext` and prints CPU-side timing buckets for scanner time outside the KV callback, callback time, keyspace strip, row-key checks/handle decode, row-value cut, column materialization, column append, and in-memory Parquet encode. It writes no Iceberg objects; its purpose is root-cause evidence, not publish scheduling.

Borrowed Row-Value Cut
A row-value cut path that accepts borrowed row bytes and returns an owned `RowColsDict`. Row format v2 can convert directly from the borrowed slice without first allocating `value.to_vec()`; row format v1 still copies once because `RowColsDict` owns its backing row bytes.

Stateful Row Decoder
A crate-internal row decoder made from `ExportRowSchema` for one scan or chunk. It reuses one `EvalContext` and one ordered common-handle datum buffer across rows, while `ExportRowSchema` remains the reusable schema description.

Column Source Plan
A crate-internal `ExportRowSchema` map from each visible export column to the place where that row value comes from: integer handle, common-handle datum index, or row-value column id plus TiPB column index. It is built once with the schema so the hot row loop need not rediscover primary-key/common-handle/value-column cases for every output column.

RowColsDict Get Bucket
A legacy-named release-profile playground timing bucket printed as `row_cols_dict_get_seconds`. It measures row-value column lookup before TiDB datum decode: `RowColsDict::get` for row-format-v1, and direct `RowSlice` id lookup for row-format-v2.

Row-Format-V2 Row Value Source
A private decode path that parses a borrowed row-format-v2 value as `RowSlice` and materializes only the row-value columns named by `Column Source Plan`; row-format-v1 still uses `RowColsDict`.

Column Append Push Bucket
A release-profile playground timing bucket that used to measure moving decoded `Datum` values from the per-row vector into `ExportColumns` column vectors. After Direct Column Append, that per-row handoff no longer exists in the profiled path, so the bucket reports zero and the remaining direct column-vector push cost is included in column materialization.

Direct Column Append
A private row decode path where `ExportRowDecoder` materializes each column value and pushes it straight into `ExportColumns`. If a later column decode fails, the columns already pushed for that row are popped before the error returns, so a failed row leaves no partial values behind.

Sampled Materialization Detail
Release-profile playground buckets that time tiny per-value work only on a fixed stride of decoded rows, then scale the sampled duration by the observed value count. This keeps scanner/callback totals close to the normal optimized profile while still separating row-format-v2 conversion, Datum decode, and direct column-vector push estimates.

Residual Materialization Split
Release-profile playground buckets that decompose `materialize_unattributed_after_direct_push_estimate_seconds` into sampled handle-datum materialization, row-value versus handle column-vector push, and remaining control-flow/profile overhead.

Outer-Only Scan/Decode Profile
A release-profile playground mode selected by `PACKED_TO_ICEBERG_PLAYGROUND_PROFILE_MODE=outer_only`. It keeps scanner, callback, key, row-value-cut, handle-decode, and whole column-materialize timers, but skips inner row-value lookup/decode/push/materialize sampled detail so the detailed profile's measurement cost can be compared with a lower-instrumentation path.

Playground Process Memory Snapshot
A Linux `/proc/self/status` sample printed by the real TPCC publish playground. `rss_kib`/`hwm_kib` show current and high-water resident memory; `vmsize_kib`/`vmpeak_kib` show current and high-water virtual address space, which is the limit hit by `ulimit -v`.

Playground Publish Max File Rows
Test-only publish knob `PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_MAX_FILE_ROWS`. It lowers the maximum row count in each streamed Parquet data file below the production default, so wide rows occupy less in-flight column and Parquet memory during real TPCC playground runs.
