# OPUS: PackedExportError

## 旨

旧法多用 `Result<T, String>`，其失有二：一则 caller 只见 text，不能按类分辨；二则下层 error 若化为 String，则其本 Rust type 与 `source()` 链皆亡。

今置 `components/packed_to_iceberg/src/error.rs`，导出 `packed_to_iceberg::Error`、`ErrorKind`、`Result<T>`、`ResultContext`。诸 public API 皆改用此 `Result<T>`。

## 法

`ErrorKind` 以 `thiserror` 生 `Display`、`From`、与 `source()`。凡纯文字 failure，不复分 `InvalidArgument(String)`、`Schema(String)`、`Decode(String)`、`Storage(String)` 等同形 variant，皆并入一处：

- `RawMessage(String)`

下层真实 error 则直接为其本 type，且以 `#[from]` 纳之：

- `Keyspace(#[from] engine_traits::Error)`
- `Iceberg(#[from] iceberg::Error)`
- `Json(#[from] serde_json::Error)`
- `Parquet(#[from] parquet::errors::ParquetError)`
- `Dfs(#[from] kvengine::dfs::Error)`
- `Url(#[from] url::ParseError)`
- `SystemTime(#[from] SystemTimeError)`
- `IntConversion(#[from] TryFromIntError)`

如此，URL parse failure 由 `From<url::ParseError>` 入 `ErrorKind::Url`；Parquet writer failure 由 `From<parquet::errors::ParquetError>` 入 `ErrorKind::Parquet`。source 仍是原 Rust type，不以 String 吞之。

`Error` 外覆 `ErrorKind`，另持 `contexts: Vec<String>` 与 `Backtrace`。凡 `ErrorKind` 成 `Error`，皆以 `Backtrace::capture()` 取 backtrace；此法尊 runtime 环境之 backtrace 开关，不强取。

`ResultContext::with_context(...)` 先借 `From<T>` 成 `ErrorKind`，再追加 context frame。若已有 `Error` 再加 context，今不覆盖旧 context，而是 push 入 context stack；`Display` 仍示最外层 context，`contexts()` 可见自内而外诸层。

`with_context` 受 `impl Display`，call site 可写 `format_args!(...)`，不必先 `format!`。

## Playground

先试本域文字 error：

```rust
let origin: Error = ErrorKind::RawMessage("bad warehouse root".to_string()).into();
assert!(matches!(origin.kind(), ErrorKind::RawMessage(_)));
```

再试 typed source 与 context stack：

```rust
let source = dfs::Error::Other("put failed".to_owned());
let wrapped = Err::<(), _>(source)
    .with_context("failed to write data file")
    .with_context("failed to publish table")
    .unwrap_err();
assert!(matches!(wrapped.kind(), ErrorKind::Dfs(_)));
assert!(std::error::Error::source(&wrapped).is_some());
assert_eq!(wrapped.to_string(), "failed to publish table");
assert_eq!(
    wrapped.contexts().iter().map(|ctx| ctx.as_str()).collect::<Vec<_>>(),
    vec!["failed to write data file", "failed to publish table"]
);
```

此例明示：下层 DFS 已是 source，export 层只加人可读 context；再加外层 context 时亦不抹去内层 context。

再试 URL：

```rust
let location_error = IcebergLocation::new("bucket")
    .s3_object_key("not a url")
    .unwrap_err();
assert!(matches!(location_error.kind(), ErrorKind::Url(_)));
```

此例明示：URL parse failure 归 URL source variant，不归 Parquet 或 Iceberg source。

校验此 playground，所得为：

```text
running 1 test
test tests::playground_error_context_preserves_source_and_context_stack ... ok

test result: ok. 1 passed; 0 failed
```

## 今貌

`PackedExportContext`、row decode、Iceberg metadata、Parquet writer、TypeCodec 诸处，皆已不以 `String` 为本 crate error 面。若下层仍由外 crate 回 `String`，则于边界化为 `ErrorKind::RawMessage`；若下层 error 有真实 Rust type，便经 `thiserror` 的 `From` 与 `source()` 留其本体。
