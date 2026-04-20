# 是轮小记：析 `packed_to_iceberg` 为独立 crate，而分其巨篇

今轮所收，不在增新义，而在正其所居。
旧日二物同栖于 `components/native_br/src/`：

- `snapshot_reader.rs`
- `packed_to_iceberg.rs`

前者本是离线 snapshot 扫描之小 library seam，
后者则兼有 packed backup 上下文、TiDB meta 解析、row 解码、Parquet 编码、Iceberg metadata / manifest 落盘诸事。
一篇五千余行，虽可行，然责杂而势重；
又其身寄 `native_br`，使欲用 packed export / Iceberg 者，先要在心智上经过一整座 native backup/restore 大山。
此非善待后人之法也。

故今轮所为有二：

1. 将此两块代码自 `native_br` 迁出，别立新 crate：`components/packed_to_iceberg`。
2. 将旧日巨篇 `packed_to_iceberg.rs` 按职责拆开，使读者得循义而入，不必一卷到底。

---

## 新局如何安顿

今之目录约如下：

```text
components/packed_to_iceberg/
  src/
    lib.rs
    snapshot_reader.rs
    context.rs
    export.rs
    row_schema.rs
    parquet.rs
    metadata.rs
    types.rs
    tests.rs
```

其意如下：

- `snapshot_reader.rs`
  - 仍掌离线 shard snapshot 之扫描。
  - 提供 `SnapshotKvScanner` 与默认 `SnapCtx` / `TxnChunkManager` 构造法。
  - 此物既可供 packed export，亦可供别的离线读者复用。

- `context.rs`
  - 专司把一个 `PackedBackup` 变成 `PackedExportContext`。
  - 内含 `PackedContentDfs`，使 packed backup 里记载之 exact object key 成为唯一权威。

- `export.rs`
  - 司 `database.table` 之解析、schema 载入、row key range 推导、以及从 snapshot 扫出某张表之记录。

- `row_schema.rs`
  - 专司 TiDB record KV 解码。
  - 包含 handle column / common handle 之还原，免其逻辑散入别处。

- `parquet.rs`
  - 专司 `IcebergTableBatch -> parquet bytes`。

- `metadata.rs`
  - 专司 Iceberg metadata、manifest、manifest-list、S3 location/object key 推导、以及初次 publish 之元数据链路。

- `types.rs`
  - 容纳调用者真正会接触之 export / Iceberg 公开类型，及其高层方法。

此一拆法，不求玄妙，只求读者问一件事，便能去一处看一处。

---

## 何以必迁出 `native_br`

若只拆文件，而仍置于 `components/native_br/src/`，则症去其半耳。

`native_br` 之主业，在 backup / restore / keyspace restore / archive / WAL 等。
而 `packed_to_iceberg` 这一支路，虽同源于 packed backup，却已更像一条“离线导出 library seam”：
它要面对的调用者，不止 CLI，亦可为后台任务、服务端流程、乃至后续别种 export path。

故今轮将其立为独立 crate，有三益：

1. **义界分明**
   - “packed backup 导 Iceberg” 与 “native backup/restore orchestration” 不再同卷而读。

2. **依赖方向清楚**
   - 新 crate 不必反向依靠 `native_br` 的 restore/backup 诸模块。
   - 后人若只欲消费 packed export seam，可直取 `packed_to_iceberg`。

3. **后续演进较易**
   - 若他日再添别种 publish target，或再拆 snapshot/export/iceberg 三层，皆有立足之地。

---

## 旧调用如何不致骤断

虽已迁出，今轮却未强迫下游一时尽改。

`components/native_br/src/lib.rs` 今作薄薄转发：

```rust
pub mod packed_to_iceberg {
    pub use ::packed_to_iceberg::*;
}

pub mod snapshot_reader {
    pub use ::packed_to_iceberg::snapshot_reader::*;
}
```

于是旧路仍通：

```rust
use native_br::packed_to_iceberg::PackedExportContext;
use native_br::snapshot_reader::SnapshotKvScanner;
```

而新路亦已可直用：

```rust
use packed_to_iceberg::{ExportTableTarget, PackedExportContext};
use packed_to_iceberg::snapshot_reader::{
    SnapshotKvScanner,
    new_default_snapshot_read_ctx,
};
```

这一步的意思很朴素：
**先把“住处”改正，而不强逼所有旧 caller 同日迁徙。**
待后续下游都愿直依 `packed_to_iceberg` 时，再议是否除去此层转发，不迟。

---

## 小小教习：何谓“真独立”，何谓“假迁出”

且试一念：
若只是把旧测试整块搬去新 crate，而测试中仍借 `native_br::archive::get_packed_backup_meta_by_object_key`，
则表面虽曰“迁出”，骨子里仍回头牵 `native_br`。
如是，则边界不净，亦易致环依之忧。

正法乃是：
在新 crate 的 `tests.rs` 内，置一枚极小 helper，
直接由 DFS 按 exact object key 取 bytes，再本地 decode `PackedBackup` proto。

其意可约为：

```rust
fn get_packed_backup_meta_by_object_key(
    dfs: &dyn Dfs,
    object_key: &str,
) -> kvengine::dfs::Result<PackedBackup> {
    let data = dfs.get_runtime().block_on(dfs.get_object(
        object_key.to_owned(),
        object_key.to_owned(),
        GetObjectOptions::default(),
    ))?;
    let mut packed_backup = PackedBackup::default();
    packed_backup.merge_from_bytes(&data)?;
    Ok(packed_backup)
}
```

如此一来，测试所教的仍是“如何从 exact object key 载入 packed meta”，
而非“如何偷偷借 `native_br` 旧宅中的一件器具”。
此便是迁出之后应守的气骨。

---

## 后来 commit 者所当知

若后人将此轮代码收入正式 commit，可先看四处：

1. `Cargo.toml`
   - workspace members 已添 `components/packed_to_iceberg`
   - workspace dependencies 已添 `packed_to_iceberg`

2. `components/packed_to_iceberg/Cargo.toml`
   - 新 crate 之依赖皆在此

3. `components/native_br/src/lib.rs`
   - 有兼容旧路径之转发层

4. `components/native_br/src/`
   - 原 `packed_to_iceberg.rs` 与 `snapshot_reader.rs` 已删

若欲写 commit message，可把义旨写成三点：

- extract packed-to-iceberg code from native_br into standalone crate
- split the monolithic packed_to_iceberg module by responsibility
- keep native_br reexports as a compatibility bridge

---

## 此轮不欲多动者

今轮虽大搬家，却刻意不做两事：

### 一、不急改下游 import
`check_table` 与 `cse-ctl` 仍可经 `native_br` 旧路径取用。
这是为了把“搬家”与“全域 caller 迁徙”分成两轮；
前者先求安全落地，后者再议逐步消债。

### 二、不再于同轮重画更大抽象
譬如把 `snapshot_reader` 再细拆为多级 module，
或把 `types.rs` 中公开方法再分层收束，
皆可为后话。
今轮之要务，只是使 crate 边界与文件职责先端正。

---

## 后之最小一步

后续若再进一小步，我以为可择其一：

1. **渐迁下游 caller 直依 `packed_to_iceberg`**
   - 使兼容转发层终可削去。

2. **再细理 `types.rs`**
   - 若其公开 surface 复渐肥，可将“纯数据类型”与“高层便利方法”再析为二。

3. **补一篇 maintainer note 于新 crate**
   - 专说 snapshot/export/iceberg 三层边界，免后人再并回一巨篇。

然此皆可后图。
今轮之功，只在一句：

> 使 packed backup 到 Iceberg 这一条 library seam，自 `native_br` 旧宅中自立门户，且其门内诸室，各得其所。
