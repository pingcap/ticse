# kvenginepb

- Read and edit the schemas in [changeset.proto](src/changeset.proto) and [fts.proto](src/fts.proto). Run `cargo build -p kvenginepb` to regenerate `src/changeset.rs` and `src/fts.rs` with [build.rs](build.rs). Never edit those generated files by hand.
- Prefer explicit struct literals so adding a field produces a compile error at construction sites. Initialize `unknown_fields` and `cached_size` with `Default::default()`.
- Access scalar fields directly. For nested messages, use `get_*` and `mut_*` accessors to handle optional values, for example `layout.mut_meta().offset = 123`.
