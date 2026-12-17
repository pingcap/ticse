# clara_fts

- Use the same resolved [field layout](src/field_layout.rs) for [schema creation](src/physical_index_schema.rs), value encoding, and query handling. `FIELD_BODY` is a legacy alias. Indexes can have multiple fields.
- Keep field norm encoding compatible with Tantivy when changing BM25 scoring. Check the [compatibility code](src/tantivy_compat) and compare scores with Tantivy.
- Keep library errors explicit with `Result`. Test helpers may use `unwrap()` to fail immediately.
- Preserve existing coverage and add tests for new behavior. For query tests, [`PlainFtsQueryInfo::as_query_info`](src/query/mod.rs) builds a `tipb::FtsQueryInfo`. Use generated `mut_*` accessors for repeated fields.
