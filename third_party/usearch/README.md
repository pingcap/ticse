# USearch local search-configuration patch

Sources: crates.io `usearch` 2.15.3, SHA-256
`a34040838dcba06e4e21437f383975a0e3d6631ddbd54efd29490b444c693238`,
upstream revision `9bc9936f6b3dc9c9bd5d70bfd887fb18e20795eb`.
The original SIMD and fp16 features and serialized index format are retained.
No build-time network fetch or additional native toolchain is introduced.

Local changes (port these when refreshing the upstream sources):

- `include/usearch/index_dense.hpp`: add f32 search overloads taking a call-local
  expansion, forwarded to `index_search_config_t`. Existing overloads keep their
  default behavior. Thread contexts, casting buffers and search-result ownership
  use the original context-pool locks. If all contexts are busy, callers yield
  until a search returns one, instead of accessing an empty pool.
- `rust/lib.rs`, `rust/lib.hpp`, `rust/lib.cpp`: expose synchronous
  `search_with_expansion` and `filtered_search_with_expansion` for f32 query inputs.
  The index's stored scalar type can still be F32, F16, BF16 or I8. Neither method
  writes `config_.expansion_search` or calls `change_expansion_search`.
- `build.rs`: correct the header dependency paths, so native changes rebuild.
- `rust/lib.rs`: add deterministic recall/traversal regression coverage.

Only immutable, fully built indexes are shared by kvengine. The existing upstream
mutation APIs are not made safe to use concurrently by this patch. In particular,
never call `change_expansion_search` on a shared index.

Licenses and upstream submodule revisions are recorded in
`third_party/sources.json` and `ThirdPartyNotices.txt`.
