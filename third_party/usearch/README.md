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
  use the context-pool mutex and a condition variable. Excess callers sleep
  until a result returns its context. Empty pools fail promptly; load/view clamp
  saved limits to at least one context, including after a failed load.
- `rust/lib.rs`, `rust/lib.hpp`, `rust/lib.cpp`: expose synchronous
  `search_with_expansion` and `filtered_search_with_expansion` for f32 query inputs.
  The index's stored scalar type can still be F32, F16, BF16 or I8. Neither method
  writes `config_.expansion_search` or calls `change_expansion_search`.
- `build.rs`: correct the header dependency paths, so native changes rebuild.
- `include/usearch/index.hpp`: guard the search radius update when a filtered
  seed and its successors are all rejected and the top-results buffer is empty.
- `rust/lib.rs`: add deterministic recall/traversal regression coverage.
- `fp16/include/fp16/{avx.py,avx2.py,fp16.h}`: remove upstream trailing whitespace only.
- `rust/lib.{rs,hpp,cpp}`: expose the loaded scalar encoding for checking the
  enclosing CSE file's quantization property against the native index header.
- `include/usearch/index_dense.hpp`: size conversion buffers from saved thread
  limits during `load` and `view`. The upstream code used the available-pool size
  after `reset()` had cleared it, causing out-of-bounds writes for quantized f32
  queries. Regression coverage compares concurrent mmap and in-memory searches.
- `include/usearch/index_plugins.hpp`: convert zero-length-magnitude vectors
  to zero I8 components instead of dividing by zero; make scalar I8 cosine
  distance return one for orthogonal pairs and zero/nonzero pairs.

Only immutable, fully built indexes are shared by kvengine. The existing upstream
mutation APIs are not made safe to use concurrently by this patch. In particular,
never call `change_expansion_search` on a shared index.

Licenses and upstream submodule revisions are recorded in
`third_party/sources.json` and `ThirdPartyNotices.txt`.

Run the native regression from the repository root to check both load and view,
all four scalar encodings, rejected predicates, and eight concurrent callers
sharing two scratch contexts. It disables SIMD to let sanitizers inspect the
scalar implementation; kvengine tests also exercise the normal SIMD build.

```sh
g++ -std=c++17 -O1 -g -pthread -fsanitize=address,undefined \
  -fno-omit-frame-pointer -DUSEARCH_USE_SIMSIMD=0 -DUSEARCH_USE_FP16LIB=1 \
  -Ithird_party/usearch/include -Ithird_party/usearch/fp16/include \
  third_party/usearch/tests/search_concurrency.cpp -o /tmp/usearch-search-concurrency
/tmp/usearch-search-concurrency
```

Replace `-fsanitize=address,undefined` with `-fsanitize=thread` to run the same
test under ThreadSanitizer.
