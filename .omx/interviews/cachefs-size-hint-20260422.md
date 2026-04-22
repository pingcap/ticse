# Interview transcript: CacheFs size-hint separate interface
Date: 2026-04-22
Profile: `--quick` (5-round cap)
Result: converged at ambiguity ~10%, scope locked

## Round 1 — Constraint / Correctness
**Q**: For quota reservation precision, must we reserve the exact full S3
object size, or is tight-but-not-exact acceptable? The caller's only cheap
source (`FileMeta.meta_offset`) is the meta-section start offset, which
under-counts by KB-scale meta+footer.

**A**: (b) tight-but-not-exact is fine. Under-count negligible vs GB budget.

## Round 2 — Scope
**Q**: Three approaches to pass size down without changing `read_file`
signature:
- (a) add `known_size: Option<u64>` param to trait → 20+ impls / 20+ callers
- (b) `CacheFs`-only inherent method → blocked by `Arc<dyn Dfs>` in SnapCtx
- (c) add `Options::size_hint` field → touch Options + cop sites

**A**: "memory quota 是在 read_file 内部分配的？" [clarification] —
user re-framed the question as understanding the call chain, then settled
on option (b) path.

## Round 3 — Feasibility of (b)
**Investigation**: `server.rs:69` stores `Arc<CacheFs>` concretely, but
`server.rs:97` upcasts to `Arc<dyn Dfs>` when building `SnapCtx`. Engine's
`shard.rs:537` receives `&dyn Dfs`, cannot call CacheFs-specific method.

Showed three variants:
- b.1: change `SnapCtx::dfs` type (blast high)
- b.2: `as_any` downcast at call site (ugly)
- b.3: parallel `cache_fs` field on SnapCtx (semi-ugly)

## Round 4 — Cross-branch generalization (user-initiated)
User raised: "we'll replace dedicated with cloud-engine. Is there a
unified solution for both branches' evict-but-held problem?"

**Investigation** (via cse-explorer agent):
- Cloud-engine deleted CacheFs
- Has IA `LocalSegmentMap` (no quota — gap) and BlockCache (quota via `cf6b0eaf3e`)
- Heap profile from customer shows 34.96 GB accumulated at
  `<S3Fs as Dfs>::read_file {{closure}}` parented by `IaManagerCore::read_segment`
- Confirmed: same allocation-site pattern as dedicated, different cache holder

**Conclusion**: unified pattern is `Bytes::from_owner(Guarded{...})` +
slice inheritance. Can be expressed as a cross-branch `QuotaGuardedDfs`
Dfs-layer wrap. Current PR's CacheFs is already this pattern's instance.
Helper extraction deferred to follow-up PR.

## Round 5 — RocksDB analogy + DIY alternative (user-raised)
User cited RocksDB `strict_capacity_limit=true` as reference.

**Analysis**: PR #5006's MemoryQuota + `Bytes::from_owner` is mechanically
isomorphic to RocksDB strict mode. Implementation locus differs
(cache-internal vs Bytes-owner-external). DIY cache is overkill (moka /
quick_cache are battle-tested); `strict_capacity_limit` toggle is a
`QUOTA_WAIT_BUDGET=0` config knob on our existing design.

## Round 6 — Workaround preference (user-raised)
User asked for simplest workaround. Proposed 4 tiers:
- tier 0: config tight cap (perf-hurt)
- tier 1: weigher over-count (perf-hurt)
- tier 2: periodic invalidate (perf-hurt + perf-instability)
- tier 3: disable CacheFs (perf-destroy)

User rejected all: "不行，我要性能不受明显影响".

**Conclusion**: PR #5006 IS the minimum perf-preserving solution.

## Round 7 — Final interface decision
User: "size_hint 需要单独一个接口。不要改动原来的 read_file".

Presented:
- Option A: new `Dfs::read_file_hinted(fid, size, opts)` trait method with
  default impl that delegates
- Option D: CacheFs-only `prime_size` side channel (no trait change)

**User picked A**.

## Final scope lock
- Add `read_file_hinted` trait method with default delegation
- Override in `CacheFs` only
- Migrate 4 cop-path call sites (`shard.rs:543` + `prepare.rs:408/416/720`)
- Add `FileMeta::size_hint_for_download()` helper
- Keep PR #5006's backoff / error / metrics untouched
- HEAD fallback retained in default path

Non-goals explicit:
- No cloud-engine work
- No BlockCache work
- No helper extraction in this PR

