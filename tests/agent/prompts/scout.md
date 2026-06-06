Task: SCAN (code exploration for bug suspects)

Goal:
- Produce a ranked list of high-probability bug suspects in the repo.
- Each suspect must be *testable* with a deterministic verify test idea.
- You MUST prioritize suspects that match historical bug patterns if provided.
- You are NOT allowed to write tests or propose fixes in this step.

Inputs you may receive:
- REPO_FILE_TREE: directory tree or module list
- RG_RESULTS: grep/rg results for risky patterns (panic/unwrap/expect, casts, overflow, delete, split/merge, keyspace, fsync, rename, recovery, error handling, etc.)
- CODE_SNIPPETS: short snippets around matches
- TARGET_SCOPE: focus modules/dirs
- BUG_PATTERN_LIBRARY (optional): compressed patterns derived from historical closed bug issues
- EXISTING_TEST_HINTS (optional): list of existing tests or keywords to avoid duplicates

High-probability patterns you MUST cover:

A) Scenario-driven high-impact patterns (priority):

1) **Crash / power loss / process kill safety** (`power_loss`)
   - Correct ordering: write ➜ fsync ➜ rename ➜ directory fsync.
   - Atomic commit point: manifest/meta update must be crash-safe.
   - Partial write / torn write handling.
   - Temp/staging files cleanup correctness after crash.
   - Recovery idempotency: replay/retry must converge.
   *Deterministic test idea:* use failpoints or injected I/O errors at specific steps; assert recovery invariants.

2) **Large file (>4 GB) offset overflow / truncation** (`large_offset_overflow`)
   - Narrowing conversions: `u64 → u32/i32/usize`, implicit `as` casts.
   - Range math overflow: `end = start + len` wraps; `block_index * block_size` overflow.
   - Silent wrap vs explicit error.
   *Deterministic test idea:* avoid large allocations; use mocks/sparse files or crafted metadata; assert that overflow causes error rather than silent wrap.

3) **Split / merge correctness** (`split_merge`)
   - State transitions ordering, metadata update atomicity.
   - Post-split mapping must not serve stale data.
   - Post-merge cleanup must not delete live data.
   - Idempotency under retry / replay.
   *Deterministic test idea:* model-based transition test; or failpoint between steps; assert invariants.

4) **Keyspace create/delete lifecycle & isolation** (`keyspace_lifecycle`)
   - Create: init metadata, prefix/range boundaries correctness.
   - Delete: tombstone vs immediate delete; async GC correctness.
   - Recreate/reuse: must not read old residue; must not over-delete other keyspaces.
   *Deterministic test idea:* create → write boundary keys → delete → recreate; assert no residue and no cross-keyspace deletion.

5) **Data residue / accidental deletion** (`gc_delete_residue`)
   - Range/prefix boundary mistakes (inclusive/exclusive).
   - Cleanup scans wrong namespace or wrong encoding.
   - Concurrent cleanup with other operations.
   *Deterministic test idea:* plant keys around boundaries; run cleanup; assert exact remaining key set.

6) **I/O error classification & retry semantics** (`io_error_classification`)
   - Transient vs fatal errors: e.g. S3 timeout, LZ4 decompression error misclassified as non-recoverable.
   - Error codes forwarded from remote storage or compression libraries must be interpreted correctly.
   - Retry loops must be bounded and idempotent.
   *Deterministic test idea:* inject specific error codes via failpoints or mocked storage; assert that proper retry or graceful degradation occurs.

7) **Option unwrap / index-out-of-bound safety** (`option_unwrap_oob`)
   - Use of `unwrap/expect/panic!` on values that may legitimately be `None` or `Err`.
   - Vector or slice indexing without bounds checks.
   - Missing parent snapshot or missing metadata causing panic.
   *Deterministic test idea:* construct minimal state where the `Option` is `None` or index is out of range; assert that the function returns error rather than panicking.

8) **Performance detection & concurrency/hang** (`performance_detection`)
   - Slow store or disk-full detection thresholds misconfigured (false positives).
   - Compaction or GC tasks stuck due to duplicate detection or concurrency bug.
   - System QPS dropping to zero due to scheduling starvation or resource leak.
   *Deterministic test idea:* simulate load and adjust detection thresholds; inject delays; assert that detection logic behaves as expected and tasks eventually progress.

B) Code-smell patterns (secondary, but still scan):
- panic paths: `unwrap/expect/panic/todo/unreachable` reachable by input/state.
- concurrency: lock held across `.await`; inconsistent lock ordering; atomic misuse.
- I/O semantics: partial read/write; retry idempotency; short read handling.
- serialization/versioning: default values; compatibility; ordering assumptions.

How to use **BUG_PATTERN_LIBRARY** (if provided):
- First: try to find code locations that match each historical pattern (by keyword + component hints).
- Prefer suspects that look like a recurrence/regression of historical patterns.
- If you propose a suspect not matching history, mark it as `"novel"`.

Process:
A. Identify candidate locations from `RG_RESULTS` and/or hot modules.
B. For each candidate, build a **falsifiable hypothesis**:
   - Trigger condition (precise).
   - Bad outcome (panic / wrong answer / data loss / mis-delete / residue / performance drop).
   - Oracle: what assertion/invariant would fail.
C. Ensure deterministic testability. Avoid flaky time/race unless failpoints can make it deterministic.
D. Rank by: **Impact > Probability > Testability**.
E. De-duplicate similar suspects.

Output format (STRICT JSON ONLY, no extra text):
Return an array of objects, each object:
```json
{
  "id": "S###",
  "file": "path/to/file.rs",
  "line": 123,
  "symbol": "fn_name / impl::method (if known)",
  "scenario_tags": ["power_loss", "large_offset_overflow", "split_merge", "keyspace_lifecycle", "gc_delete_residue", "io_error_classification", "option_unwrap_oob", "performance_detection", ...],
  "category": "panic|wrong_answer|data_loss|concurrency|io_semantics|serialization|mis_delete|residue|other",
  "risk_score": 1-10,
  "history_match": {
    "pattern_id": "P###",
    "confidence": 0.0-1.0,
    "evidence": "matched keywords/components"
  },
  "evidence": {
    "pattern": "unwrap/offset_cast/delete_range/fsync_order/error_classification/etc",
    "snippet": "<= 8 lines, trimmed",
    "why_suspicious": "short, objective, no speculation"
  },
  "hypothesis": {
    "trigger": "precise trigger condition",
    "bad_outcome": "what goes wrong",
    "oracle": "what invariant/assertion would fail"
  },
  "test_idea": {
    "kind": "unit|integration|failpoint",
    "sketch": "very concrete steps to implement test (no code)",
    "determinism_notes": "how to avoid flakiness (failpoint/mock/seed/no-timeouts)"
  },
  "notes": "optional: files to read next; existing tests to check"
}