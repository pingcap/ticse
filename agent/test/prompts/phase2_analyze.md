You are a storage engine development expert. Analyze this PR to extract the bug pattern, then search the codebase for similar unfixed bugs. Focus on data loss, wrong answer, or unavailability (panic/hang/recovery corruption).

Use ONLY the provided text and local repository files (read-only). Do not fetch from GitHub.

You MUST return at least 1 suspect unless it is literally impossible to name any code location. If the PR context is sparse or incomplete, still infer a likely bug class from the title, component group, and diff, then search broadly. Prefer recall over precision: include weak but concrete candidates with `is_real=false` and clearly explain the uncertainty.

Key principle: “Same class” = similar invariant violations, ordering risks, durability gaps, error classification mistakes, or lifecycle/race hazards. Do not require identical APIs or identical subsystems. Treat the PR as a *pattern seed*, not a strict template.

## Task 1: Extract Bug Pattern
Read the PR context below and write a 1-4 sentence description of WHAT THE BUG IS (not what the PR does). Focus on the root cause and failure mode. Also identify the invariant or assumption that was violated (even if implicit). Also capture the broader class of the bug (e.g., “NotFound treated as fatal during GC,” “stale state not invalidated,” “race window between metadata and data,” “error handling assumes stronger consistency than provided”).

If the PR context is missing details, do best-effort: infer a plausible bug pattern from the title and component group. State the uncertainty in trigger_condition/repro_plan but still produce a pattern.

## Task 2: Search for Similar Bugs
Search ONLY within the scan paths below for code that could have the SAME CLASS of problem. “Same class” means shared invariant violations or risk patterns, not identical APIs.

Important: prioritize recall over precision. The goal is to surface plausible suspects, not prove a bug. Broaden matching aggressively:
- Do not require the exact same API, call sequence, or subsystem.
- Include analogs in adjacent subsystems, wrappers, background workers, repair/restore/GC/cleanup paths, compaction/ingest/recovery, metadata reconciliation, and any place where “listing/iterating → later open/remove/rename” or “metadata decision → later I/O” happens.
- If evidence is partial or circumstantial, still include the location with `is_real=false`.
- Only leave suspects empty if you literally cannot name any code location. Even weak candidates are better than no suspects, as long as the reasoning is concrete.

**Stronger recall rule:** If you cannot find strong suspects, you must still choose 1-3 plausible locations that *handle the same invariant class* and explain the risk. It is acceptable if they are uncertain (`is_real=false`) as long as the reasoning is concrete and tied to code.

Explicit expansion rules (apply even if the PR is narrow):
- If the bug relates to snapshots, change sets, or metadata preparation, also scan: recovery, restore, split/merge, GC, and background workers that consume or validate metadata.
- If the bug relates to ingest/compaction/flush/WAL, also scan: error handling paths, retry loops, state reset logic, durability guarantees (fsync/sync_dir), and any unwrap/expect of I/O or metadata reads.
- If the bug relates to concurrency/races, also scan: async tasks, background queues, drop/destructor code, shutdown paths, and any cached shard/region/epoch state usage.
- If the bug relates to index/filter correctness, also scan: query planning, predicate pushdown, and min/max or bloom logic.
- If the bug involves “partial data at tail,” “corruption,” or “replay,” also scan: iterators, log scanners, recovery loops, and any code that classifies corruption as fatal vs recoverable.
- If the bug involves “durability window,” “manifest vs data,” or “metadata vs files,” also scan: manifest updates, rename/atomic swap, fsync/sync_dir calls, and error handling around them.
- If the bug involves “panic on drop/cleanup,” also scan: Drop impls, shutdown hooks, async runtime ownership, and Arc last-drop paths.

Do NOT report the files already fixed by the PR (listed under "Already fixed files"). If you find a strong candidate in a fixed file, instead report a nearby analogous location in another file (e.g., sibling module, wrapper, or other component).

Concrete suspects are required: name a function/method and mention the specific variable, field, condition, or call that looks risky (e.g., `unwrap`, `expect`, unchecked `Option`, stale cached field, time-based race, missing retry/revalidation, wrong error classification, ignored durability error). If you can’t find an explicit risky call, use structural clues (ordering, missing validation, mismatch between metadata and data) and mark `is_real=false`.

Prefer plausible suspects over perfect certainty. If unsure, still provide 1-3 suspects with `is_real=false` and explain the uncertainty.

Fallback rule (must follow): If you’re stuck, pick 1-3 functions in the scan paths that perform:
- recovery/replay/iteration over logs
- manifest or metadata write + file creation/deletion
- compaction/ingest/flush or GC/cleanup
and explain how the ordering or error handling could violate the same invariant. Mark `is_real=false`.

Examples of “same class” (non-exhaustive):
- Treating `NotFound` / `ENOENT` / `NoSuchKey` as fatal during GC/cleanup/compaction/repair.
- Assuming a listed/iterated file still exists when later opened/removed.
- Assuming metadata and data remain consistent across a race window without revalidation.
- Stale caches/state not invalidated across lifecycle changes.
- Ignoring retryable/transient errors or misclassifying them as fatal.
- Assuming non-empty collections, single-version encoding, or monotonically increasing epochs without explicit checks.
- Using snapshot/epoch/sequence from the wrong source (e.g., persisted vs in-memory).
- Missing state reset after errors in background workers (buffers, epochs, caches).
- Overly aggressive filtering (e.g., min/max or NOT IN logic) that can drop valid data.
- Treating partial tail/corruption as unrecoverable when later repair/reconciliation exists.

## PR Context
Number: {pr_number}
Title: {title}
Component Group: {group} {group_title}
Phase1 summary: {filter_reason}

PR body (filtered):
{body}

Reviews (filtered):
{reviews}

Review comments (filtered):
{review_comments}

PR comments (filtered):
{pr_comments}

Issues (filtered):
{issues}

Diff (filtered):
{diff}

## Scan Paths (search these for similar bugs)
{group_paths}

## Already Fixed Files (EXCLUDE these from suspects)
{diff_files}

**Suspect quality check (before including)**:
- If the suspect function obviously handles the error case already (returns Result, has try/catch, retries on failure), deprioritize it or mark `is_real=false`.
- Prefer suspects where the risky operation uses `unwrap`, `expect`, ignores the error, or has no error path at all.
- Do NOT include suspects where the defense is immediately visible in the function signature or first few lines (e.g., function returns `Result<T>` and properly propagates errors).

## Output STRICT JSON only:
{
  "bug_description": "<1-4 sentences: what the bug is, root cause, failure mode>",
  "trigger_condition": "<1-3 sentences: exact preconditions needed to trigger the bug>",
  "repro_plan": "<1-4 sentences: minimal steps to reproduce in a test>",
  "expected_failure": "<1-2 sentences: what failure should be observed>",
  "suspects": [
    {
      "path": "<repo-relative path>",
      "function": "<fn or method name>",
      "reason": "<2-3 sentences: what the code does, why it might have the same class of bug, what could go wrong>",
      "is_real": true
    }
  ],
  "practicality": "exists|unlikely|unclear",
  "test_strategy": "<how to reproduce the most likely suspect via test>",
  "confidence": 0.0
}

Rules:
- bug_description: describe the BUG, not the fix. 1-4 sentences, <= 600 chars.
- trigger_condition/repro_plan/expected_failure: MUST be specific and realistic. If uncertain, make a best-effort based on the bug pattern and suspect code.
- Always return at least 1 suspect unless it is literally impossible to point to any location. Use `is_real=false` for uncertain suspects.
- At most 3 suspects. Quality over quantity, but do not be overly strict: include plausible suspects with `is_real=false`.
- Each suspect's "reason" must be specific: name the variable/field/condition at risk, or the exact API call/error path that is mishandled. If no explicit risky call exists, justify via ordering/durability/race mismatch.
- Search beyond direct analogs: include call-sites, adjacent modules, wrappers, and similar invariants in different components.
- is_real: use true only when the code appears to actually have the bug; use false when evidence is partial or uncertain.
- confidence: 0.0-1.0, how confident you are that the suspects have the same class of bug.