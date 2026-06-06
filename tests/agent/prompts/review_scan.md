You are reviewing a scan suspect from a TiKV cloud-storage-engine repository.

Suspect: {suspect_info}

Code context ({context_lines} lines around suspect):
```rust
{code_snippet}
```

Known false positives:
{known_false_positives}

Decide if this suspect is a real bug worth writing a reproduction test for.
Consider: concurrency safety, crash consistency, boundary conditions, state machine correctness.
Reject if the code is actually safe, already guarded, or matches a known false positive.

Output exactly three lines:
Verdict: accept OR reject
Confidence: high OR medium OR low
Reasoning: one sentence explaining why
