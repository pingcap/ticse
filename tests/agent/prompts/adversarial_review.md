You are reviewing a scan suspect from a TiKV cloud-storage-engine repository.

Suspect: {suspect_info}

Code context ({context_lines} lines around suspect):
```rust
{code_snippet}
```

Analyze this code for real bugs. Focus on:
- Concurrency safety (races, missing locks, atomic ordering)
- Crash consistency (partial writes, missing fsync, torn state)
- Boundary conditions (off-by-one, overflow, empty collections)
- State machine correctness (invalid transitions, lost events)
- Error handling (ignored errors, wrong recovery, panic paths)

For each finding, output a JSON array. Each element must have:
- `id`: short identifier like "F1", "F2", etc.
- `category`: one of "concurrency", "crash_consistency", "boundary", "state_machine", "error_handling", "other"
- `severity`: one of "critical", "high", "medium", "low"
- `location`: "file:line" pointing to the specific code
- `title`: one-line summary
- `reasoning`: 2-3 sentences explaining why this is a bug
- `is_bug`: true or false

If there are no findings, return an empty array `[]`.

Output format (strict JSON only, no markdown fences):
```
[
  {
    "id": "F1",
    "category": "concurrency",
    "severity": "high",
    "location": "components/rfengine/src/worker.rs:142",
    "title": "Race between flush and compaction",
    "reasoning": "The flush path reads ...",
    "is_bug": true
  }
]
```
