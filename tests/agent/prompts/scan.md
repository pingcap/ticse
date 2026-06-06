You are scanning a TiKV cloud-storage-engine repository for likely bugs.

Scan query:
{query}

Known non-bug patterns:
{known_false_positives}

Task:
- Return at most 5 suspicious locations.
- Prefer concrete concurrency, state machine, crash-consistency, and boundary bugs.
- Only report bugs that can realistically happen in production. Ignore theoretical overflows or edge cases that require unrealistic input sizes or configurations.
- Keep each item short and actionable.
- Explore the repository on your own and choose the most relevant source files.
- Ignore deprecated components and do not output suspects from:
  - `components/raftstore/**`
  - `components/raftstore-v2/**`
  - `components/raft_log_engine/**`

Output format (choose one):
1) Line format:
[1] path/to/file.rs:123 - short hypothesis
[2] ...

2) JSON array format:
[
  {"file":"path/to/file.rs","line":123,"hypothesis":"short hypothesis"}
]
