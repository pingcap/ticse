# YATP Simulator Instructions

Before changing files under this directory, read `README.md` completely. It is
the source of truth for the simulator's implemented configuration, usage, and
scheduler-fidelity requirements.

- Verify the current read-pool, YATP queue, and fairness-accounting source paths
  linked from the README before implementing or changing scheduler behavior.
- Update the README together with any user-visible configuration or semantic
  change.
- Prefer production `KeyspaceMetrics` for internal scheduler measurements. Only
  collect simulator-owned metrics when that API does not provide the required
  data, such as whole-task latency and workload lifecycle counters.
- Keep report markup, CSS, and JavaScript in `templates/report.html`; do not
  move the template into Rust source.
- Keep YATP scheduling fairness distinct from resource-control token admission,
  and state explicitly when an experiment combines the two.
