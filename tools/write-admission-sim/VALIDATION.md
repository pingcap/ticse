# Local simulator validation — 2026-09-14

Base: PR #6297, `codex/adaptive-write-admission-202603`,
`be6e53b63bd68f8df2920e6aff8e254f6bd8fb62`.

Compiled controller SHA-256:
`4ca15d963c38457ced39fdb9da2f4660ee24f6c814e04ce3c929daee98a5feca`.

Compiled simulator SHA-256:
`37b548156aabd00ebe93c8e10fc2a227bf23057ccd41c56d533138f2ff3aa9a4`.

## Checks

- `make test format clippy`: passed, 28 tests, no warnings. Includes 19 tests
  compiled directly from the production controller and 9 simulator tests.
- Release binary: six example configurations × Off/DryRun/Auto = 18 runs.
  All completed request drain and the configured post-drain observation window.
- Off/DryRun lifecycle counts and phase latency data were exactly identical in
  all six comparisons, including direct feedback overrides.
- HTML reports: embedded JSON parsed and every mode/tenant selector rendered
  in a lightweight DOM smoke test. This is not a browser visual-layout test.

| Example | Observed Auto feedback |
| --- | --- |
| baseline | Bootstrap → Open; no pressure-driven budget change |
| wal-bottleneck | WAL-triggered regulation; healthy probing/recovery |
| apply-bottleneck | Apply-triggered regulation; healthy probing/recovery |
| lsm-pressure | Two LSM-driven adjustments on separate source epochs; recovery after slow sampling |
| batching-only | Raw WAL age rises with intentional 50 ms waits; no WAL-driven regulation |
| feedback-script | WAL/Apply/LSM feedback, stale-source Bootstrap, and memory gate covered |

Reports can be regenerated with the README commands; generated HTML/JSON stays
under the ignored `target/<example>/` directory, not in the feature PR.

## Interpretation limits

The baseline model exhibits higher small-tenant tail latency under shared-path
interference while pressure stays below admission thresholds. After warmup,
Off/Auto phase results are identical. This is a useful negative control, not a
claim that the model reproduces Cursor's real cluster experiment exactly.

The first three seconds include the real controller's initial Bootstrap. Auto
may suppress open-loop arrivals while probing during that period; this is
reported, not removed from aggregate counts. Use the separate post-warmup
windows for steady-state comparisons, and always inspect completion rate,
suppression, rejection and unfinished work alongside successful-request P99.

These are simulator correctness and behavior checks, not physical IO/CPU
calibration, SKU validation or acceptance of production tenant isolation.
