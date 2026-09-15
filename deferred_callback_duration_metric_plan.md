# Deferred Callback Duration Metric Plan

## Goal

Report how long each matched apply callback remains parked in the active-CDC committed-entry pass before the callback is invoked after the pass's coprocessor-host applied-command-batch flush.

The metric measures the interval from the deferral decision in `Applier::handle_apply_result` at `components/rfstore/src/store/apply.rs:1512` to immediately before that callback's invocation in `Applier::handle_raft_committed_entries` at `components/rfstore/src/store/apply.rs:2092`. It must exclude the callback body itself.

## Repository findings

- `Applier::handle_apply_result` finds a matched proposal callback, records its existing write trackers, returns it when the pass-level `defer_callbacks_for_cdc` snapshot is true, and otherwise invokes it immediately (`components/rfstore/src/store/apply.rs:1448`, `components/rfstore/src/store/apply.rs:1498`, `components/rfstore/src/store/apply.rs:1507`).
- `Applier::handle_raft_committed_entries` snapshots CDC observation once per pass, preserves deferred callbacks in applied-entry order, calls `CoprocessorHost::on_flush_applied_cmd_batch`, invokes the deferred callbacks, and only then calls `ApplyContext::finish_for` (`components/rfstore/src/store/apply.rs:1969`, `components/rfstore/src/store/apply.rs:1987`, `components/rfstore/src/store/apply.rs:2039`, `components/rfstore/src/store/apply.rs:2083`, `components/rfstore/src/store/apply.rs:2089`). This is distinct from the separate `ApplyObserver::flush` API at `components/rfstore/src/store/apply.rs:3518`.
- The callback fence ordering is a documented rfstore invariant: `MultiBatch enqueue -> applied response -> commit ts allocation` (`components/rfstore/MAINTAINER_GUIDE.md:526`).
- Apply-thread duration metrics use `LocalHistogram` fields in `ApplyContext`, are initialized from registered histograms, and are flushed every 128 handled units (`components/rfstore/src/store/apply.rs:3465`, `components/rfstore/src/store/apply.rs:3499`, `components/rfstore/src/store/apply.rs:3554`).
- Nearby rfstore duration histograms use `_duration_seconds` names and `exponential_buckets(0.00001, 2.0, 26)` (`components/rfstore/src/store/metrics.rs:177`, `components/rfstore/src/store/metrics.rs:284`).
- The TiKV Details dashboard keeps apply-thread metrics in `RaftProcess()`. Its final row currently contains `Apply Poll Handle Duration` and `Apply Poll Handle Batch Count`, with duration rendered as a per-instance P99 graph in seconds (`metrics/grafana/tikv_details.dashboard.py:2603`).
- Dashboard sources are canonical; generated JSON must not be edited manually. `./scripts/gen-tikv-details-dashboard` formats all dashboard Python, regenerates JSON/checksums, and runs dashboard tests; `./scripts/check-dashboards` verifies every generated checksum (`scripts/gen-tikv-details-dashboard:6`, `scripts/check-dashboards:5`, `metrics/grafana/README.md:6`).
- `test_cdc_callback_policy_uses_pass_snapshot` already proves that callbacks from an observing pass remain ordered after all apply events and that a subsequent non-observing pass invokes callbacks immediately (`components/rfstore/src/store/apply.rs:5058`).
- Failpoint integration tests prove subscribed prewrite, 1PC, and commit responses remain pending until the terminal CDC flush, while an unsubscribed prewrite does not wait (`tests/cloud_engine_failpoints/cases/test_cdc/apply_response_fence.rs:174`, `tests/cloud_engine_failpoints/cases/test_cdc/apply_response_fence.rs:271`, `tests/cloud_engine_failpoints/cases/test_cdc/apply_response_fence.rs:343`, `tests/cloud_engine_failpoints/cases/test_cdc/apply_response_fence.rs:460`).

## Decisions

- **One sample per deferred callback.** A batch with `N` matched deferred callbacks contributes `N` observations. This exposes the delay experienced by each response rather than only aggregate loop cost.
- **Measure waiting time, not callback execution time.** Capture a monotonic `Instant` only when `handle_apply_result` chooses the deferred path; observe its elapsed seconds immediately before the corresponding `invoke_with_response` call. For callbacks later in the ordered drain, the sample intentionally includes time spent invoking earlier callbacks because that time delays the later response.
- **No labels.** The metric covers only the active-CDC deferred path, so a path/type label adds series and judgment without distinguishing another in-scope behavior.
- **Use apply-thread local buffering.** Add a `LocalHistogram` to `ApplyContext`, initialize it from the global histogram, and flush it in `maybe_flush_metrics` with the existing local apply histograms. Do not directly update a global histogram in the per-callback hot loop.
- **Metric contract.** Use Rust symbol `APPLY_CDC_DEFERRED_CALLBACK_DURATION_HISTOGRAM` and Prometheus name `tikv_rfstore_apply_cdc_deferred_callback_duration_seconds`. Description: `Time a matched apply callback spends deferred within an active-CDC committed-entry pass.` Use `exponential_buckets(0.00001, 2.0, 26)` to match nearby apply-duration coverage.
- **Dashboard contract.** Add a dedicated one-panel row at the end of `RaftProcess()`, immediately after the row containing `Apply Poll Handle Duration`. Title it `Apply CDC Deferred Callback Duration`; describe it as `The time matched apply callbacks remain deferred during an active CDC committed-entry pass`; use `UNITS.SECONDS`; query P99 with `expr_histogram_quantile(0.99, "tikv_rfstore_apply_cdc_deferred_callback_duration_seconds", by_labels=["instance"])`; and use legend `{{instance}}-P99`. Do not add the CDC-only metric to the stacked overview write-pipeline composition.
- **Preserve callback semantics.** Do not alter the pass-level CDC snapshot, observer flush position, callback order, `finish_for` order, immediate callback path, stale callback notifications, or `Callback` drop behavior.

## Scope

### In scope

- `components/rfstore/src/store/metrics.rs`: register the histogram.
- `components/rfstore/src/store/apply.rs`: carry the defer timestamp with each returned callback, observe elapsed time before invocation, add/initialize/flush the local histogram, and extend the focused unit test.
- `metrics/grafana/tikv_details.dashboard.py`: add the dedicated P99 duration panel to `RaftProcess()`.
- `metrics/grafana/tests/test_dashboard_contracts.py`: add a generated-dashboard contract test for the panel title, row placement, Prometheus metric, per-instance grouping, and seconds unit.
- `metrics/grafana/tikv_details.json` and `metrics/grafana/tikv_details.json.sha256`: regenerate from the Python source; never edit either file manually.
- Existing failpoint coverage: rerun the CDC apply-response fence cases as adjacent-surface regression verification; change them only if a metric-specific assertion cannot be covered reliably by the unit test.

### Out of scope

- Timing callback body execution.
- Instrumenting immediate, stale-command, router-error, drop-triggered, or non-apply callbacks.
- Adding metric labels, alerts, logs, configuration, dependencies, or dashboard panels outside `RaftProcess()`.
- Changing CDC fence behavior or callback scheduling.
- Updating `components/rfstore/MAINTAINER_GUIDE.md`; this adds observability but does not change its documented architecture or invariant.

## Scenario contract

| Scenario | Binary pass condition | Proof surface | Test target |
|---|---|---|---|
| Happy path: observing pass with two matched callbacks | Both callbacks execute after the apply events in original order, and the local deferred-duration histogram sample count increases by exactly two | Direct `Applier` unit exercise | `components/rfstore/src/store/apply.rs::tests::test_cdc_callback_policy_uses_pass_snapshot` |
| Edge: next pass is not observing | Both callbacks retain immediate-path ordering and the local deferred-duration histogram sample count does not increase | Direct `Applier` unit exercise | Same test, second pass |
| Adjacent regression: CDC flush fence | Subscribed prewrite, 1PC, and commit callbacks remain pending until the flush is released; unsubscribed prewrite completes while the flush remains paused | In-process cluster with failpoints and real KV client calls | `tests/cloud_engine_failpoints/cases/test_cdc/apply_response_fence.rs` existing tests |
| Metric publication | After explicitly flushing the local histogram in the unit test, the registered histogram's global sample count contains at least the deferred observations contributed by the test context | Prometheus histogram API | Focused apply unit test |
| Dashboard contract | Generated TiKV Details JSON contains `Apply CDC Deferred Callback Duration` under `Raft Process`, and its target queries the new histogram at P99 grouped by instance with a seconds axis | Generated dashboard JSON | `metrics/grafana/tests/test_dashboard_contracts.py` |

## Execution plan

- [ ] 1. Add a failing metric-observation assertion to the existing CDC callback-policy unit test
  - **Files:** `components/rfstore/src/store/apply.rs`.
  - Before changing production paths, record `ctx.cdc_deferred_callback_duration.get_sample_count()` around the existing observing and non-observing passes, and record the global histogram count before any local samples are flushed. The initial compile failure for the absent field/metric is the RED proof.
  - After implementation, assert the observing pass adds exactly two local samples and the non-observing pass adds zero. Keep the existing event-order assertions unchanged.
  - Explicitly flush the local histogram at the end of the test, then assert the global histogram count increased by at least the two samples produced by this local context; use the local count for exact path attribution because the global registry is process-wide.
  - **Acceptance:** the test fails before implementation because the metric surface is absent, then passes with exact local sample-count deltas and unchanged callback ordering.
  - **Commit:** none unless the user separately requests commits.

- [ ] 2. Register the deferred callback duration histogram
  - **Files:** `components/rfstore/src/store/metrics.rs`.
  - Add `APPLY_CDC_DEFERRED_CALLBACK_DURATION_HISTOGRAM` beside `APPLY_POLL_DURATION_HISTOGRAM` using the exact symbol, Prometheus name, description, and buckets in Decisions.
  - Do not add labels or a new dependency.
  - **Acceptance:** metric registration compiles, has seconds as its unit, and cannot collide with an existing registered name.
  - **Commit:** none unless the user separately requests commits.

- [ ] 3. Carry and observe each callback's defer start time
  - **Files:** `components/rfstore/src/store/apply.rs`.
  - Introduce a private `DeferredCallback` value with `callback: Callback`, `response: RaftCmdResponse`, and `deferred_at: Instant`; change `handle_apply_result` from `Option<(Callback, RaftCmdResponse)>` to `Option<DeferredCallback>`, propagate that type through `handle_raft_entry_normal` and `handle_raft_entry_conf_change`, and use `Vec<DeferredCallback>` for `deferred_cbs` (`components/rfstore/src/store/apply.rs:1452`, `components/rfstore/src/store/apply.rs:1564`, `components/rfstore/src/store/apply.rs:1715`, `components/rfstore/src/store/apply.rs:1987`).
  - Construct it only inside the `defer_callbacks_for_cdc` branch, with a fresh `Instant::now()` captured immediately before returning from `handle_apply_result`; do not reuse the tracker timestamp captured at `components/rfstore/src/store/apply.rs:1508` because it precedes tracker observation and represents a different concern.
  - In the terminal drain, observe `deferred_at.saturating_elapsed_secs()` on `ctx.cdc_deferred_callback_duration` immediately before invoking that callback. Then invoke it and preserve the existing loop order and subsequent `ctx.finish_for(self, results)` call.
  - Do not use a Prometheus timer guard whose `Drop` could report on an unintended unwind/drop path.
  - **Acceptance:** every returned deferred callback produces one sample; immediate and stale callbacks produce none; callback body duration is excluded.
  - **Commit:** none unless the user separately requests commits.

- [ ] 4. Wire the local histogram into `ApplyContext`
  - **Files:** `components/rfstore/src/store/apply.rs`.
  - Import `APPLY_CDC_DEFERRED_CALLBACK_DURATION_HISTOGRAM`, add a private `cdc_deferred_callback_duration: LocalHistogram` field, initialize it with `.local()` in `ApplyContext::new`, and flush it in the same `maybe_flush_metrics` branch as `apply_wait`, `apply_time`, `fut_handle_batch_count`, and `future_exec_dur` (`components/rfstore/src/store/apply.rs:3465`, `components/rfstore/src/store/apply.rs:3485`, `components/rfstore/src/store/apply.rs:3554`). `test_util::new_test_apply_ctx` already delegates to `ApplyContext::new`, so no test-only constructor change is needed.
  - **Acceptance:** production observations become visible in the registered global histogram no later than the existing 128-unit local-metric flush boundary, with no global histogram lock on each callback.
  - **Commit:** none unless the user separately requests commits.

- [ ] 5. Add the metric to the TiKV Details Grafana dashboard using test-first generation
  - **Files:** `metrics/grafana/tests/test_dashboard_contracts.py`, `metrics/grafana/tikv_details.dashboard.py`, generated `metrics/grafana/tikv_details.json`, and generated `metrics/grafana/tikv_details.json.sha256`.
  - Before changing the dashboard source, add `DashboardContractsTest.test_apply_cdc_deferred_callback_duration_panel` using `load_dashboard`, `find_row`, `find_graph_panel`, and `target_expressions`. Require row `Raft Process`, panel `Apply CDC Deferred Callback Duration`, one target expression containing `tikv_rfstore_apply_cdc_deferred_callback_duration_seconds_bucket`, grouping by `instance` and `le`, and a left Y-axis formatted as seconds. Run the canonical generator and preserve the failing missing-panel assertion as RED evidence.
  - Add the dedicated `graph_panel` row at the end of `RaftProcess()` using the exact title, description, Y-axis, expression helper arguments, and legend in Decisions. Do not modify `Duration()`, shared helpers, template variables, or unrelated panels.
  - Run `./scripts/gen-tikv-details-dashboard` from the repository root. It must format the Python sources, regenerate all dashboards, update checksums, and run `python -m unittest discover -s /metrics/grafana/tests` successfully inside its container.
  - Retain only intended tracked changes. The expected generated tracked changes are `metrics/grafana/tikv_details.json` and `metrics/grafana/tikv_details.json.sha256`; serverless JSON/checksum outputs are ignored local artifacts and must not be committed. If the generator changes another tracked dashboard artifact, inspect it and keep it only when it is a deterministic consequence of the source change.
  - Run `./scripts/check-dashboards` and require `Dashboards check passed.`
  - **Acceptance:** the new contract test is RED before the source edit and GREEN after generation; generated JSON contains exactly one panel with the specified title and query; all dashboard tests and checksum validation pass.
  - **Commit:** none unless the user separately requests commits.

- [ ] 6. Run targeted RED/GREEN and adjacent-regression validation serially
  - **RED:** run `cargo test -p rfstore --lib test_cdc_callback_policy_uses_pass_snapshot -- --nocapture` after adding the assertion and before production changes; preserve the compile/assertion failure output.
  - **GREEN:** rerun the same command after implementation and require exit code 0 with the named test executed.
  - **Failpoint surface:** run each existing apply-response fence case through the repository's failpoint integration target, serially, using `cargo test --package tests --test cloud_engine_failpoints --features testexport,failpoints <test_name> -- --nocapture` with each exact discovered test-name fragment: `test_cdc_apply_response_fence_prewrite`, `test_cdc_apply_response_fence_one_pc`, `test_cdc_apply_response_fence_no_subscription`, `test_cdc_apply_response_fence_failed_prewrite`, and `test_cdc_apply_response_fence_commit`. Do not broaden to the full workspace.
  - **Quality gates:** run `make format`, then `make clippy`; do not run Cargo commands concurrently.
  - **Acceptance:** focused unit test and all five fence scenarios pass; formatting is unchanged after `make format`; clippy exits 0 with no warnings.
  - **Commit:** none unless the user separately requests commits.

## Final verification wave

- [ ] F1. Scope and ordering audit
  - Inspect the diff and confirm the only runtime behavioral addition is timestamp capture and histogram observation on the deferred path, while the only monitoring-surface addition is the specified `Raft Process` panel and its generated artifacts. Confirm `CoprocessorHost::on_flush_applied_cmd_batch` still precedes callbacks and `finish_for` still follows them.

- [ ] F2. Metric contract audit
  - Gather Prometheus metric families in the focused test or a minimal rfstore test driver and confirm `tikv_rfstore_apply_cdc_deferred_callback_duration_seconds` exports `_bucket`, `_sum`, and `_count`; `_count` contains the observations flushed by the deferred-callback test context.

- [ ] F3. Dashboard source, generated artifact, and visual audit
  - Confirm the generated `Raft Process` row contains exactly one `Apply CDC Deferred Callback Duration` panel with P99 per-instance PromQL and seconds units; run `./scripts/check-dashboards`; then load `metrics/grafana/tikv_details.json` in a temporary Grafana instance and use Playwright to verify the row expands, the panel renders without browser-console errors, and the title, P99 legend, and seconds axis are visible. Stop and remove the temporary Grafana container afterward.

- [ ] F4. Diagnostics and repository checks
  - Run `lsp_diagnostics` on the changed Rust and Python source/test files and require zero errors or warnings, then require the targeted tests, dashboard generator/tests, checksum check, `make format`, and `make clippy` results recorded in tasks 5 and 6.

- [ ] F5. Worktree and teardown check
  - Stop any test cluster/process started for validation, remove only temporary artifacts created by the implementation run, and verify the final diff does not include unrelated pre-existing files.

## Success criteria

- Every matched callback deferred by an active CDC apply pass contributes exactly one duration sample from the defer point to immediately before its actual invocation.
- Immediate and unrelated callback paths do not contribute samples.
- The metric is exported as `tikv_rfstore_apply_cdc_deferred_callback_duration_seconds` and is flushed through the existing apply-thread local metric mechanism.
- TiKV Details displays the metric as a dedicated P99-per-instance seconds panel under `Raft Process`, with generated JSON and checksum synchronized from the Python source.
- Existing CDC callback ordering and all apply-response fence tests remain green.
- Targeted tests, dashboard generation/tests, checksum validation, diagnostics, formatting, and clippy all pass without warnings.
- No alerts, logs, configuration, dependencies, documentation changes, commits, unrelated dashboard panels, or unrelated code changes are introduced.
