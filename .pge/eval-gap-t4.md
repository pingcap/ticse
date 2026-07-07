# Eval: gap-t4 — Integration

## Verdict: PASS

## Checklist

| Criterion | Status | Notes |
|-----------|--------|-------|
| `cmd_managed()` exists | ✅ | Defined in `run.sh` at the `cmd_managed` block |
| Checks PD_BIN, TIDB_BIN, MINIO_BIN, MC_BIN | ✅ | Loop over four vars, checks `-z` or `! -x` |
| Missing vars → exit 2 with error | ✅ | Failures set `missing=1` → `exit 2` + prints list of required vars |
| Builds Go binary if missing | ✅ | `[ ! -x "$SCRIPT_DIR/chaos-test" ] && go build -o chaos-test .` |
| Calls `chaos-test --managed` with args | ✅ | Constructs args array with `--managed`, `--pd-bin`, `--tikv-bin`, `--tidb-bin`, `--minio-bin`, `--mc-bin`, etc. |
| `managed` in case dispatch | ✅ | `check|degrade|cascade|cas|workload|all|setup|managed)` |
| `managed` in usage/help | ✅ | Usage header lists `managed` with description; `cmd_managed` also prints env var docs on failure |
| Existing subcommands preserved | ✅ | `check`, `degrade`, `cascade`, `cas`, `workload`, `all`, `setup` all still in case dispatch with their `cmd_*` functions intact |
| Makefile: `chaos-test-managed` target | ✅ | Defined at line 570: `./tests/chaos/run.sh managed` |
| Makefile: in `.PHONY` | ✅ | `.PHONY` line (192) includes `chaos-test chaos-test-managed chaos-check` |
| Existing `chaos-test`/`chaos-check` not modified | ✅ | These targets are entirely new additions (verified via `git diff HEAD`); no existing targets were modified |
| README: managed mode description | ✅ | README.md has "Managed Mode" section with example commands, and a "Managed vs Attach Mode" comparison table |
| README: required env vars listed | ✅ | Environment variables table lists `PD_BIN`, `TIDB_BIN`, `MINIO_BIN`, `MC_BIN` as **Required for managed mode** |
| Exit code: `env -u ... bash run.sh managed; echo $?` → 2 | ✅ | Actual test: exit code is **2**, with all 4 missing var errors printed |

## Issues Found (if any)

None. All acceptance criteria are fully satisfied.