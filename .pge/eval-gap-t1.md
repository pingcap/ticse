# Eval: gap-t1 — Cluster Lifecycle

## Verdict: PASS

## Checklist

| Criterion | Status | Notes |
|-----------|--------|-------|
| managed_cluster.go exists | ✅ | `tests/chaos/managed_cluster.go` exists and is loadable |
| ManagedCluster struct fields | ✅ | Has pdBin, tikvBin, tidbBin, minioBin, mcBin, dataDir, individual port fields (pdPort, tidbPort, minioPort, tikvPorts), processes, *Cluster |
| Start() correct order | ✅ | MinIO → PD → TiKV×N → TiDB → configure2F1A (verified via code review of Start() body) |
| Stop() reverse kill + cleanup | ✅ | Iterates processes slice backwards sending SIGKILL, then removes dataDir |
| Ports via freePort() | ✅ | All ports (minioPort, pdPort, pdPeerPort, tidbPort, tidbStatusPort, tikvPorts, tikvStatusPorts) allocated via freePort() |
| 2F1A configuration | ✅ | POST `/pd/api/v1/config/schedule` `{"enable-witness":"true"}` + POST `/pd/api/v1/config/rule` with `is_witness: true, count: 1` + waits for witness peers on all regions |
| No hardcoded path constants | ✅ | No tikvConfDir, tikvDataBase, tikvBasePort constants exist in `tikv_args.go` |
| GetStoreArgsFromProc from /proc | ✅ | Reads `/proc/<PID>/cmdline`, splits on NUL separator, returns args[1:] |
| FindTiKVPids unchanged | ✅ | Still uses `ps aux` + address matching, same logic |
| --managed flag | ✅ | `flag.Bool("managed", false, ...)` declared and checked |
| --pd-bin, --tidb-bin, --minio-bin, --mc-bin flags | ✅ | All four declared with `flag.String` |
| managed mode: validate → start → run → defer Stop() | ✅ | Validates binary paths exist → calls mc.Start() → runWorkloads() → defer mc.Stop() |
| attach mode preserved | ✅ | Default path (--managed=false) uses original attach mode logic unchanged |
| Environment errors → os.Exit(2) | ✅ | Binary not found, cluster unreachable, unknown workload/nemesis → Exit(2) (7 occurrences verified) |
| Invariant failures → os.Exit(1) | ✅ | Final check summary.Failed > 0 → Exit(1) |
| log.Fatalf replaced | ✅ | Zero occurrences of log.Fatalf/log.Fatal/log.Fatalln in the entire `tests/chaos/` directory |
| go build passes | ✅ | `go build -o /dev/null .` exits cleanly |
| gofmt -s passes | ✅ | `gofmt -s -d *.go` produces no output; `gofmt -e -l *.go` produces no output |
| go vet passes | ✅ | `go vet ./...` exits cleanly with no warnings |
| Reasonable comments | ✅ | Public types, methods, and complex logic have clear doc comments (Start, Stop, configure2F1A, waitPort, etc.) |
| No unused imports | ✅ | Verified via successful go build and go vet |

## Issues Found

None. All acceptance criteria are fully met.

## Summary

**15/15 criteria fully passed, 0 partial, 0 failed.**