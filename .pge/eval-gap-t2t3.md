# Eval: gap-t2t3 — Set Workload + Nemesis

## Verdict: PASS

## Checklist

| Criterion | Status | Notes |
|-----------|--------|-------|
| `tests/chaos/workload_set.go` exists | ✅ | File present with proper package declaration |
| SetWorkload implements Workload interface (Name + Run) | ✅ | `Name()` returns `"set"`; `Run(ctx, *Cluster, int, CheckReporter) error` matches interface |
| Run uses atomic counter for unique keys | ✅ | `counter.Add(1)` — atomic `sync/atomic.Int64` per-worker |
| Run records confirmed writes to sync.Map | ✅ | `w.written.Store(key, key)` after successful INSERT |
| Run verifies all confirmed writes readable (set_final) | ✅ | `reporter.RecordCheck("set_final", ...)` with `missingCount == 0` check |
| main.go workload switch has "set" case | ✅ | `case "set": workloads = append(workloads, &SetWorkload{pdAddr: cluster.PDAddr})` |
| PauseNemesis struct exists, has Target field | ✅ | `type PauseNemesis struct { Target KillTarget }` |
| PauseNemesis.Name() returns "pause" | ✅ | `func (n *PauseNemesis) Name() string { return "pause" }` |
| PauseNemesis.Inject uses SIGSTOP + sleep + SIGCONT | ✅ | `syscall.Kill(pid, syscall.SIGSTOP)` → sleep → `syscall.Kill(pid, syscall.SIGCONT)` |
| PauseNemesis.Inject waits for store recovery + region consistency | ✅ | `cluster.WaitForStoreUp(..., 60s)` then `cluster.WaitForRegionConsistency(30s)` |
| PartitionNemesis struct exists, has Target field | ✅ | `type PartitionNemesis struct { Target KillTarget }` |
| PartitionNemesis.Name() returns "partition" | ✅ | `func (n *PartitionNemesis) Name() string { return "partition" }` |
| PartitionNemesis.Inject uses iptables rules blocking port | ✅ | `iptables -A INPUT -p tcp --dport <port> -j DROP` + `iptables -A OUTPUT -p tcp --sport <port> -j DROP` |
| iptables rules have defer cleanup | ✅ | `defer func() { iptables -D INPUT ...; iptables -D OUTPUT ... }()` |
| iptables failure gracefully degrades (warning + return nil) | ✅ | First rule fails → fprintf stderr + `return nil`; Second fails → cleanup first + `return nil` |
| Sleep time 10-30s random | ✅ | `time.Duration(10+rand.Intn(21)) * time.Second` → [10, 30] inclusive |
| main.go nemesis switch has "pause" case | ✅ | `case "pause": nemeses = append(nemeses, &PauseNemesis{Target: target})` |
| main.go nemesis switch has "partition" case | ✅ | `case "partition": nemeses = append(nemeses, &PartitionNemesis{Target: target})` |
| `go build` passes | ✅ | Build succeeds with no errors |
| `gofmt -s` passes | ✅ | No formatting diffs (`gofmt -s -d *.go`: empty output) |
| `go vet` passes | ✅ | No vet warnings |
| KillNemesis behavior unchanged | ✅ | `git diff HEAD -- tests/chaos/nemesis.go` shows no diff |

## Summary

**All 20 criteria pass.** The implementation is complete and correct:

- **SetWorkload** follows the same pattern as CounterWorkload (MySQL-based, table creation, concurrent workers, final consistency check). It uses atomic counters for unique keys, records writes to `sync.Map`, and validates all confirmed writes at the end via `reporter.RecordCheck("set_final", ...)`.
- **PauseNemesis** uses `syscall.Kill` with SIGSTOP/SIGCONT to pause and resume a target store, with proper recovery waits.
- **PartitionNemesis** uses iptables rules (`INPUT`/`OUTPUT` DROP on the store's TCP port) to isolate a store, with proper defer-based cleanup and graceful degradation when iptables is unavailable.
- **main.go** correctly integrates both new nemeses and the set workload in their respective switch statements.
- **KillNemesis** is completely unchanged (confirmed via git diff).
- All static analysis checks pass cleanly.

## Issues Found

None.