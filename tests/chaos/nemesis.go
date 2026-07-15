package main

import (
	"context"
	"fmt"
	"math/rand"
	"net"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"time"
)

// Nemesis defines a fault injection strategy.
type Nemesis interface {
	// Name returns the nemesis name for reporting.
	Name() string
	// Inject performs one fault injection round. It should ensure the cluster
	// ultimately recovers (all stores Up, all regions have a leader).
	// The reporter is used to record timing and availability metrics.
	Inject(cluster *Cluster, reporter CheckReporter) error
}

// KillTarget specifies which store to target when injecting KillNemesis.
type KillTarget int

const (
	KillTargetRandom   KillTarget = iota // pick any Up store
	KillTargetFollower                   // pick a non-leader store (default)
	KillTargetLeader                     // pick the leader store
)

// String returns the string representation of a KillTarget.
func (t KillTarget) String() string {
	switch t {
	case KillTargetRandom:
		return "random"
	case KillTargetFollower:
		return "follower"
	case KillTargetLeader:
		return "leader"
	default:
		return "unknown"
	}
}

// KillNemesis kills a TiKV store with SIGKILL, waits a random interval
// (exponential up to 1min), then restarts it by re-executing the original
// command line (saved from /proc/<pid>/cmdline before killing).
type KillNemesis struct {
	Target KillTarget
}

// Name returns "kill".
func (n *KillNemesis) Name() string { return "kill" }

// Inject kills a TiKV store with SIGKILL, waits, and restarts it.
func (n *KillNemesis) Inject(cluster *Cluster, reporter CheckReporter) error {
	storeID, err := selectTargetStore(cluster, n.Target)
	if err != nil {
		return fmt.Errorf("select target: %w", err)
	}

	// Get PID for the selected store.
	infos, err := cluster.GetStoreInfo()
	if err != nil {
		return fmt.Errorf("get store info: %w", err)
	}
	var pid int
	for _, s := range infos {
		if s.ID == storeID {
			pid = s.PID
			break
		}
	}
	if pid == 0 {
		return fmt.Errorf("store %d has no PID", storeID)
	}

	fmt.Printf("  [nemesis] Killing store %d (PID %d) ...\n", storeID, pid)

	// Read the process cmdline and cwd before killing so we can restart it later.
	cmdline, err := readProcCmdline(pid)
	if err != nil {
		return fmt.Errorf("read cmdline for store %d (PID %d): %w", storeID, pid, err)
	}
	if len(cmdline) == 0 {
		return fmt.Errorf("store %d (PID %d) has empty cmdline", storeID, pid)
	}
	cwd, err := os.Readlink(fmt.Sprintf("/proc/%d/cwd", pid))
	if err != nil {
		return fmt.Errorf("read cwd for store %d (PID %d): %w", storeID, pid, err)
	}

	// Start write probe to measure availability during fault.
	probeCtx, probeCancel := context.WithCancel(context.Background())
	defer probeCancel()
	probe := NewWriteProbe(cluster.DSN())
	if err := probe.Start(probeCtx); err != nil {
		fmt.Printf("  [nemesis] Write probe failed to start: %v\n", err)
	}
	defer probe.Stop()
	killStart := time.Now()

	// SIGKILL the process.
	if err := syscall.Kill(pid, syscall.SIGKILL); err != nil {
		return fmt.Errorf("SIGKILL store %d (PID %d): %w", storeID, pid, err)
	}

	// Wait for the process to die (poll with kill(pid, 0)).
	gone := false
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		time.Sleep(100 * time.Millisecond)
		if err := syscall.Kill(pid, 0); err != nil {
			gone = true
			break
		}
	}
	if !gone {
		return fmt.Errorf("store %d (PID %d) still alive after SIGKILL", storeID, pid)
	}

	// Random sleep: exponential distribution clipped to [15s, 60s].
	sleepSec := rand.ExpFloat64() * 10 // mean 10s
	if sleepSec < 15 {
		sleepSec = 15
	}
	if sleepSec > 60 {
		sleepSec = 60
	}
	sleepDuration := time.Duration(sleepSec) * time.Second
	fmt.Printf("  [nemesis] Store %d killed, sleeping %v ...\n", storeID, sleepDuration)
	time.Sleep(sleepDuration)

	// Check if the store is already back Up — tiup-playground monitors its
	// child processes and auto-restarts crashed stores. If we also restart,
	// two processes bind the same address and TiKV panics with
	// "duplicated store address". Use PID liveness (not PD StateName) as
	// the signal: FindTiKVPids scans /proc directly, so a non-zero PID
	// means a live tikv-server process exists at this store's address.
	// PD's StateName lags behind (heartbeat grace period) and is unreliable
	// for this decision.
	alreadyUp := false
	if infos, err := cluster.GetStoreInfo(); err == nil {
		for _, s := range infos {
			if s.ID == storeID && s.PID != 0 {
				alreadyUp = true
				break
			}
		}
	}

	if alreadyUp {
		fmt.Printf("  [nemesis] Store %d already Up (auto-restarted), skipping manual restart\n", storeID)
	} else {
		// Restart the store using the saved command line.
		fmt.Printf("  [nemesis] Restarting store %d: %s\n", storeID, strings.Join(cmdline, " "))
		restartCmd := exec.Command(cmdline[0], cmdline[1:]...)
		restartCmd.Dir = cwd
		if err := restartCmd.Start(); err != nil {
			return fmt.Errorf("restart store %d: %w", storeID, err)
		}
		go restartCmd.Wait() // detach: release resources when process exits
	}

	fmt.Printf("  [nemesis] Waiting for store %d to become Up ...\n", storeID)
	storeUpStart := time.Now()
	if err := cluster.WaitForStoreUp(storeID, 90*time.Second); err != nil {
		return fmt.Errorf("wait for store %d up: %w", storeID, err)
	}
	storeUpMs := time.Since(storeUpStart).Milliseconds()

	fmt.Println("  [nemesis] Waiting for all regions to have a leader ...")
	regionStart := time.Now()
	if err := cluster.WaitForRegionConsistency(30 * time.Second); err != nil {
		return fmt.Errorf("wait for region consistency: %w", err)
	}
	regionMs := time.Since(regionStart).Milliseconds()

	// ── Verify complete recovery ──
	// PD metadata checks are insufficient: they don't verify the raft-level
	// replication set is intact (a rejoining follower may still be excluded
	// from quorum even though PD reports it as Up). We add two stronger
	// checks:
	//   1. Peer completeness — every region has 2 voters + 1 witness
	//   2. SQL write — end-to-end verification that the cluster can serve
	if err := cluster.CheckAllRegionsComplete(); err != nil {
		return fmt.Errorf("replication set incomplete: %w", err)
	}

	fmt.Println("  [nemesis] Verifying write availability ...")
	writeOK := false
	writeDeadline := time.Now().Add(30 * time.Second)
	parentCtx := cluster.Ctx
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	for time.Now().Before(writeDeadline) {
		select {
		case <-parentCtx.Done():
			fmt.Println("  [nemesis]   context cancelled, aborting write check")
			return fmt.Errorf("write check aborted: %w", parentCtx.Err())
		default:
		}

		if err := cluster.CheckWriteAvailability(cluster.DSN()); err == nil {
			writeOK = true
			break
		} else {
			fmt.Printf("  [nemesis]   write check failed (%.0fs left): %v\n",
				time.Until(writeDeadline).Seconds(), err)
		}

		sleepCtx, sleepCancel := context.WithTimeout(parentCtx, 1*time.Second)
		<-sleepCtx.Done()
		sleepCancel()
	}
	if !writeOK {
		return fmt.Errorf("cluster cannot serve writes after kill recovery")
	}

	// Stop probe and collect availability metrics.
	time.Sleep(2 * time.Second) // let probe capture post-recovery writes
	probeCancel()
	probe.Stop()

	totalRecoveryMs := time.Since(killStart).Milliseconds()
	probeSummary := probe.Summary()
	reporter.RecordCheck("nemesis_kill_timing", true,
		fmt.Sprintf("store_up_ms=%d, region_consistency_ms=%d, total_kill_to_recovery_ms=%d",
			storeUpMs, regionMs, totalRecoveryMs))
	reporter.RecordCheck("nemesis_kill_availability", probeSummary.TotalFailures == 0,
		fmt.Sprintf("kill_availability: %s", probeSummary.String()))

	fmt.Printf("  [nemesis] Store %d recovered (store_up=%dms, region=%dms, total=%dms)\n",
		storeID, storeUpMs, regionMs, totalRecoveryMs)
	return nil
}

// readProcCmdline reads /proc/<pid>/cmdline and returns the args as a slice.
func readProcCmdline(pid int) ([]string, error) {
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
	if err != nil {
		return nil, err
	}
	// cmdline is null-separated. Trim trailing null, then split.
	args := strings.Split(strings.TrimSuffix(string(data), "\x00"), "\x00")
	return args, nil
}

// findLeaderStore returns the store ID that is the leader for the most
// regions. Returns false if no leader can be determined.
func findLeaderStore(cluster *Cluster) (uint64, bool) {
	regions, err := cluster.getAllRegions()
	if err != nil {
		return 0, false
	}
	counts := make(map[uint64]int)
	for _, r := range regions {
		if r.Leader != nil && r.Leader.StoreID > 0 {
			counts[r.Leader.StoreID]++
		}
	}
	var bestStore uint64
	bestCount := 0
	for storeID, count := range counts {
		if count > bestCount {
			bestCount = count
			bestStore = storeID
		}
	}
	if bestStore == 0 {
		return 0, false
	}
	return bestStore, true
}

// selectTargetStore picks a random Up store according to the given target
// filter. It returns the store ID or an error if no suitable store is found.
func selectTargetStore(cluster *Cluster, target KillTarget) (uint64, error) {
	infos, err := cluster.GetStoreInfo()
	if err != nil {
		return 0, fmt.Errorf("get store info: %w", err)
	}

	// Collect stores that are Up and have a PID.
	var upStores []uint64
	for _, s := range infos {
		if s.StateName == "Up" && s.PID > 0 {
			upStores = append(upStores, s.ID)
		}
	}
	if len(upStores) == 0 {
		return 0, fmt.Errorf("no Up stores available")
	}

	// Find the leader store (most common leader across all regions).
	leaderStore, hasLeader := findLeaderStore(cluster)

	// Filter candidates based on target.
	var candidates []uint64
	switch target {
	case KillTargetLeader:
		if hasLeader {
			for _, s := range upStores {
				if s == leaderStore {
					candidates = append(candidates, s)
				}
			}
		}
	case KillTargetFollower:
		for _, s := range upStores {
			if !hasLeader || s != leaderStore {
				candidates = append(candidates, s)
			}
		}
	default: // KillTargetRandom
		candidates = append(candidates, upStores...)
	}

	// Fallback: if no candidates matched the target filter, use all Up stores.
	if len(candidates) == 0 {
		candidates = upStores
	}

	return candidates[rand.Intn(len(candidates))], nil
}

// PauseNemesis pauses a TiKV store (SIGSTOP) and resumes it (SIGCONT) after
// a random interval, then waits for the cluster to recover.
type PauseNemesis struct {
	Target KillTarget
}

// Name returns "pause".
func (n *PauseNemesis) Name() string { return "pause" }

// Inject pauses a TiKV store, sleeps 10-30s, resumes it, and waits for full
// cluster recovery. Reports timing and availability metrics.
func (n *PauseNemesis) Inject(cluster *Cluster, reporter CheckReporter) error {
	storeID, err := selectTargetStore(cluster, n.Target)
	if err != nil {
		return fmt.Errorf("select target: %w", err)
	}

	// Get PID for the selected store.
	infos, err := cluster.GetStoreInfo()
	if err != nil {
		return fmt.Errorf("get store info: %w", err)
	}
	var pid int
	for _, s := range infos {
		if s.ID == storeID {
			pid = s.PID
			break
		}
	}
	if pid == 0 {
		return fmt.Errorf("store %d has no PID", storeID)
	}

	// ── Start write probe ──
	probeCtx, probeCancel := context.WithCancel(context.Background())
	probe := NewWriteProbe(cluster.DSN())
	if err := probe.Start(probeCtx); err != nil {
		fmt.Printf("  [nemesis] Write probe failed to start: %v\n", err)
	}
	pauseStart := time.Now()
	defer func() {
		probeCancel()
		probe.Stop()
	}()

	fmt.Printf("  [nemesis] Pausing store %d (PID %d) ...\n", storeID, pid)
	if err := syscall.Kill(pid, syscall.SIGSTOP); err != nil {
		return fmt.Errorf("SIGSTOP store %d (PID %d): %w", storeID, pid, err)
	}

	sleepDuration := time.Duration(10+rand.Intn(21)) * time.Second
	fmt.Printf("  [nemesis] Store %d paused, sleeping %v ...\n", storeID, sleepDuration)
	time.Sleep(sleepDuration)

	fmt.Printf("  [nemesis] Resuming store %d (PID %d) ...\n", storeID, pid)
	if err := syscall.Kill(pid, syscall.SIGCONT); err != nil {
		return fmt.Errorf("SIGCONT store %d (PID %d): %w", storeID, pid, err)
	}

	// ── Recovery ──
	fmt.Printf("  [nemesis] Waiting for store %d to become Up ...\n", storeID)
	storeUpStart := time.Now()
	if err := cluster.WaitForStoreUp(storeID, 15*time.Second); err != nil {
		return fmt.Errorf("wait for store %d up: %w", storeID, err)
	}
	storeUpMs := time.Since(storeUpStart).Milliseconds()

	fmt.Println("  [nemesis] Waiting for all regions to have a leader ...")
	regionStart := time.Now()
	if err := cluster.WaitForRegionConsistency(15 * time.Second); err != nil {
		return fmt.Errorf("wait for region consistency: %w", err)
	}
	regionMs := time.Since(regionStart).Milliseconds()

	// Collect probe metrics.
	time.Sleep(2 * time.Second)
	probeCancel()
	probe.Stop()

	probeSummary := probe.Summary()
	totalPauseMs := time.Since(pauseStart).Milliseconds()

	reporter.RecordCheck("nemesis_pause_timing", true,
		fmt.Sprintf("store_up_ms=%d, region_consistency_ms=%d, total_pause_to_recovery_ms=%d",
			storeUpMs, regionMs, totalPauseMs))
	reporter.RecordCheck("nemesis_pause_availability", probeSummary.TotalFailures == 0,
		fmt.Sprintf("pause_availability: %s", probeSummary.String()))

	fmt.Printf("  [nemesis] Store %d resumed and recovered (store_up=%dms, region=%dms, probe: %s)\n",
		storeID, storeUpMs, regionMs, probeSummary.String())
	return nil
}

// ────────────────────────────────────────────────────────────────────
// CascadeNemesis: cascading failure (L3-3).
//
//	Kill voter A → wait for B to degrade (witness advances term/subterm)
//	→ kill voter B → verify cluster unavailable (expected)
//	→ restart both → verify recovery.
//
// This validates the known limitation: 2F1A cannot survive losing both
// voters. The test confirms unavailability is temporary and data is intact.
type CascadeNemesis struct {
	// Order 1 = kill store 1 first, then store 2. Order 2 = reverse.
	Order int
}

// Name returns "cascade".
func (n *CascadeNemesis) Name() string { return "cascade" }

func (n *CascadeNemesis) Inject(cluster *Cluster, reporter CheckReporter) error {
	infos, err := cluster.GetStoreInfo()
	if err != nil {
		return fmt.Errorf("get store info: %w", err)
	}
	if len(infos) < 2 {
		return fmt.Errorf("need at least 2 stores, got %d", len(infos))
	}

	// Determine kill order.
	first, second := infos[0], infos[1]
	if n.Order == 2 {
		first, second = second, first
	}

	// Helper: kill a store by SIGKILL. Saves cmdline/cwd for later restart.
	type storeSnapshot struct {
		ID      uint64
		PID     int
		Cmdline []string
		Cwd     string
	}
	var killed []storeSnapshot

	killOne := func(s StoreInfo) (storeSnapshot, error) {
		if s.PID == 0 {
			return storeSnapshot{}, fmt.Errorf("store %d has no PID", s.ID)
		}
		cmdline, err := readProcCmdline(s.PID)
		if err != nil {
			return storeSnapshot{}, fmt.Errorf("read cmdline store %d: %w", s.ID, err)
		}
		cwd, err := os.Readlink(fmt.Sprintf("/proc/%d/cwd", s.PID))
		if err != nil {
			return storeSnapshot{}, fmt.Errorf("read cwd store %d: %w", s.ID, err)
		}
		fmt.Printf("  [nemesis] Killing store %d (PID %d) ...\n", s.ID, s.PID)
		if err := syscall.Kill(s.PID, syscall.SIGKILL); err != nil {
			return storeSnapshot{}, fmt.Errorf("SIGKILL store %d: %w", s.ID, err)
		}
		// Wait for process to die.
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
			time.Sleep(100 * time.Millisecond)
			if err := syscall.Kill(s.PID, 0); err != nil {
				return storeSnapshot{ID: s.ID, PID: s.PID, Cmdline: cmdline, Cwd: cwd}, nil
			}
		}
		return storeSnapshot{}, fmt.Errorf("store %d still alive after SIGKILL", s.ID)
	}

	fmt.Printf("  [nemesis] Cascade: kill order = [%d → %d]\n", first.ID, second.ID)

	// ── Step 1: Kill first store ──
	fmt.Printf("  [nemesis] Step 1: Killing store %d ...\n", first.ID)
	snap1, err := killOne(first)
	if err != nil {
		return fmt.Errorf("kill store %d: %w", first.ID, err)
	}
	killed = append(killed, snap1)

	// Wait for survivor to degrade (witness advances term/subterm).
	fmt.Printf("  [nemesis] Waiting 20s for survivor to degrade ...\n")
	time.Sleep(20 * time.Second)

	// Quick health check after first kill.
	if err := cluster.WaitForRegionConsistency(10 * time.Second); err != nil {
		fmt.Printf("  [nemesis] After first kill: some regions lack leader (expected during transition)\n")
	} else {
		fmt.Printf("  [nemesis] After first kill: cluster healthy (degraded to 1 voter + witness)\n")
	}

	// ── Step 2: Kill second store ──
	fmt.Printf("  [nemesis] Step 2: Killing store %d (last voter) ...\n", second.ID)
	snap2, err := killOne(second)
	if err != nil {
		return fmt.Errorf("kill store %d: %w", second.ID, err)
	}
	killed = append(killed, snap2)

	fmt.Printf("  [nemesis] Both voters killed. Cluster expected unavailable.\n")
	// Wait for PD to mark stores as Down and TiDB connections to drain.
	time.Sleep(15 * time.Second)

	// Verify cluster is indeed unavailable using the write probe.
	// Allow a small number of successes: in-flight writes may complete
	// before TCP connections are fully torn down. The real check is that
	// the overwhelming majority of writes fail.
	probe := NewWriteProbe(cluster.DSN())
	if err := probe.Start(context.Background()); err != nil {
		fmt.Printf("  [nemesis] Write probe failed to start: %v\n", err)
	} else {
		time.Sleep(8 * time.Second)
		probe.Stop()
		s := probe.Summary()
		failRate := 0.0
		if s.TotalAttempts > 0 {
			failRate = float64(s.TotalFailures) / float64(s.TotalAttempts)
		}
		if s.TotalAttempts == 0 {
			fmt.Printf("  [nemesis] ✓ Cluster unavailable (no writes completed)\n")
		} else if failRate >= 0.8 {
			fmt.Printf("  [nemesis] ✓ Cluster effectively unavailable: %d/%d failures (%.0f%%)\n",
				s.TotalFailures, s.TotalAttempts, failRate*100)
		} else {
			fmt.Printf("  [nemesis] ⚠ Cluster partially reachable: %d/%d failures (%.0f%%) — unexpected\n",
				s.TotalFailures, s.TotalAttempts, failRate*100)
		}
	}

	// ── Step 3: Restart both stores ──
	fmt.Printf("  [nemesis] Step 3: Restarting both stores ...\n")
	for _, snap := range killed {
		fmt.Printf("  [nemesis]   Restarting store %d: %s\n", snap.ID, strings.Join(snap.Cmdline, " "))
		restartCmd := exec.Command(snap.Cmdline[0], snap.Cmdline[1:]...)
		restartCmd.Dir = snap.Cwd
		if err := restartCmd.Start(); err != nil {
			return fmt.Errorf("restart store %d: %w", snap.ID, err)
		}
		go restartCmd.Wait()
	}

	// ── Step 4: Wait for full recovery ──
	fmt.Printf("  [nemesis] Step 4: Waiting for cluster recovery ...\n")
	storeUpStart := time.Now()
	if err := cluster.WaitForAllStoresUp(30 * time.Second); err != nil {
		return fmt.Errorf("wait for stores up: %w", err)
	}
	storeUpMs := time.Since(storeUpStart).Milliseconds()

	regionStart := time.Now()
	if err := cluster.WaitForRegionConsistency(30 * time.Second); err != nil {
		return fmt.Errorf("wait for region consistency: %w", err)
	}
	regionMs := time.Since(regionStart).Milliseconds()

	noSplit, _ := cluster.CheckNoSplitBrain()
	reporter.RecordCheck("nemesis_cascade", noSplit,
		fmt.Sprintf("store_up_ms=%d, region_consistency_ms=%d, order=[%d,%d], no_split_brain=%v",
			storeUpMs, regionMs, first.ID, second.ID, noSplit))

	fmt.Printf("  [nemesis] Cascade recovered (store_up=%dms, region=%dms, no_split_brain=%v)\n",
		storeUpMs, regionMs, noSplit)
	return nil
}

// PartitionNemesis creates a network partition between all TiKV stores using
// net_cls cgroup + iptables cgroup match. All TiKV processes are moved into
// a dedicated net_cls cgroup; iptables drops cgroup-tagged packets to TiKV
// ports. TiDB traffic is untouched (TiDB runs outside the cgroup).
//
// This correctly implements TiKV↔TiKV partition while preserving business
// (TiDB→TiKV) connectivity. Unlike the old --dport/--sport approach which
// blocks ALL traffic (including TiDB), cgroup PID-based filtering isolates
// only the TiKV processes.
type PartitionNemesis struct {
	Target KillTarget // reserved; not used by the cgroup-based approach
}

const cgroupBasePath = "/sys/fs/cgroup/net_cls"
const cgroupClassID = "0x10001"

// Name returns "partition".
func (n *PartitionNemesis) Name() string { return "partition" }

// Inject creates a cgroup for TiKV processes, adds iptables rules to drop
// cgroup-tagged traffic to TiKV ports, sleeps a random interval (exponential
// up to 1min), removes the rules and cgroup, and waits for recovery.
func (n *PartitionNemesis) Inject(cluster *Cluster, reporter CheckReporter) error {
	infos, err := cluster.GetStoreInfo()
	if err != nil {
		return fmt.Errorf("get store info: %w", err)
	}

	// Collect TiKV PIDs and unique ports.
	var tikvPIDs []int
	tikvPorts := make(map[string]bool)
	for _, s := range infos {
		if s.PID > 0 {
			tikvPIDs = append(tikvPIDs, s.PID)
		}
		if _, port, err := net.SplitHostPort(s.Address); err == nil {
			tikvPorts[port] = true
		}
	}
	if len(tikvPIDs) == 0 {
		return fmt.Errorf("no TiKV processes with known PID")
	}
	if len(tikvPorts) == 0 {
		return fmt.Errorf("no TiKV ports found")
	}

	// Build a unique cgroup path for this injection.
	cgroupPath := fmt.Sprintf("%s/tikv_chaos_%d", cgroupBasePath, time.Now().UnixNano())

	// ── Start write probe BEFORE partition (so CREATE TABLE succeeds) ──
	probeCtx, probeCancel := context.WithCancel(context.Background())
	probe := NewWriteProbe(cluster.DSN())
	if err := probe.Start(probeCtx); err != nil {
		fmt.Printf("  [nemesis] Write probe failed to start: %v\n", err)
	}
	partitionStart := time.Now()
	defer func() {
		probeCancel()
		probe.Stop()
	}()

	fmt.Printf("  [nemesis] Partitioning TiKV↔TiKV (cgroup: %s, %d TiKV PIDs, %d ports) ...\n",
		cgroupPath, len(tikvPIDs), len(tikvPorts))

	// ── Create cgroup and move TiKV processes ──
	if err := os.Mkdir(cgroupPath, 0755); err != nil {
		return fmt.Errorf("create cgroup %s: %w", cgroupPath, err)
	}
	if err := os.WriteFile(cgroupPath+"/net_cls.classid", []byte(cgroupClassID+"\n"), 0644); err != nil {
		os.Remove(cgroupPath)
		return fmt.Errorf("set classid: %w", err)
	}
	for _, pid := range tikvPIDs {
		pidStr := fmt.Sprintf("%d\n", pid)
		if err := os.WriteFile(cgroupPath+"/cgroup.procs", []byte(pidStr), 0644); err != nil {
			// Rollback: move already-added PIDs back, then remove cgroup.
			movePIDsToRootCgroup(tikvPIDs)
			os.Remove(cgroupPath)
			return fmt.Errorf("move PID %d to cgroup: %w", pid, err)
		}
	}

	// ── Add iptables rules ──
	var addedRules []string // for cleanup: each rule as "<chain>:<port>"
	for port := range tikvPorts {
		args := []string{"-A", "OUTPUT", "-m", "cgroup", "--cgroup", cgroupClassID,
			"-p", "tcp", "--dport", port, "-j", "DROP"}
		if err := exec.Command("iptables", args...).Run(); err != nil {
			// Rollback: remove all added rules + cgroup.
			cleanupPartitionRules(addedRules)
			movePIDsToRootCgroup(tikvPIDs)
			os.Remove(cgroupPath)
			return fmt.Errorf("iptables rule for port %s: %w", port, err)
		}
		addedRules = append(addedRules, port)
	}

	// Setup cleanup on function exit (safety net for early error returns).
	var partitionCleanedUp bool
	defer func() {
		if !partitionCleanedUp {
			// Best-effort: send RST to force-close classid=0x10001 connections.
			movePIDsToRootCgroup(tikvPIDs)
			exec.Command("iptables", "-I", "OUTPUT", "1",
				"-m", "cgroup", "--cgroup", cgroupClassID,
				"-p", "tcp",
				"-j", "REJECT", "--reject-with", "tcp-reset").Run()
			time.Sleep(200 * time.Millisecond)
			exec.Command("iptables", "-D", "OUTPUT",
				"-m", "cgroup", "--cgroup", cgroupClassID,
				"-p", "tcp",
				"-j", "REJECT", "--reject-with", "tcp-reset").Run()
			cleanupPartitionRules(addedRules)
			os.Remove(cgroupPath)
			fmt.Printf("  [nemesis] Partition removed (cgroup %s deleted)\n", cgroupPath)
		}
	}()

	fmt.Printf("  [nemesis] ✓ %d iptables rules added, %d TiKV processes isolated\n", len(addedRules), len(tikvPIDs))

	// ── Random sleep ──
	sleepSec := rand.ExpFloat64() * 10 // mean 10s
	if sleepSec < 10 {
		sleepSec = 10
	}
	if sleepSec > 30 {
		sleepSec = 30
	}
	sleepDuration := time.Duration(sleepSec) * time.Second

	// ── Poll during partition ──
	pollInterval := 3 * time.Second
	deadline := time.Now().Add(sleepDuration)
	fmt.Printf("  [nemesis] TiKV↔TiKV partitioned, polling every %v for %v ...\n", pollInterval, sleepDuration)

	for time.Now().Before(deadline) {
		time.Sleep(pollInterval)

		// Check store states and leader distribution.
		storeSummary := "unknown"
		if infos, err := cluster.GetStoreInfo(); err == nil {
			parts := make([]string, 0, len(infos))
			for _, s := range infos {
				parts = append(parts, fmt.Sprintf("%d(%s L=%d)", s.ID, s.StateName, s.Leaders))
			}
			storeSummary = strings.Join(parts, " ")
		}
		fmt.Printf("  [nemesis]   partition status (elapsed=%v): %s\n",
			time.Since(partitionStart).Round(time.Second), storeSummary)
	}

	// ── Remove partition (network restored), then recover ──
	// Order matters:
	//   1. Move PIDs to root cgroup → new sockets get classid=0
	//   2. Send TCP RST to all existing classid=0x10001 connections
	//      (inserts REJECT rule BEFORE DROP rules so RST packets pass)
	//   3. Wait for RST to propagate → gRPC tears down old connections
	//   4. Remove REJECT rule
	//   5. Remove DROP rules (with retry)
	//   6. Remove cgroup directory
	//
	// This ensures old sockets (classid=0x10001) are closed and gRPC
	// reconnects with fresh sockets (classid=0), which don't match even
	// if DROP rules somehow remain.

	movePIDsToRootCgroup(tikvPIDs)

	// Insert REJECT rule BEFORE any DROP rules so RST packets reach peer.
	exec.Command("iptables", "-I", "OUTPUT", "1",
		"-m", "cgroup", "--cgroup", cgroupClassID,
		"-p", "tcp",
		"-j", "REJECT", "--reject-with", "tcp-reset").Run()
	time.Sleep(500 * time.Millisecond)

	// Remove the REJECT and DROP rules.
	exec.Command("iptables", "-D", "OUTPUT",
		"-m", "cgroup", "--cgroup", cgroupClassID,
		"-p", "tcp",
		"-j", "REJECT", "--reject-with", "tcp-reset").Run()
	cleanupPartitionRules(addedRules)
	os.Remove(cgroupPath)
	fmt.Printf("  [nemesis] Partition removed (cgroup %s deleted)\n", cgroupPath)
	partitionCleanedUp = true

	fmt.Println("  [nemesis] Waiting for all stores to become Up ...")
	storeUpStart := time.Now()
	if err := cluster.WaitForAllStoresUp(15 * time.Second); err != nil {
		return fmt.Errorf("wait for stores up: %w", err)
	}
	storeUpMs := time.Since(storeUpStart).Milliseconds()

	fmt.Println("  [nemesis] Waiting for all regions to have a leader ...")
	regionStart := time.Now()
	if err := cluster.WaitForRegionConsistency(15 * time.Second); err != nil {
		return fmt.Errorf("wait for region consistency: %w", err)
	}
	regionMs := time.Since(regionStart).Milliseconds()

	// ── Verify cluster can actually serve writes ──
	// PD checks only verify metadata; a write failure means inter-store
	// Raft connectivity is still broken (e.g. iptables rules persisted).
	fmt.Println("  [nemesis] Verifying write availability ...")
	writeOK := false
	writeDeadline := time.Now().Add(30 * time.Second)
	parentCtx := cluster.Ctx
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	for time.Now().Before(writeDeadline) {
		// Check if the overall test has been cancelled.
		select {
		case <-parentCtx.Done():
			fmt.Println("  [nemesis]   context cancelled, aborting write check")
			return fmt.Errorf("write check aborted: %w", parentCtx.Err())
		default:
		}

		if err := cluster.CheckWriteAvailability(cluster.DSN()); err == nil {
			writeOK = true
			break
		} else {
			fmt.Printf("  [nemesis]   write check failed (%.0fs left): %v\n",
				time.Until(writeDeadline).Seconds(), err)
		}

		// Context-aware sleep: wake up early if cancelled.
		sleepCtx, sleepCancel := context.WithTimeout(parentCtx, 1*time.Second)
		<-sleepCtx.Done()
		sleepCancel()
	}
	if !writeOK {
		// Cleanup may have been partial; try to force-remove any lingering rules.
		cleanupPartitionRules(addedRules)
		movePIDsToRootCgroup(tikvPIDs)
		os.Remove(cgroupPath)
		return fmt.Errorf("cluster cannot serve writes after partition cleanup")
	}

	// Stop probe and collect metrics.
	probeCancel()
	probe.Stop()

	probeSummary := probe.Summary()
	totalPartitionMs := time.Since(partitionStart).Milliseconds()
	reporter.RecordCheck("nemesis_partition_timing", true,
		fmt.Sprintf("store_up_ms=%d, region_consistency_ms=%d, total_partition_to_recovery_ms=%d",
			storeUpMs, regionMs, totalPartitionMs))
	reporter.RecordCheck("nemesis_partition_availability", probeSummary.TotalFailures == 0,
		fmt.Sprintf("partition_availability: %s", probeSummary.String()))

	fmt.Printf("  [nemesis] Partition recovered (store_up=%dms, region=%dms, probe: %s)\n",
		storeUpMs, regionMs, probeSummary.String())
	return nil
}

// cleanupPartitionRules removes iptables OUTPUT rules added for partition.
// Retries up to 3 times on failure.
func cleanupPartitionRules(ports []string) {
	for _, port := range ports {
		args := []string{"-D", "OUTPUT", "-m", "cgroup", "--cgroup", cgroupClassID,
			"-p", "tcp", "--dport", port, "-j", "DROP"}
		for retry := 0; retry < 3; retry++ {
			if err := exec.Command("iptables", args...).Run(); err == nil {
				break
			}
			time.Sleep(200 * time.Millisecond)
		}
	}
}

// movePIDsToRootCgroup writes TiKV PIDs to the root net_cls cgroup.procs,
// moving them out of the test cgroup (best-effort).
func movePIDsToRootCgroup(pids []int) {
	for _, pid := range pids {
		pidStr := fmt.Sprintf("%d\n", pid)
		os.WriteFile(cgroupBasePath+"/cgroup.procs", []byte(pidStr), 0644)
	}
}
