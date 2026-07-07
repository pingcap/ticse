package main

import (
	"fmt"
	"math/rand"
	"net"
	"os"
	"os/exec"
	"strconv"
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
	Inject(cluster *Cluster) error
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
func (n *KillNemesis) Inject(cluster *Cluster) error {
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
	if err := cluster.WaitForStoreUp(storeID, 90*time.Second); err != nil {
		return fmt.Errorf("wait for store %d up: %w", storeID, err)
	}

	fmt.Println("  [nemesis] Waiting for all regions to have a leader ...")
	if err := cluster.WaitForRegionConsistency(30 * time.Second); err != nil {
		return fmt.Errorf("wait for region consistency: %w", err)
	}

	fmt.Printf("  [nemesis] Store %d recovered\n", storeID)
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
// cluster recovery.
func (n *PauseNemesis) Inject(cluster *Cluster) error {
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

	fmt.Printf("  [nemesis] Waiting for store %d to become Up ...\n", storeID)
	if err := cluster.WaitForStoreUp(storeID, 60*time.Second); err != nil {
		return fmt.Errorf("wait for store %d up: %w", storeID, err)
	}

	fmt.Println("  [nemesis] Waiting for all regions to have a leader ...")
	if err := cluster.WaitForRegionConsistency(30 * time.Second); err != nil {
		return fmt.Errorf("wait for region consistency: %w", err)
	}

	fmt.Printf("  [nemesis] Store %d resumed and recovered\n", storeID)
	return nil
}

// getIPTablesCount returns the packet count for a DROP rule matching the given
// port on the specified chain (INPUT or OUTPUT). Returns -1 on error.
func getIPTablesCount(chain, port string) int {
	// Try direct iptables first, fall back to Docker.
	run := func(args ...string) ([]byte, error) {
		cmd := exec.Command("iptables", args...)
		out, err := cmd.Output()
		if err == nil {
			return out, nil
		}
		// Fallback: Docker with NET_ADMIN.
		dockerArgs := append([]string{
			"run", "--rm", "--cap-add=NET_ADMIN", "--network=host",
			"iptables-helper", "iptables",
		}, args...)
		cmd = exec.Command("docker", dockerArgs...)
		return cmd.Output()
	}

	out, err := run("-L", chain, "-v", "-n")
	if err != nil {
		return -1
	}

	// Parse output: skip header lines (Chain ... and "pkts bytes target ...").
	// Data lines look like: "   48  7419 DROP       tcp  --  *      *       0.0.0.0/0  ...  tcp dpt:20161"
	lines := strings.Split(string(out), "\n")
	for _, line := range lines {
		fields := strings.Fields(line)
		if len(fields) < 8 {
			continue
		}
		// Check if this is a data line with port match.
		if fields[2] != "DROP" {
			continue
		}
		// Look for the port in the remaining fields.
		for _, f := range fields {
			if strings.Contains(f, ":"+port) || strings.Contains(f, "spt:"+port) {
				if n, err := strconv.Atoi(fields[0]); err == nil {
					return n
				}
			}
		}
	}
		return 0
}

// runIPTables runs an iptables command, falling back to Docker if direct
// execution fails (e.g. missing CAP_NET_ADMIN or xtables.lock permission).
func runIPTables(args ...string) error {
	cmd := exec.Command("iptables", args...)
	if err := cmd.Run(); err == nil {
		return nil
	}

	// Fallback: run through Docker with NET_ADMIN capability.
	dockerArgs := append([]string{
		"run", "--rm", "--cap-add=NET_ADMIN", "--network=host",
		"iptables-helper", "iptables",
	}, args...)
	cmd = exec.Command("docker", dockerArgs...)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("iptables %s: %w (output: %s)", strings.Join(args, " "), err, string(out))
	}
	return nil
}

// PartitionNemesis isolates a TiKV store using iptables, then removes the
// rules after a random interval and waits for cluster recovery.
type PartitionNemesis struct {
	Target KillTarget
}

// Name returns "partition".
func (n *PartitionNemesis) Name() string { return "partition" }

// Inject adds iptables rules to drop traffic to/from the selected store's
// port, sleeps a random interval (exponential up to 1min), removes the
// rules, and waits for recovery.
func (n *PartitionNemesis) Inject(cluster *Cluster) error {
	storeID, err := selectTargetStore(cluster, n.Target)
	if err != nil {
		return fmt.Errorf("select target: %w", err)
	}

	// Get the store address and parse its port.
	infos, err := cluster.GetStoreInfo()
	if err != nil {
		return fmt.Errorf("get store info: %w", err)
	}
	var address string
	for _, s := range infos {
		if s.ID == storeID {
			address = s.Address
			break
		}
	}
	if address == "" {
		return fmt.Errorf("store %d has no address", storeID)
	}

	_, port, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("parse address %s: %w", address, err)
		}

	fmt.Printf("  [nemesis] Partitioning store %d (address=%s, port=%s) ...\n", storeID, address, port)

	// Add iptables rules to drop traffic to/from the store's port.
	if err := runIPTables("-A", "INPUT", "-p", "tcp", "--dport", port, "-j", "DROP"); err != nil {
		return fmt.Errorf("iptables INPUT DROP: %w", err)
	}
	if err := runIPTables("-A", "OUTPUT", "-p", "tcp", "--sport", port, "-j", "DROP"); err != nil {
		runIPTables("-D", "INPUT", "-p", "tcp", "--dport", port, "-j", "DROP")
		return fmt.Errorf("iptables OUTPUT DROP: %w", err)
	}

	// Verify rules were installed.
	if err := runIPTables("-C", "INPUT", "-p", "tcp", "--dport", port, "-j", "DROP"); err != nil {
		return fmt.Errorf("iptables INPUT rule not found after install: %w", err)
	}
	if err := runIPTables("-C", "OUTPUT", "-p", "tcp", "--sport", port, "-j", "DROP"); err != nil {
		return fmt.Errorf("iptables OUTPUT rule not found after install: %w", err)
	}
	fmt.Printf("  [nemesis] ✓ iptables rules verified for port %s\n", port)

	// Defer cleanup of iptables rules.
	defer func() {
		runIPTables("-D", "INPUT", "-p", "tcp", "--dport", port, "-j", "DROP")
		runIPTables("-D", "OUTPUT", "-p", "tcp", "--sport", port, "-j", "DROP")
		fmt.Printf("  [nemesis] Partition removed for store %d (port %s)\n", storeID, port)
	}()

		// Random sleep: exponential distribution clipped to [15s, 60s].
	sleepSec := rand.ExpFloat64() * 10 // mean 10s
	if sleepSec < 15 {
		sleepSec = 15
	}
	if sleepSec > 60 {
		sleepSec = 60
	}
	sleepDuration := time.Duration(sleepSec) * time.Second

	// Poll during partition: track iptables counters and leader count to
	// confirm the isolation is actually working.
	type snapshot struct {
		inputPkts  int
		outputPkts int
		leaders    int
		storeState string
	}
	var first, last snapshot

	pollInterval := 3 * time.Second
	deadline := time.Now().Add(sleepDuration)
		fmt.Printf("  [nemesis] Store %d partitioned, polling every %v for %v ...\n", storeID, pollInterval, sleepDuration)

	for time.Now().Before(deadline) {
		time.Sleep(pollInterval)

		inputPkts := getIPTablesCount("INPUT", port)
		outputPkts := getIPTablesCount("OUTPUT", port)

		// Get store leader count and state from PD.
		storeLeaders := 0
		storeState := "unknown"
		if infos, err := cluster.GetStoreInfo(); err == nil {
			for _, s := range infos {
				if s.ID == storeID {
					storeState = s.StateName
					storeLeaders = s.Leaders
					break
				}
			}
		}

		s := snapshot{inputPkts, outputPkts, storeLeaders, storeState}
		if first.inputPkts == 0 && first.outputPkts == 0 {
			first = s
		}
		last = s

		fmt.Printf("  [nemesis]   partition status: INPUT=%d pkts dropped, OUTPUT=%d pkts dropped, store=%s, leaders=%d\n",
			s.inputPkts, s.outputPkts, s.storeState, s.leaders)
	}

	// Validate partition effectiveness.
	inputDelta := last.inputPkts - first.inputPkts
	outputDelta := last.outputPkts - first.outputPkts
	if inputDelta == 0 && outputDelta == 0 {
		fmt.Printf("  [nemesis] ⚠ WARNING: no packets were dropped on port %s during partition — isolation may not have worked!\n", port)
	} else {
		fmt.Printf("  [nemesis] ✓ partition effective: %d INPUT + %d OUTPUT packets dropped on port %s\n",
			inputDelta, outputDelta, port)
	}

	fmt.Printf("  [nemesis] Waiting for store %d to become Up ...\n", storeID)
	if err := cluster.WaitForStoreUp(storeID, 60*time.Second); err != nil {
		return fmt.Errorf("wait for store %d up: %w", storeID, err)
	}

	fmt.Println("  [nemesis] Waiting for all regions to have a leader ...")
	if err := cluster.WaitForRegionConsistency(30 * time.Second); err != nil {
		return fmt.Errorf("wait for region consistency: %w", err)
	}

	fmt.Printf("  [nemesis] Store %d partition recovered\n", storeID)
	return nil
}
