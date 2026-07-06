package main

import (
	"fmt"
	"math/rand"
	"net"
	"os"
	"os/exec"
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

// KillNemesis picks a TiKV store that is currently Up (according to Target),
// kills it, waits, and then restarts it.
type KillNemesis struct {
	Target KillTarget
}

// Name returns "kill".
func (n *KillNemesis) Name() string { return "kill" }

// Inject kills a TiKV store and then restarts it, waiting for the cluster to
// fully recover.
func (n *KillNemesis) Inject(cluster *Cluster) error {
	// Get store info to find Up stores.
	infos, err := cluster.GetStoreInfo()
	if err != nil {
		return fmt.Errorf("get store info: %w", err)
	}

	// Collect stores that are Up and have a PID.
	var upStores []uint64
	for _, s := range infos {
		if s.StateName == "Up" && s.PID > 0 {
			upStores = append(upStores, s.ID)
		}
	}
	if len(upStores) == 0 {
		return fmt.Errorf("no Up stores to kill")
	}

	// Find the leader store (most common leader across all regions).
	leaderStore, hasLeader := findLeaderStore(cluster)

	// Filter candidates based on target.
	var candidates []uint64
	switch n.Target {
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

	// Pick a random store from candidates.
	target := candidates[rand.Intn(len(candidates))]
	fmt.Printf("  [nemesis] Killing store %d (target=%s, leader=%d) ...\n",
		target, n.Target, leaderStore)

	// Kill the store.
	if err := cluster.KillStore(target); err != nil {
		return fmt.Errorf("kill store %d: %w", target, err)
	}
	fmt.Printf("  [nemesis] Store %d killed, waiting 5s ...\n", target)
	time.Sleep(5 * time.Second)

	// Restart the killed store.
	fmt.Printf("  [nemesis] Restarting store %d ...\n", target)
	if err := cluster.RestartStore(target); err != nil {
		return fmt.Errorf("restart store %d: %w", target, err)
	}

	// Wait for the store to come back Up (60s timeout, cluster can be slow
	// to recover after a kill).
	fmt.Printf("  [nemesis] Waiting for store %d to become Up ...\n", target)
	if err := cluster.WaitForStoreUp(target, 60*time.Second); err != nil {
		return fmt.Errorf("wait for store %d up: %w", target, err)
	}

	// Wait for all regions to have a leader.
	fmt.Println("  [nemesis] Waiting for all regions to have a leader ...")
	if err := cluster.WaitForRegionConsistency(30 * time.Second); err != nil {
		return fmt.Errorf("wait for region consistency: %w", err)
	}

	fmt.Printf("  [nemesis] Cluster recovered (store %d)\n", target)
	return nil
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

// PartitionNemesis isolates a TiKV store using iptables, then removes the
// rules after a random interval and waits for cluster recovery.
type PartitionNemesis struct {
	Target KillTarget
}

// Name returns "partition".
func (n *PartitionNemesis) Name() string { return "partition" }

// Inject adds iptables rules to drop traffic to/from the selected store's
// port, sleeps 10-30s, removes the rules, and waits for recovery. If iptables
// fails (e.g. permission denied), it logs a warning and returns nil.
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
	dropInput := exec.Command("iptables", "-A", "INPUT", "-p", "tcp", "--dport", port, "-j", "DROP")
	if out, err := dropInput.CombinedOutput(); err != nil {
		fmt.Fprintf(os.Stderr, "  [nemesis] Warning: iptables INPUT DROP failed: %v (output: %s)\n", err, string(out))
		return nil
	}

	dropOutput := exec.Command("iptables", "-A", "OUTPUT", "-p", "tcp", "--sport", port, "-j", "DROP")
	if out, err := dropOutput.CombinedOutput(); err != nil {
		fmt.Fprintf(os.Stderr, "  [nemesis] Warning: iptables OUTPUT DROP failed: %v (output: %s)\n", err, string(out))
		// Cleanup the first rule.
		exec.Command("iptables", "-D", "INPUT", "-p", "tcp", "--dport", port, "-j", "DROP").Run()
		return nil
	}

	// Defer cleanup of iptables rules.
	defer func() {
		exec.Command("iptables", "-D", "INPUT", "-p", "tcp", "--dport", port, "-j", "DROP").Run()
		exec.Command("iptables", "-D", "OUTPUT", "-p", "tcp", "--sport", port, "-j", "DROP").Run()
		fmt.Printf("  [nemesis] Partition removed for store %d (port %s)\n", storeID, port)
	}()

	sleepDuration := time.Duration(10+rand.Intn(21)) * time.Second
	fmt.Printf("  [nemesis] Store %d partitioned, sleeping %v ...\n", storeID, sleepDuration)
	time.Sleep(sleepDuration)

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
