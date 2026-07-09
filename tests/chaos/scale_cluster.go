package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

// ─── scale-test flags ────────────────────────────────────────────────

var (
	scaleTest = flag.Bool("scale-test", false, "Run scale-out/scale-in test")
	tikvBin   = flag.String("tikv-bin", "../../target/debug/tikv-server", "TiKV binary path")
	tidbPort  = flag.Int("tidb-port", 4000, "TiDB SQL port for data verification")
)

// ─── scale test entry point ──────────────────────────────────────────

func runScaleTest() {
	fmt.Println("=== Cluster Scale Test ===")
	fmt.Println()

	// Discover cluster state.
	pdAddr := *pdAddr
	if pdAddr == "127.0.0.1:2379" {
		// Try to auto-detect PD address from running process.
		if detected := detectPDAddr(); detected != "" {
			pdAddr = detected
			fmt.Printf("[auto] Detected PD addr: %s\n", pdAddr)
		}
	}

	cluster := NewCluster(pdAddr, *tikvBin)

	if err := cluster.CheckPDHealthy(); err != nil {
		fmt.Fprintf(os.Stderr, "PD not healthy: %v\n", err)
		os.Exit(2)
	}

	// Get current stores.
	stores, err := cluster.GetStoreInfo()
	if err != nil {
		fmt.Fprintf(os.Stderr, "Cannot list stores: %v\n", err)
		os.Exit(2)
	}
	fmt.Printf("[init] %d stores currently:\n", len(stores))
	for _, s := range stores {
		fmt.Printf("  store_id=%d addr=%s\n", s.ID, s.Address)
	}

	// Discover a running TiKV to clone its config.
	tikvConfig := discoverTiKVConfig()
	if tikvConfig.DataDir == "" {
		fmt.Fprintf(os.Stderr, "Cannot discover TiKV config from running processes\n")
		os.Exit(2)
	}
	fmt.Printf("[config] Cloned from: data_dir=%s, config=%s\n", tikvConfig.DataDir, tikvConfig.ConfigFile)

	// ─── Step 1: Initial data verification ───
	fmt.Println()
	fmt.Println("─── Initial data verification ───")
	rowCount := verifyRowCount()
	fmt.Printf("[verify] Initial row count: %d\n", rowCount)

	// ─── Step 2: Scale-out (add node) ───
	fmt.Println()
	fmt.Println("─── Scale-out: adding TiKV node ───")
	newStoreID, newPID, addedDataDir := startNewTiKV(tikvConfig)
	fmt.Printf("[scale-out] Started new TiKV: pid=%d store_id=%d data_dir=%s\n", newPID, newStoreID, addedDataDir)

	// Wait for region redistribution to settle.
	fmt.Println("[scale-out] Waiting for region redistribution (up to 60s) ...")
	waitForStoreUp(newStoreID, 60*time.Second)
	time.Sleep(10 * time.Second) // Extra settle time

	// Verify data.
	rowCount2 := verifyRowCount()
	fmt.Printf("[verify] After scale-out: %d rows\n", rowCount2)
	if rowCount2 != rowCount {
		fmt.Fprintf(os.Stderr, "[FAIL] Row count changed after scale-out: %d → %d\n", rowCount, rowCount2)
	} else {
		fmt.Println("[verify] PASS: row count unchanged after scale-out")
	}

	// Show store distribution.
	printStoreDistribution()

	// ─── Step 3: Scale-in (remove node) ───
	fmt.Println()
	fmt.Println("─── Scale-in: decommissioning a node ───")
	// Pick the store to remove. Prefer the newly added one.
	removeID := newStoreID
	fmt.Printf("[scale-in] Decommissioning store_id=%d ...\n", removeID)

	if err := decommissionStore(removeID, pdAddr); err != nil {
		fmt.Fprintf(os.Stderr, "[FAIL] Decommission failed: %v\n", err)
	} else {
		fmt.Println("[scale-in] Decommission request accepted.")

		// Wait for the store to go Offline → Tombstone.
		fmt.Println("[scale-in] Waiting for store to enter Tombstone state (up to 120s) ...")
		if waitForTombstone(removeID, 120*time.Second) {
			fmt.Println("[scale-in] Store is tombstoned.")
		} else {
			fmt.Println("[scale-in] Store did not reach Tombstone within timeout — continuing anyway.")
		}

		// Kill the process.
		if newPID > 0 {
			fmt.Printf("[scale-in] Stopping TiKV process (pid=%d) ...\n", newPID)
			syscall.Kill(newPID, syscall.SIGTERM)
			time.Sleep(2 * time.Second)
		}
	}

	// Verify data after scale-in.
	rowCount3 := verifyRowCount()
	fmt.Printf("[verify] After scale-in: %d rows\n", rowCount3)
	if rowCount3 != rowCount {
		fmt.Fprintf(os.Stderr, "[FAIL] Row count changed after scale-in: %d → %d\n", rowCount, rowCount3)
	} else {
		fmt.Println("[verify] PASS: row count unchanged after scale-in")
	}

	printStoreDistribution()

	// ─── Summary ───
	fmt.Println()
	fmt.Println("=== Scale Test Summary ===")
	fmt.Printf("  Initial row count:   %d\n", rowCount)
	fmt.Printf("  After scale-out:     %d %s\n", rowCount2, checkMark(rowCount2 == rowCount))
	fmt.Printf("  After scale-in:      %d %s\n", rowCount3, checkMark(rowCount3 == rowCount))
	fmt.Printf("  Data dir preserved:  %s\n", addedDataDir)

	// Optionally clean up the decommissioned node's data.
	fmt.Println()
	fmt.Printf("[cleanup] To remove leftover data: rm -rf %s\n", addedDataDir)
}

func verifyRowCount() int64 {
	// Use mysql command for simplicity.
	out, err := execCmd(10*time.Second,
		"mysql", "-h", "127.0.0.1", "-P", fmt.Sprint(*tidbPort), "-u", "root",
		"--batch", "--skip-column-names",
		"-e", "SELECT COUNT(*) FROM storage_bench.bench_data")
	if err != nil {
		fmt.Fprintf(os.Stderr, "verifyRowCount failed: %v\n", err)
		return -1
	}
	var n int64
	fmt.Sscanf(strings.TrimSpace(string(out)), "%d", &n)
	return n
}

func printStoreDistribution() {
	resp, err := httpGet(fmt.Sprintf("http://%s/pd/api/v1/stores", *pdAddr))
	if err != nil {
		return
	}
	var wrapper struct {
		Stores []struct {
			Store struct {
				ID        uint64 `json:"id"`
				Address   string `json:"address"`
				StateName string `json:"state_name"`
			} `json:"store"`
			Status struct {
				RegionCount int `json:"region_count"`
				LeaderCount int `json:"leader_count"`
			} `json:"status"`
		} `json:"stores"`
	}
	json.Unmarshal(resp, &wrapper)

	fmt.Println("[stores] Current distribution:")
	for _, s := range wrapper.Stores {
		fmt.Printf("  store_id=%d addr=%-22s state=%-9s regions=%-4d leaders=%-4d\n",
			s.Store.ID, s.Store.Address, s.Store.StateName,
			s.Status.RegionCount, s.Status.LeaderCount)
	}
}

// ─── TiKV process management ─────────────────────────────────────────

type tikvConfigInfo struct {
	DataDir    string
	ConfigFile string
	PDAddr     string
}

// discoverTiKVConfig finds a running TiKV and extracts its config info.
func discoverTiKVConfig() tikvConfigInfo {
	// Find a running tikv-server process.
	out, err := execCmd(3*time.Second, "pgrep", "-a", "tikv-server")
	if err != nil {
		return tikvConfigInfo{}
	}
	lines := strings.Split(strings.TrimSpace(string(out)), "\n")
	if len(lines) == 0 {
		return tikvConfigInfo{}
	}
	// Parse first line: /path/to/tikv-server --addr=... --config=... --data-dir=...
	first := lines[0]
	info := tikvConfigInfo{}
	for {
		idx := strings.Index(first, "--")
		if idx < 0 {
			break
		}
		first = first[idx+2:]
		eq := strings.Index(first, "=")
		if eq < 0 {
			break
		}
		key := first[:eq]
		rest := first[eq+1:]
		// Value ends at next space or end of string.
		end := strings.Index(rest, " ")
		var val string
		if end < 0 {
			val = rest
			first = ""
		} else {
			val = rest[:end]
			first = rest[end+1:]
		}
		switch key {
		case "data-dir":
			info.DataDir = val
		case "config":
			info.ConfigFile = val
		case "pd-endpoints":
			info.PDAddr = val
		}
	}
	// Derive PD addr from pd-endpoints if http:// prefix is there.
	if info.PDAddr != "" {
		info.PDAddr = strings.TrimPrefix(info.PDAddr, "http://")
		// Only take first endpoint if multiple.
		if idx := strings.Index(info.PDAddr, ","); idx >= 0 {
			info.PDAddr = info.PDAddr[:idx]
		}
	}
	return info
}

// startNewTiKV starts a new TiKV node based on the config of an existing one.
func startNewTiKV(cfg tikvConfigInfo) (storeID uint64, pid int, dataDir string) {
	// Create a new data directory.
	parentDir := filepath.Dir(cfg.DataDir)
	dataDir = filepath.Join(parentDir, fmt.Sprintf("tikv-scale-%d", time.Now().UnixNano()))
	os.MkdirAll(dataDir, 0o755)

	// Find free ports.
	addr := freePort()
	statusAddr := freePort()

	fmt.Printf("[scale-out] Starting tikv: addr=127.0.0.1:%d status=127.0.0.1:%d data=%s\n",
		addr, statusAddr, dataDir)

	cmd := exec.Command(*tikvBin,
		"--addr", fmt.Sprintf("127.0.0.1:%d", addr),
		"--advertise-addr", fmt.Sprintf("127.0.0.1:%d", addr),
		"--status-addr", fmt.Sprintf("127.0.0.1:%d", statusAddr),
		"--pd-endpoints", fmt.Sprintf("http://%s", cfg.PDAddr),
		"--config", cfg.ConfigFile,
		"--data-dir", dataDir,
		"--log-file", filepath.Join(dataDir, "tikv.log"),
	)

	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		fmt.Fprintf(os.Stderr, "Failed to start tikv: %v\n", err)
		os.Exit(2)
	}
	pid = cmd.Process.Pid

	// Wait for PD to register the new store (poll stores API).
	fmt.Println("[scale-out] Waiting for new store to register with PD ...")
	for i := 0; i < 30; i++ {
		time.Sleep(2 * time.Second)
		stores, err := getPDStores(cfg.PDAddr)
		if err != nil {
			continue
		}
		for _, s := range stores {
			if s.Address == fmt.Sprintf("127.0.0.1:%d", addr) {
				fmt.Printf("[scale-out] New store registered: store_id=%d\n", s.ID)
				return s.ID, pid, dataDir
			}
		}
		fmt.Printf(".")
	}
	fmt.Fprintf(os.Stderr, "\n[FAIL] New store did not register within 60s\n")
	return 0, pid, dataDir
}

type pdStoreSimple struct {
	ID      uint64 `json:"id"`
	Address string `json:"address"`
	State   int    `json:"state"`
}

func getPDStores(pdAddr string) ([]pdStoreSimple, error) {
	resp, err := httpGet(fmt.Sprintf("http://%s/pd/api/v1/stores", pdAddr))
	if err != nil {
		return nil, err
	}
	var wrapper struct {
		Stores []struct {
			Store pdStoreSimple `json:"store"`
		} `json:"stores"`
	}
	json.Unmarshal(resp, &wrapper)
	out := make([]pdStoreSimple, 0, len(wrapper.Stores))
	for _, s := range wrapper.Stores {
		out = append(out, s.Store)
	}
	return out, nil
}

// waitForStoreUp waits until the given store appears with state Up.
func waitForStoreUp(storeID uint64, timeout time.Duration) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		stores, _ := getPDStores(*pdAddr)
		for _, s := range stores {
			if s.ID == storeID && s.State == 0 { // 0 = Up
				fmt.Printf("[scale-out] Store %d is Up\n", storeID)
				return
			}
		}
		time.Sleep(2 * time.Second)
	}
	fmt.Printf("[scale-out] Store %d not yet Up after %v\n", storeID, timeout)
}

// ─── Decommission ─────────────────────────────────────────────────────

func decommissionStore(storeID uint64, pdAddr string) error {
	url := fmt.Sprintf("http://%s/pd/api/v1/store/%d", pdAddr, storeID)
	req, _ := http.NewRequest("DELETE", url, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	fmt.Printf("[scale-in] PD response (status %d): %s\n", resp.StatusCode, string(body))
	if resp.StatusCode != 200 && resp.StatusCode != 202 {
		return fmt.Errorf("unexpected status %d: %s", resp.StatusCode, string(body))
	}
	return nil
}

// waitForTombstone waits until the store reaches Tombstone (state=3).
func waitForTombstone(storeID uint64, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		stores, _ := getPDStores(*pdAddr)
		for _, s := range stores {
			if s.ID == storeID {
				states := map[int]string{0: "Up", 1: "Down", 2: "Offline", 3: "Tombstone"}
				fmt.Printf("[scale-in] Store %d state=%s\n", storeID, states[s.State])
				if s.State == 3 {
					return true
				}
				break
			}
		}
		time.Sleep(5 * time.Second)
	}
	return false
}

// ─── Utilities ────────────────────────────────────────────────────────

func detectPDAddr() string {
	// Try common ports.
	for _, port := range []int{54015, 2379} {
		resp, err := httpGet(fmt.Sprintf("http://127.0.0.1:%d/pd/api/v1/health", port))
		if err == nil && len(resp) > 0 {
			return fmt.Sprintf("127.0.0.1:%d", port)
		}
	}
	return ""
}

func execCmd(timeout time.Duration, name string, args ...string) ([]byte, error) {
	cmd := exec.Command(name, args...)
	cmd.Stdout = nil
	cmd.Stderr = nil
	// Use a pipe to capture output.
	var out strings.Builder
	cmd.Stdout = &out
	cmd.Stderr = &out
	err := cmd.Start()
	if err != nil {
		return nil, err
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err = <-done:
		return []byte(out.String()), err
	case <-time.After(timeout):
		cmd.Process.Kill()
		return []byte(out.String()), fmt.Errorf("timeout after %v", timeout)
	}
}

func checkMark(ok bool) string {
	if ok {
		return "✓ PASS"
	}
	return "✗ FAIL"
}
