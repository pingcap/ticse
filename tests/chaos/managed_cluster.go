package main

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	_ "github.com/go-sql-driver/mysql"
)

// ManagedCluster manages the full lifecycle of a test cluster:
//
//	MinIO → tiup playground (PD+TiKV×N+TiDB+Prometheus+Grafana) → 2F1A
//
// tiup handles all cluster processes AND monitoring (Prometheus+Grafana
// with standard TiDB dashboards). Our code only wraps MinIO and 2F1A.
type ManagedCluster struct {
	tikvBin     string
	minioBin    string
	mcBin       string
	pdBinpath   string
	tidbBinpath string
	dataDir     string

	minioPort int
	pdPort    int
	pdAddr    string
	tidbAddr  string
	tikvCount int

	tiupTag   string
	tiupCmd   *exec.Cmd
	processes []*os.Process

	keepDataDir bool

	*Cluster
}

// NewManagedCluster creates a ManagedCluster. Call Start() to boot, Stop() to clean up.
func NewManagedCluster(tikvBin, minioBin, mcBin, pdBinpath, tidbBinpath string, tikvCount int) *ManagedCluster {
	return &ManagedCluster{
		tikvBin:     tikvBin,
		minioBin:    minioBin,
		mcBin:       mcBin,
		pdBinpath:   pdBinpath,
		tidbBinpath: tidbBinpath,
		tikvCount:   tikvCount,
	}
}

// freePort allocates a random available TCP port by binding to :0.
func freePort() int {
	l, err := net.Listen("tcp", ":0")
	if err != nil {
		panic(fmt.Sprintf("freePort: %v", err))
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	return port
}

// Start boots the full cluster: MinIO → tiup playground → 2F1A.
func (mc *ManagedCluster) Start() error {
	// 1. Create temporary data directory.
	var err error
	mc.dataDir, err = os.MkdirTemp("", "chaos-cluster-*")
	if err != nil {
		return fmt.Errorf("create temp dir: %w", err)
	}
	if err := os.MkdirAll(mc.dataDir+"/minio-data", 0750); err != nil {
		return fmt.Errorf("create minio-data dir: %w", err)
	}
	fmt.Fprintf(os.Stderr, "[cluster] Data directory: %s\n", mc.dataDir)

	// Tag for tiup — use last segment of dataDir, e.g. "chaos-cluster-12345".
	mc.tiupTag = filepath.Base(mc.dataDir)

	// Allocate ports.
	mc.minioPort = freePort()
	mc.pdPort = freePort()

	// Write TiKV CSE config file.
	tikvConf := mc.dataDir + "/tikv-cse.toml"
	tikvConfContent := fmt.Sprintf(`[storage]
reserve-space = 0
reserve-raft-space = 0
api-version = 2
enable-ttl = true

[server]
status-ping-interval = "10s"
raft-msg-max-batch-size = 2048

[raftstore]
store-io-pool-size = 1
apply-pool-size = 2
raft-log-gc-threshold = 1000
raft-max-inflight-msgs = 256
raft-entry-max-size = "16MB"
enable-multi-thread-split = false

[rocksdb]
rate-bytes-per-sec = "0GB"

[security]

[import]
num-threads = 8

[dfs]
prefix = "tikv"
s3-endpoint = "http://127.0.0.1:%d"
s3-key-id = "minioadmin"
s3-secret-key = "minioadmin"
s3-bucket = "chaos-test"
s3-region = "local"

[rfengine]
wal-sync-dir = "%s/raft-wal"
`, mc.minioPort, mc.dataDir)
	if err := os.WriteFile(tikvConf, []byte(tikvConfContent), 0644); err != nil {
		return fmt.Errorf("write tikv-cse.toml: %w", err)
	}

	// 2. Start MinIO.
	fmt.Fprintf(os.Stderr, "[cluster] Starting MinIO on port %d ...\n", mc.minioPort)
	minioEndpoint := fmt.Sprintf("http://127.0.0.1:%d", mc.minioPort)
	minioData := mc.dataDir + "/minio-data"
	minioCmd := exec.Command(mc.minioBin, "server", minioData,
		"--address", fmt.Sprintf(":%d", mc.minioPort))
	if err := mc.startProcess("minio", minioCmd); err != nil {
		return err
	}
	if err := mc.waitMinioHealth(minioEndpoint, 30*time.Second); err != nil {
		return fmt.Errorf("minio health: %w", err)
	}
	fmt.Fprintf(os.Stderr, "[cluster] MinIO is healthy\n")

	// 3. Create S3 bucket.
	fmt.Fprintf(os.Stderr, "[cluster] Creating S3 bucket ...\n")
	if err := mc.createBucket(minioEndpoint); err != nil {
		return fmt.Errorf("create bucket: %w", err)
	}

	// 4. Start tiup playground.
	//
	// tiup handles PD, TiKV, TiDB, Prometheus, and Grafana with standard
	// TiDB dashboards.  We just pass our custom TiKV binary + config.
	fmt.Fprintf(os.Stderr, "[cluster] Starting tiup playground (tag=%s) ...\n", mc.tiupTag)
	tiupArgs := []string{"playground",
		"--mode", "tidb",
		"--tiflash", "0",
		"--kv", strconv.Itoa(mc.tikvCount),
		"--kv.binpath", mc.tikvBin,
		"--kv.config", tikvConf,
		"--pd.port", strconv.Itoa(mc.pdPort),
		"--tag", mc.tiupTag,
	}
	if mc.pdBinpath != "" {
		tiupArgs = append(tiupArgs, "--pd.binpath", mc.pdBinpath)
	}
	if mc.tidbBinpath != "" {
		tiupArgs = append(tiupArgs, "--db.binpath", mc.tidbBinpath)
	}
	mc.tiupCmd = exec.Command("tiup", tiupArgs...)
	// Set process group so we can kill the entire group on stop.
	mc.tiupCmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	// Route tiup output to a log file (it's noisy with download bars).
	tiupLog, err := os.Create(mc.dataDir + "/tiup.log")
	if err != nil {
		return fmt.Errorf("create tiup.log: %w", err)
	}
	mc.tiupCmd.Stdout = tiupLog
	mc.tiupCmd.Stderr = tiupLog
	if err := mc.tiupCmd.Start(); err != nil {
		tiupLog.Close()
		return fmt.Errorf("start tiup playground: %w", err)
	}
	tiupLog.Close()

	// 5. Wait for PD.
	mc.pdAddr = fmt.Sprintf("127.0.0.1:%d", mc.pdPort)
	mc.Cluster = NewCluster(mc.pdAddr, mc.tikvBin)
	if err := mc.waitPDHealthy(90 * time.Second); err != nil {
		return fmt.Errorf("pd health: %w", err)
	}
	fmt.Fprintf(os.Stderr, "[cluster] PD is healthy\n")

	// 6. Wait for all TiKV stores.
	if err := mc.waitForStores(mc.tikvCount, 60*time.Second); err != nil {
		return fmt.Errorf("wait for stores: %w", err)
	}
	infos, _ := mc.GetStoreInfo()
	for _, s := range infos {
		fmt.Fprintf(os.Stderr, "[cluster]  Store %d: %s (state=%s, status=%s)\n",
			s.ID, s.Address, s.StateName, s.StatusAddr)
	}

	// 7. Wait for TiDB (discover port from tiup's dsn file).
	tidbPort, err := mc.discoverTiDBPort(60 * time.Second)
	if err != nil {
		return fmt.Errorf("discover tidb port: %w", err)
	}
	mc.tidbAddr = fmt.Sprintf("127.0.0.1:%d", tidbPort)
	mc.Cluster.TiDBAddr = mc.tidbAddr
	if err := mc.waitTiDBSQLReady(30 * time.Second); err != nil {
		return fmt.Errorf("tidb sql: %w", err)
	}
	fmt.Fprintf(os.Stderr, "[cluster] TiDB is online at %s\n", mc.tidbAddr)

	// 8. Disable fair locking to avoid allow_lock_with_conflict (not supported on CSE engine).
	fmt.Fprintf(os.Stderr, "[cluster] Disabling pessimistic_txn_fair_locking ...\n")
	if err := mc.disableFairLocking(); err != nil {
		fmt.Fprintf(os.Stderr, "[cluster] Warning: failed to disable fair locking: %v\n", err)
	}

	// 9. Configure 2F1A.
	if mc.pdBinpath != "" {
		fmt.Fprintf(os.Stderr, "[cluster] Configuring 2F1A witness ...\n")
		if err := mc.configure2F1A(); err != nil {
			fmt.Fprintf(os.Stderr, "[cluster] Warning: 2F1A setup failed: %v\n", err)
		}
	} else {
		fmt.Fprintf(os.Stderr, "[cluster] Skipping 2F1A (no custom PD binary, witness not supported by default tiup PD)\n")
	}

	// Print monitoring URLs.
	fmt.Fprintf(os.Stderr, "[cluster] Prometheus: http://127.0.0.1:9090\n")
	fmt.Fprintf(os.Stderr, "[cluster] Grafana:    http://127.0.0.1:3000\n")

	return nil
}

// tiupDataDir returns the tiup data directory for our tag.
func (mc *ManagedCluster) tiupDataDir() string {
	return filepath.Join(os.Getenv("HOME"), ".tiup", "data", mc.tiupTag)
}

// discoverTiDBPort reads the tiup data directory's dsn file to discover
// the TiDB port.  Polls until the file exists and contains a valid port.
func (mc *ManagedCluster) discoverTiDBPort(timeout time.Duration) (int, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		dsnFile := filepath.Join(mc.tiupDataDir(), "dsn")
		data, err := os.ReadFile(dsnFile)
		if err != nil {
			time.Sleep(500 * time.Millisecond)
			continue
		}
		// Format: mysql://root@127.0.0.1:4000
		s := strings.TrimSpace(string(data))
		// Find last colon-separated port.
		if idx := strings.LastIndex(s, ":"); idx >= 0 {
			portStr := strings.TrimRight(s[idx+1:], "/ \n\r")
			if port, err := strconv.Atoi(portStr); err == nil && port > 0 {
				return port, nil
			}
		}
		time.Sleep(500 * time.Millisecond)
	}
	// Fallback: assume default TiDB port.
	fmt.Fprintf(os.Stderr, "[cluster] Warning: could not discover TiDB port from dsn, trying 4000\n")
	return 4000, nil
}

// Stop shuts down the cluster: kill tiup playground → kill MinIO.
func (mc *ManagedCluster) Stop() {
	if mc.tiupCmd != nil && mc.tiupCmd.Process != nil {
		fmt.Fprintf(os.Stderr, "[cluster] Stopping tiup playground (PID %d) ...\n",
			mc.tiupCmd.Process.Pid)
		// Send SIGTERM to the process group; tiup-playground will clean
		// up its children (PD, TiKV, TiDB, Prometheus, Grafana).
		syscall.Kill(-mc.tiupCmd.Process.Pid, syscall.SIGTERM)
		mc.tiupCmd.Wait()
		fmt.Fprintf(os.Stderr, "[cluster] tiup playground stopped\n")
	}

	// Kill any remaining processes we started directly.
	for _, p := range mc.processes {
		p.Kill()
		p.Wait()
	}
	mc.processes = nil

	if !mc.keepDataDir {
		fmt.Fprintf(os.Stderr, "[cluster] Removing data directory: %s\n", mc.dataDir)
		os.RemoveAll(mc.dataDir)
	} else {
		fmt.Fprintf(os.Stderr, "[cluster] Data directory preserved: %s\n", mc.dataDir)
	}
}

// KeepLogs preserves the data directory on stop (useful for debugging).
func (mc *ManagedCluster) KeepLogs() {
	mc.keepDataDir = true
}

// startProcess starts a command and tracks its process.
func (mc *ManagedCluster) startProcess(name string, cmd *exec.Cmd) error {
	cmd.Stdout = os.Stderr
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start %s: %w", name, err)
	}
	mc.processes = append(mc.processes, cmd.Process)
	return nil
}

// waitPort waits until a TCP port is reachable.
func (mc *ManagedCluster) waitPort(port int, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", addr, 1*time.Second)
		if err == nil {
			conn.Close()
			return nil
		}
		time.Sleep(500 * time.Millisecond)
	}
	return fmt.Errorf("port %d not reachable within %v", port, timeout)
}

// waitPDHealthy polls PD's health endpoint until it responds OK.
func (mc *ManagedCluster) waitPDHealthy(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if err := mc.Cluster.CheckPDHealthy(); err == nil {
			return nil
		}
		time.Sleep(500 * time.Millisecond)
	}
	return fmt.Errorf("PD not healthy within %v", timeout)
}

// waitMinioHealth polls MinIO's health endpoint.
func (mc *ManagedCluster) waitMinioHealth(endpoint string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		resp, err := http.Get(endpoint + "/minio/health/live")
		if err == nil && resp.StatusCode == http.StatusOK {
			resp.Body.Close()
			return nil
		}
		if err == nil {
			resp.Body.Close()
		}
		time.Sleep(500 * time.Millisecond)
	}
	return fmt.Errorf("MinIO not healthy within %v", timeout)
}

// createBucket creates the S3 bucket via MinIO Client (mc).
func (mc *ManagedCluster) createBucket(endpoint string) error {
	// Use mc alias set + mb to create bucket.
	aliasCmd := exec.Command(mc.mcBin, "alias", "set", "local", endpoint,
		"minioadmin", "minioadmin")
	if out, err := aliasCmd.CombinedOutput(); err != nil {
		return fmt.Errorf("mc alias: %w, output: %s", err, string(out))
	}
	mbCmd := exec.Command(mc.mcBin, "mb", "local/chaos-test")
	if out, err := mbCmd.CombinedOutput(); err != nil {
		return fmt.Errorf("mc mb: %w, output: %s", err, string(out))
	}
	return nil
}

// waitForStores polls PD until n stores have registered.
func (mc *ManagedCluster) waitForStores(n int, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		infos, err := mc.Cluster.GetStoreInfo()
		if err == nil && len(infos) >= n {
			allUp := true
			for _, s := range infos {
				if s.StateName != "Up" {
					allUp = false
					break
				}
			}
			if allUp {
				return nil
			}
		}
		time.Sleep(500 * time.Millisecond)
	}
	// Dump store info for debugging.
	infos, _ := mc.Cluster.GetStoreInfo()
	for _, s := range infos {
		fmt.Fprintf(os.Stderr, "[cluster]  Store %d: %s (state=%s)\n",
			s.ID, s.Address, s.StateName)
	}
	return fmt.Errorf("only got %d/%d stores within %v",
		func() int {
			if infos != nil {
				return len(infos)
			}
			return 0
		}(), n, timeout)
}

// waitTiDBSQLReady polls TiDB until a basic SQL query succeeds.
func (mc *ManagedCluster) waitTiDBSQLReady(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	addr := mc.tidbAddr
	dsn := fmt.Sprintf("root@tcp(%s)/test", addr)
	for time.Now().Before(deadline) {
		db, err := sql.Open("mysql", dsn)
		if err != nil {
			time.Sleep(500 * time.Millisecond)
			continue
		}
		var val int
		if err := db.QueryRow("SELECT 1").Scan(&val); err == nil && val == 1 {
			db.Close()
			return nil
		}
		db.Close()
		time.Sleep(500 * time.Millisecond)
	}
	return fmt.Errorf("TiDB SQL not ready within %v", timeout)
}

// configure2F1A enables witness and sets up 2F1A placement rules.
func (mc *ManagedCluster) configure2F1A() error {
	// Step 1: Enable witness in schedule config.
	scheduleBody := map[string]string{"enable-witness": "true"}
	data, err := json.Marshal(scheduleBody)
	if err != nil {
		return fmt.Errorf("marshal schedule config: %w", err)
	}
	resp, err := http.Post(mc.pdURL("/pd/api/v1/config/schedule"),
		"application/json", bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("post schedule config: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		return fmt.Errorf("post schedule config: status %d, body: %s",
			resp.StatusCode, string(body))
	}
	resp.Body.Close()

	// Step 2: Add Extended Raft witness rule.
	witnessRule := map[string]interface{}{
		"group_id":  "pd",
		"id":        "witness",
		"index":     100,
		"start_key": "",
		"end_key":   "",
		"role":      "witness",
		"count":     1,
	}
	data, err = json.Marshal(witnessRule)
	if err != nil {
		return fmt.Errorf("marshal witness rule: %w", err)
	}
	resp, err = http.Post(mc.pdURL("/pd/api/v1/config/rule"),
		"application/json", bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("post witness rule: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		return fmt.Errorf("post witness rule: status %d, body: %s",
			resp.StatusCode, string(body))
	}
	resp.Body.Close()

	// Step 3: Wait for witness peers in all regions.
	fmt.Fprintf(os.Stderr, "[cluster] Waiting for witness peers on all regions ...\n")
	return mc.waitWitnessRegions(60 * time.Second)
}

// waitWitnessRegions polls PD until every region has at least one witness peer.
func (mc *ManagedCluster) waitWitnessRegions(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		regions, err := mc.getAllRegions()
		if err != nil {
			time.Sleep(500 * time.Millisecond)
			continue
		}
		if len(regions) == 0 {
			time.Sleep(500 * time.Millisecond)
			continue
		}
		allHaveWitness := true
		for _, r := range regions {
			hasWitness := false
			for _, p := range r.Peers {
				if p.IsWitness {
					hasWitness = true
					break
				}
			}
			if !hasWitness {
				detail := mc.GetRegionInfo(r.ID)
				if detail != nil {
					for _, p := range detail.Peers {
						if p.IsWitness {
							hasWitness = true
							break
						}
					}
				}
			}
			if !hasWitness {
				allHaveWitness = false
				break
			}
		}
		if allHaveWitness {
			return nil
		}
		time.Sleep(500 * time.Millisecond)
	}
		return fmt.Errorf("not all regions have witness peers within %v", timeout)
}

// disableFairLocking disables fair locking to avoid allow_lock_with_conflict
// (not supported by CSE engine). It connects to TiDB via SQL and sets the
// global variable.
func (mc *ManagedCluster) disableFairLocking() error {
	dsn := fmt.Sprintf("root@tcp(%s)/test?timeout=5s", mc.tidbAddr)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return fmt.Errorf("open tidb: %w", err)
	}
	defer db.Close()

	if _, err := db.Exec("SET GLOBAL tidb_pessimistic_txn_fair_locking = OFF"); err != nil {
		return fmt.Errorf("set global fair_locking: %w", err)
	}
	return nil
}
