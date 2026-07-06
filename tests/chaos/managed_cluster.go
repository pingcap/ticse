package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"syscall"
	"time"
)

// ManagedCluster manages the full lifecycle of a test cluster:
// MinIO → PD → TiKV → TiDB, including 2F1A configuration.
type ManagedCluster struct {
	pdBin    string
	tikvBin  string
	tidbBin  string
	minioBin string
	mcBin    string
	dataDir  string

	pdPort    int
	tidbPort  int
	minioPort int
	tikvPorts []int
	tikvCount int

	processes []*os.Process
	*Cluster
}

// NewManagedCluster creates a ManagedCluster. Call Start() to boot, Stop() to clean up.
func NewManagedCluster(pdBin, tikvBin, tidbBin, minioBin, mcBin string, tikvCount int) *ManagedCluster {
	return &ManagedCluster{
		pdBin:     pdBin,
		tikvBin:   tikvBin,
		tidbBin:   tidbBin,
		minioBin:  minioBin,
		mcBin:     mcBin,
		tikvCount: tikvCount,
	}
}

// freePort allocates a random available TCP port by binding to :0.
// The port is freed on return so callers must be quick to use it.
func freePort() int {
	l, err := net.Listen("tcp", ":0")
	if err != nil {
		panic(fmt.Sprintf("freePort: %v", err))
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	return port
}

// Start boots the full cluster: MinIO, PD, TiKV nodes, TiDB, then configures 2F1A.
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

	// Allocate ports.
	mc.minioPort = freePort()
	mc.pdPort = freePort()
	pdPeerPort := freePort()
	mc.tidbPort = freePort()
	tidbStatusPort := freePort()

	mc.tikvPorts = make([]int, mc.tikvCount)
	tikvStatusPorts := make([]int, mc.tikvCount)
	for i := 0; i < mc.tikvCount; i++ {
		mc.tikvPorts[i] = freePort()
		tikvStatusPorts[i] = freePort()
	}

	minioEndpoint := fmt.Sprintf("http://127.0.0.1:%d", mc.minioPort)
	s3Endpoint := minioEndpoint

	// 2. Start MinIO.
	fmt.Fprintf(os.Stderr, "[cluster] Starting MinIO on port %d ...\n", mc.minioPort)
	minioData := mc.dataDir + "/minio-data"
	minioCmd := exec.Command(mc.minioBin, "server", minioData, "--address", fmt.Sprintf(":%d", mc.minioPort))
	if err := mc.startProcess("minio", minioCmd); err != nil {
		return err
	}
	if err := mc.waitMinioHealth(minioEndpoint, 30*time.Second); err != nil {
		return fmt.Errorf("minio health: %w", err)
	}
	fmt.Fprintf(os.Stderr, "[cluster] MinIO is healthy\n")

	// 3. Create S3 bucket via mc.
	fmt.Fprintf(os.Stderr, "[cluster] Creating S3 bucket ...\n")
	if err := mc.createBucket(minioEndpoint); err != nil {
		return fmt.Errorf("create bucket: %w", err)
	}

	// 4. Write PD config.
	pdConf := mc.dataDir + "/pd.toml"
	pdConfContent := `[replication]
max-replicas = 2

[keyspace]
pre-alloc = ["SYSTEM"]

[schedule]
patrol-region-interval = "100ms"
max-store-down-time = "30s"
`
	if err := os.WriteFile(pdConf, []byte(pdConfContent), 0644); err != nil {
		return fmt.Errorf("write pd.toml: %w", err)
	}

	// 5. Start PD.
	fmt.Fprintf(os.Stderr, "[cluster] Starting PD on port %d (peer %d) ...\n", mc.pdPort, pdPeerPort)
	if err := os.MkdirAll(mc.dataDir+"/pd-0/data", 0750); err != nil {
		return fmt.Errorf("create pd-0/data: %w", err)
	}
	pdCmd := exec.Command(mc.pdBin,
		"--name=pd-0",
		"--config="+pdConf,
		"--data-dir="+mc.dataDir+"/pd-0/data",
		"--peer-urls=http://127.0.0.1:"+strconv.Itoa(pdPeerPort),
		"--advertise-peer-urls=http://127.0.0.1:"+strconv.Itoa(pdPeerPort),
		"--client-urls=http://127.0.0.1:"+strconv.Itoa(mc.pdPort),
		"--advertise-client-urls=http://127.0.0.1:"+strconv.Itoa(mc.pdPort),
		"--log-file="+mc.dataDir+"/pd-0/pd.log",
		"--initial-cluster=pd-0=http://127.0.0.1:"+strconv.Itoa(pdPeerPort),
	)
	if err := mc.startProcess("pd", pdCmd); err != nil {
		return err
	}
	// Initialize the embedded Cluster now that we know pdPort.
	mc.Cluster = NewCluster(fmt.Sprintf("127.0.0.1:%d", mc.pdPort), mc.tikvBin)
	if err := mc.waitPDHealthy(30 * time.Second); err != nil {
		return fmt.Errorf("pd health: %w", err)
	}
	fmt.Fprintf(os.Stderr, "[cluster] PD is healthy\n")

	// 6. Write TiKV configs and start TiKV nodes.
	for i := 0; i < mc.tikvCount; i++ {
		tikvConf := fmt.Sprintf("%s/tikv-%d.toml", mc.dataDir, i)
		tikvConfContent := fmt.Sprintf(`[storage]
reserve-space = 0
reserve-raft-space = 0
api-version = 2
enable-ttl = true

[dfs]
prefix = "tikv"
s3-endpoint = "%s"
s3-key-id = "minioadmin"
s3-secret-key = "minioadmin"
s3-bucket = "cse-test"
s3-region = "local"

[rfengine]
wal-sync-dir = "%s/tikv-%d/raft-wal"
`, s3Endpoint, mc.dataDir, i)

		if err := os.WriteFile(tikvConf, []byte(tikvConfContent), 0644); err != nil {
			return fmt.Errorf("write tikv-%d.toml: %w", i, err)
		}

		// 7. Start TiKV.
		port := mc.tikvPorts[i]
		statusPort := tikvStatusPorts[i]
		fmt.Fprintf(os.Stderr, "[cluster] Starting TiKV-%d on port %d (status %d) ...\n", i, port, statusPort)
		tikvDataDir := fmt.Sprintf("%s/tikv-%d/data", mc.dataDir, i)
		tikvLogFile := fmt.Sprintf("%s/tikv-%d/tikv.log", mc.dataDir, i)
		if err := os.MkdirAll(tikvDataDir, 0750); err != nil {
			return fmt.Errorf("create tikv-%d/data: %w", i, err)
		}
		tikvCmd := exec.Command(mc.tikvBin,
			"--addr=127.0.0.1:"+strconv.Itoa(port),
			"--advertise-addr=127.0.0.1:"+strconv.Itoa(port),
			"--status-addr=127.0.0.1:"+strconv.Itoa(statusPort),
			"--pd-endpoints=http://127.0.0.1:"+strconv.Itoa(mc.pdPort),
			"--config="+tikvConf,
			"--data-dir="+tikvDataDir,
			"--log-file="+tikvLogFile,
		)
		if err := mc.startProcess(fmt.Sprintf("tikv-%d", i), tikvCmd); err != nil {
			return err
		}
	}

	// Wait for all TiKV stores to register with PD.
	fmt.Fprintf(os.Stderr, "[cluster] Waiting for %d TiKV stores to register ...\n", mc.tikvCount)
	if err := mc.waitStoreCount(mc.tikvCount, 60*time.Second); err != nil {
		return fmt.Errorf("wait for stores: %w", err)
	}
	fmt.Fprintf(os.Stderr, "[cluster] All TiKV stores registered\n")

	// 8. Write TiDB config.
	tidbConfContent := fmt.Sprintf(`keyspace-name = "SYSTEM"
split-table = true
store = "tikv"
path = "127.0.0.1:%d"
`, mc.pdPort)
	tidbConf := mc.dataDir + "/tidb.toml"
	if err := os.WriteFile(tidbConf, []byte(tidbConfContent), 0644); err != nil {
		return fmt.Errorf("write tidb.toml: %w", err)
	}

	// 9. Start TiDB.
	fmt.Fprintf(os.Stderr, "[cluster] Starting TiDB on port %d (status %d) ...\n", mc.tidbPort, tidbStatusPort)
	if err := os.MkdirAll(mc.dataDir+"/tidb-0", 0750); err != nil {
		return fmt.Errorf("create tidb-0 dir: %w", err)
	}
	tidbCmd := exec.Command(mc.tidbBin,
		"-P", strconv.Itoa(mc.tidbPort),
		"--store=tikv",
		"--host=0.0.0.0",
		"--status="+strconv.Itoa(tidbStatusPort),
		"--path=127.0.0.1:"+strconv.Itoa(mc.pdPort),
		"--config="+tidbConf,
		"--log-file="+mc.dataDir+"/tidb-0/tidb.log",
	)
	if err := mc.startProcess("tidb", tidbCmd); err != nil {
		return err
	}
	if err := mc.waitPort(mc.tidbPort, 90*time.Second); err != nil {
		return fmt.Errorf("tidb port: %w", err)
	}
	fmt.Fprintf(os.Stderr, "[cluster] TiDB is online\n")

	// 10. Configure 2F1A.
	fmt.Fprintf(os.Stderr, "[cluster] Configuring 2F1A ...\n")
	if err := mc.configure2F1A(); err != nil {
		return fmt.Errorf("configure 2F1A: %w", err)
	}
	fmt.Fprintf(os.Stderr, "[cluster] 2F1A configured successfully\n")

	return nil
}

// Stop kills all child processes (TiDB → TiKV → PD → MinIO) and removes the data directory.
func (mc *ManagedCluster) Stop() {
	// Kill all processes in reverse order.
	for i := len(mc.processes) - 1; i >= 0; i-- {
		if err := mc.processes[i].Signal(syscall.SIGKILL); err != nil {
			fmt.Fprintf(os.Stderr, "[cluster] kill process %d: %v\n", mc.processes[i].Pid, err)
		}
	}
	mc.processes = nil

	// Clean up data directory.
	if mc.dataDir != "" {
		if err := os.RemoveAll(mc.dataDir); err != nil {
			fmt.Fprintf(os.Stderr, "[cluster] remove data dir %s: %v\n", mc.dataDir, err)
		}
	}
}

// startProcess starts a command and tracks it in the processes slice.
func (mc *ManagedCluster) startProcess(name string, cmd *exec.Cmd) error {
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start %s: %w", name, err)
	}
	mc.processes = append(mc.processes, cmd.Process)
	return nil
}

// waitMinioHealth polls the MinIO health endpoint until it responds or times out.
func (mc *ManagedCluster) waitMinioHealth(endpoint string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	url := endpoint + "/minio/health/live"
	for time.Now().Before(deadline) {
		resp, err := http.Get(url)
		if err == nil && resp.StatusCode == http.StatusOK {
			resp.Body.Close()
			return nil
		}
		if err == nil {
			resp.Body.Close()
		}
		time.Sleep(500 * time.Millisecond)
	}
	return fmt.Errorf("minio not healthy within %v", timeout)
}

// createBucket creates the cse-test S3 bucket via mc.
func (mc *ManagedCluster) createBucket(endpoint string) error {
	// Set alias.
	setCmd := exec.Command(mc.mcBin, "alias", "set", "local", endpoint, "minioadmin", "minioadmin")
	if out, err := setCmd.CombinedOutput(); err != nil {
		return fmt.Errorf("mc alias set: %w, output: %s", err, string(out))
	}
	// Create bucket.
	mbCmd := exec.Command(mc.mcBin, "mb", "local/cse-test")
	if out, err := mbCmd.CombinedOutput(); err != nil {
		// Bucket may already exist; that's OK.
		fmt.Fprintf(os.Stderr, "[cluster] mc mb (may already exist): %s\n", string(out))
	}
	return nil
}

// waitPDHealthy polls the PD health endpoint until PD reports healthy.
func (mc *ManagedCluster) waitPDHealthy(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	url := fmt.Sprintf("http://127.0.0.1:%d/pd/api/v1/health", mc.pdPort)
	for time.Now().Before(deadline) {
		resp, err := http.Get(url)
		if err == nil {
			var health PDHealthResponse
			if json.NewDecoder(resp.Body).Decode(&health) == nil {
				resp.Body.Close()
				allHealthy := len(health) > 0
				for _, m := range health {
					if !m.Health {
						allHealthy = false
					}
				}
				if allHealthy {
					return nil
				}
			} else {
				resp.Body.Close()
			}
		}
		time.Sleep(500 * time.Millisecond)
	}
	return fmt.Errorf("PD not healthy within %v", timeout)
}

// waitStoreCount polls PD until exactly N stores are registered and Up.
func (mc *ManagedCluster) waitStoreCount(n int, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		infos, err := mc.GetStoreInfo()
		if err != nil {
			time.Sleep(500 * time.Millisecond)
			continue
		}
		upCount := 0
		for _, s := range infos {
			if s.StateName == "Up" {
				upCount++
			}
		}
		if upCount >= n {
			return nil
		}
		time.Sleep(500 * time.Millisecond)
	}
	// For diagnostics, try one more time.
	infos, err := mc.GetStoreInfo()
	if err == nil {
		for _, s := range infos {
			fmt.Fprintf(os.Stderr, "[cluster]  Store %d: %s (state=%s)\n", s.ID, s.Address, s.StateName)
		}
	}
	return fmt.Errorf("only got %d/%d stores within %v", func() int {
		if err == nil {
			return len(infos)
		}
		return 0
	}(), n, timeout)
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

// configure2F1A enables witness and adds a scheduling rule, then waits for
// witness peers to appear in all regions.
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
		return fmt.Errorf("post schedule config: status %d, body: %s", resp.StatusCode, string(body))
	}
	resp.Body.Close()

	// Step 2: Add witness scheduling rule.
	rule := map[string]interface{}{
		"group_id":   "pd",
		"id":         "witness",
		"index":      100,
		"start_key":  "",
		"end_key":    "",
		"role":       "voter",
		"is_witness": true,
		"count":      1,
	}
	data, err = json.Marshal(rule)
	if err != nil {
		return fmt.Errorf("marshal rule: %w", err)
	}
	resp, err = http.Post(mc.pdURL("/pd/api/v1/config/rule"),
		"application/json", bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("post rule: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		return fmt.Errorf("post rule: status %d, body: %s", resp.StatusCode, string(body))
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
				// Fall back to detail API for authoritative answer.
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
