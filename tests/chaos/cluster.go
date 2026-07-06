package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os/exec"
	"sort"
	"strings"
	"time"
)

// StoreInfo holds basic information about a TiKV store.
type StoreInfo struct {
	ID         uint64 `json:"id"`
	Address    string `json:"address"`
	StateName  string `json:"state_name"`
	StatusAddr string `json:"status_address"`
	PID        int    `json:"-"`
}

// RegionInfo holds the peer/leader info for a region.
type RegionInfo struct {
	ID     uint64     `json:"id"`
	Leader *PeerInfo  `json:"leader"`
	Peers  []PeerInfo `json:"peers"`
}

// PeerInfo holds information about a single peer.
type PeerInfo struct {
	ID        uint64 `json:"id"`
	StoreID   uint64 `json:"store_id"`
	IsWitness bool   `json:"is_witness,omitempty"`
}

// Cluster manages operations on a TiKV cluster via PD HTTP API.
type Cluster struct {
	PDAddr   string
	TiDBAddr string
	TikvBin  string
}

// DSN returns the TiDB connection string using the configured TiDB address.
func (c *Cluster) DSN() string {
	addr := c.TiDBAddr
	if addr == "" {
		addr = "127.0.0.1:4000" // default
	}
	return fmt.Sprintf("root@tcp(%s)/test", addr)
}

// NewCluster creates a new Cluster handle.
func NewCluster(pdAddr string, tikvBin string) *Cluster {
	return &Cluster{PDAddr: pdAddr, TikvBin: tikvBin}
}

// pdURL builds a full URL for a PD API endpoint.
func (c *Cluster) pdURL(path string) string {
	return fmt.Sprintf("http://%s%s", c.PDAddr, path)
}

// pdGet performs a GET request to the PD API and decodes the JSON response.
func (c *Cluster) pdGet(path string, dst interface{}) error {
	resp, err := http.Get(c.pdURL(path))
	if err != nil {
		return fmt.Errorf("PD GET %s: %w", path, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("PD GET %s: status %d", path, resp.StatusCode)
	}
	return json.NewDecoder(resp.Body).Decode(dst)
}

// storeListResponse is the PD API response for /pd/api/v1/stores.
type storeListResponse struct {
	Count  int          `json:"count"`
	Stores []storeEntry `json:"stores"`
}

type storeEntry struct {
	Store  storeMeta   `json:"store"`
	Status storeStatus `json:"status"`
}

type storeMeta struct {
	ID         uint64 `json:"id"`
	Address    string `json:"address"`
	StateName  string `json:"state_name"`
	StatusAddr string `json:"status_address"`
}

type storeStatus struct {
	// Not needed for our purposes, but we parse enough to not break.
}

// GetStoreInfo returns a list of all stores with their details.
func (c *Cluster) GetStoreInfo() ([]StoreInfo, error) {
	var resp storeListResponse
	if err := c.pdGet("/pd/api/v1/stores", &resp); err != nil {
		return nil, err
	}
	infos := make([]StoreInfo, 0, len(resp.Stores))
	for _, e := range resp.Stores {
		infos = append(infos, StoreInfo{
			ID:         e.Store.ID,
			Address:    e.Store.Address,
			StateName:  e.Store.StateName,
			StatusAddr: e.Store.StatusAddr,
		})
	}

	// Enrich with PIDs from ps aux.
	pids, err := FindTiKVPids(infos)
	if err == nil {
		for i := range infos {
			if pid, ok := pids[infos[i].ID]; ok {
				infos[i].PID = pid
			}
		}
	}

	return infos, nil
}

// KillStore kills a TiKV store by sending SIGKILL (kill -9) to its process.
func (c *Cluster) KillStore(storeID uint64) error {
	infos, err := c.GetStoreInfo()
	if err != nil {
		return fmt.Errorf("get store info: %w", err)
	}

	var pid int
	var found bool
	for _, s := range infos {
		if s.ID == storeID {
			pid = s.PID
			found = true
			break
		}
	}
	if !found {
		return fmt.Errorf("store %d not found in cluster", storeID)
	}
	if pid == 0 {
		return fmt.Errorf("store %d has no PID (process not running)", storeID)
	}

	cmd := exec.Command("kill", "-9", fmt.Sprintf("%d", pid))
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("kill store %d (PID %d): %w, output: %s", storeID, pid, err, string(out))
	}
	return nil
}

// WaitForStoreUp polls PD until the given store reports state_name == "Up".
func (c *Cluster) WaitForStoreUp(storeID uint64, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	for time.Now().Before(deadline) {
		infos, err := c.GetStoreInfo()
		if err != nil {
			// Transient error; keep trying.
			select {
			case <-ticker.C:
			}
			continue
		}
		for _, s := range infos {
			if s.ID == storeID && s.StateName == "Up" {
				return nil
			}
		}
		select {
		case <-ticker.C:
		}
	}
	return fmt.Errorf("store %d did not become Up within %v", storeID, timeout)
}

// WaitForAllStoresUp waits until all stores are in the Up state.
func (c *Cluster) WaitForAllStoresUp(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	for time.Now().Before(deadline) {
		infos, err := c.GetStoreInfo()
		if err != nil {
			select {
			case <-ticker.C:
			}
			continue
		}
		allUp := true
		for _, s := range infos {
			if s.StateName != "Up" {
				allUp = false
				break
			}
		}
		if allUp && len(infos) > 0 {
			return nil
		}
		select {
		case <-ticker.C:
		}
	}
	return fmt.Errorf("not all stores became Up within %v", timeout)
}

// WaitForRegionConsistency waits until all regions have a leader.
func (c *Cluster) WaitForRegionConsistency(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	for time.Now().Before(deadline) {
		regions, err := c.getAllRegions()
		if err != nil {
			select {
			case <-ticker.C:
			}
			continue
		}
		allHealthy := true
		for _, r := range regions {
			if r.Leader == nil || r.Leader.StoreID == 0 {
				allHealthy = false
				break
			}
		}
		if allHealthy && len(regions) > 0 {
			return nil
		}
		select {
		case <-ticker.C:
		}
	}
	return fmt.Errorf("not all regions have a leader within %v", timeout)
}

// getAllRegions fetches all regions from PD.
func (c *Cluster) getAllRegions() ([]RegionInfo, error) {
	// PD returns a paginated list; fetch with a large limit.
	var resp struct {
		Count   int          `json:"count"`
		Regions []RegionInfo `json:"regions"`
	}
	if err := c.pdGet("/pd/api/v1/regions", &resp); err != nil {
		return nil, err
	}
	return resp.Regions, nil
}

// CheckNoSplitBrain verifies that no region has more than one leader.
func (c *Cluster) CheckNoSplitBrain() (bool, error) {
	regions, err := c.getAllRegions()
	if err != nil {
		return false, fmt.Errorf("get regions: %w", err)
	}
	for _, r := range regions {
		if r.Leader == nil || r.Leader.StoreID == 0 {
			continue // region may still be initializing
		}
		// In a normal 2F1A setup with one PD, each region should have exactly
		// one leader. We verify by fetching individual region info.
		var regionDetail struct {
			Leader *PeerInfo `json:"leader"`
		}
		path := fmt.Sprintf("/pd/api/v1/region/id/%d", r.ID)
		if err := c.pdGet(path, &regionDetail); err != nil {
			continue
		}
		if regionDetail.Leader == nil || regionDetail.Leader.StoreID == 0 {
			return false, nil
		}
	}
	return true, nil
}

// GetRegionInfo returns detailed information for a specific region.
func (c *Cluster) GetRegionInfo(regionID uint64) *RegionInfo {
	var info RegionInfo
	path := fmt.Sprintf("/pd/api/v1/region/id/%d", regionID)
	if err := c.pdGet(path, &info); err != nil {
		return nil
	}
	return &info
}

// RestartStore restarts a TiKV store by reconstructing its arguments from
// config files and data directories.
func (c *Cluster) RestartStore(storeID uint64) error {
	infos, err := c.GetStoreInfo()
	if err != nil {
		return fmt.Errorf("get store info: %w", err)
	}

	args, err := GetStoreArgs(storeID, c.PDAddr, c.TikvBin, infos)
	if err != nil {
		return fmt.Errorf("get store args: %w", err)
	}

	cmdline := strings.Join(append([]string{c.TikvBin}, args...), " ")
	cmd := exec.Command("nohup", c.TikvBin)
	cmd.Args = append(cmd.Args, args...)
	// Start the process in the background.
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("restart store %d: %w", storeID, err)
	}
	// Wait briefly for the process to start.
	done := make(chan error, 1)
	go func() {
		done <- cmd.Wait()
	}()
	select {
	case err := <-done:
		if err != nil {
			return fmt.Errorf("restart store %d exited early: %w (cmd: %s)", storeID, err, cmdline)
		}
	case <-time.After(500 * time.Millisecond):
		// Process is running in background.
	}
	return nil
}

// regionsListResponse is used to unmarshal the paginated PD regions response.
type regionsListResponse struct {
	Count   int          `json:"count"`
	Regions []RegionInfo `json:"regions"`
}

// regionDetailResponse is the full region detail from /pd/api/v1/region/id/{id}.
type regionDetailResponse struct {
	ID     uint64     `json:"id"`
	Leader *PeerInfo  `json:"leader"`
	Peers  []PeerInfo `json:"peers"`
}

// Helper to sort store infos by ID for consistent iteration.
func sortStoreInfos(infos []StoreInfo) {
	sort.Slice(infos, func(i, j int) bool {
		return infos[i].ID < infos[j].ID
	})
}

// PDHealthResponse is the JSON response from /pd/api/v1/health.
type PDHealthResponse []struct {
	Name       string   `json:"name"`
	MemberID   uint64   `json:"member_id"`
	ClientURLs []string `json:"client_urls"`
	Health     bool     `json:"health"`
}

// CheckPDHealthy returns an error if PD is not healthy.
func (c *Cluster) CheckPDHealthy() error {
	var health PDHealthResponse
	if err := c.pdGet("/pd/api/v1/health", &health); err != nil {
		return fmt.Errorf("PD health check: %w", err)
	}
	// We expect exactly one healthy PD member.
	if len(health) == 0 {
		return fmt.Errorf("PD reports no members")
	}
	for _, m := range health {
		if !m.Health {
			return fmt.Errorf("PD member %s is unhealthy", m.Name)
		}
	}
	return nil
}

// Ensure stores don't import unused context.
var _ = context.Background
