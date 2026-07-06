package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
)

// FindTiKVPids returns a map from store_id to PID by parsing ps aux output
// and matching against PD store addresses.
func FindTiKVPids(storeInfos []StoreInfo) (map[uint64]int, error) {
	// Build a map from address → storeID
	addrToStore := make(map[string]uint64)
	for _, s := range storeInfos {
		addrToStore[s.Address] = s.ID
	}

	// Run ps aux and filter for tikv-server processes.
	cmd := exec.Command("ps", "aux")
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("ps aux failed: %w", err)
	}

	result := make(map[uint64]int)
	lines := strings.Split(string(out), "\n")
	for _, line := range lines {
		if !strings.Contains(line, "tikv-server") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 11 {
			continue
		}
		// PID is the second field in ps aux output.
		pid, err := strconv.Atoi(fields[1])
		if err != nil {
			continue
		}

		// Check if this process's cmdline matches any store address.
		cmdline := strings.Join(fields[10:], " ")
		for addr, storeID := range addrToStore {
			if strings.Contains(cmdline, addr) {
				result[storeID] = pid
				break
			}
		}
	}
	return result, nil
}

// GetStoreArgsFromProc reconstructs the command-line arguments for restarting
// a TiKV store by reading the original process's /proc/<PID>/cmdline.
func GetStoreArgsFromProc(storeID uint64, storeInfos []StoreInfo) ([]string, error) {
	var info *StoreInfo
	for _, s := range storeInfos {
		if s.ID == storeID {
			info = &s
			break
		}
	}
	if info == nil {
		return nil, fmt.Errorf("store %d not found in PD store list", storeID)
	}
	if info.PID == 0 {
		return nil, fmt.Errorf("store %d has no PID (process not running)", storeID)
	}

	data, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(info.PID), "cmdline"))
	if err != nil {
		return nil, fmt.Errorf("read /proc/%d/cmdline: %w", info.PID, err)
	}
	// cmdline is NUL-separated; trim trailing NULs and split.
	trimmed := strings.TrimRight(string(data), "\x00")
	parts := strings.Split(trimmed, "\x00")
	if len(parts) <= 1 {
		return nil, fmt.Errorf("store %d (PID %d): no arguments in cmdline", storeID, info.PID)
	}
	// Skip argv[0] (binary path), return the rest.
	return parts[1:], nil
}

// GetStoreArgs reconstructs the command-line arguments for restarting a TiKV
// store. It reads the original process cmdline from /proc/<PID>/cmdline.
func GetStoreArgs(storeID uint64, pdAddr string, tikvBin string, storeInfos []StoreInfo) ([]string, error) {
	return GetStoreArgsFromProc(storeID, storeInfos)
}
