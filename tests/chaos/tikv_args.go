package main

import (
	"fmt"
	"os"
	"strconv"
	"strings"
)

// FindTiKVPids returns a map from store_id to PID by scanning /proc for
// tikv-server processes and matching their cmdline addresses against PD
// store info. Uses /proc directly instead of `ps aux` to avoid cmdline
// truncation when stdout is a pipe.
func FindTiKVPids(storeInfos []StoreInfo) (map[uint64]int, error) {
	// Build a map from address → storeID
	addrToStore := make(map[string]uint64)
	for _, s := range storeInfos {
		addrToStore[s.Address] = s.ID
	}

	result := make(map[uint64]int)
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return nil, fmt.Errorf("read /proc: %w", err)
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		pid, err := strconv.Atoi(entry.Name())
		if err != nil {
			continue // not a numeric PID directory
		}
		data, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
		if err != nil {
			continue // process may have exited
		}
		// cmdline is null-separated; convert to space-separated for matching.
		cmdline := strings.ReplaceAll(string(data), "\x00", " ")
		if !strings.Contains(cmdline, "tikv-server") {
			continue
		}
		for addr, storeID := range addrToStore {
			if strings.Contains(cmdline, addr) {
				result[storeID] = pid
				break
			}
		}
	}
	return result, nil
}
