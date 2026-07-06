package main

import (
	"fmt"
	"os/exec"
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
