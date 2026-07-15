package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"os/signal"
	"strings"
	"sync"
	"time"
)

func main() {
	// CLI flags — attach mode.
	pdEndpoints := flag.String("pd-endpoints", "127.0.0.1:2379", "PD endpoints")
	tikvCount := flag.Int("tikv-count", 2, "Number of TiKV nodes")
	workloadFlag := flag.String("workload", "none", "Comma-separated workloads: counter,bank,set")
	nemesisFlag := flag.String("nemesis", "none", "Comma-separated nemesis: kill,pause,partition,cascade,cascade-2")
	killTargetFlag := flag.String("kill-target", "follower", "Kill nemesis target: random, follower, leader")
	concurrency := flag.Int("concurrency", 8, "Worker concurrency per workload")
	timeLimit := flag.Duration("time-limit", 10*time.Second, "How long to run")
	output := flag.String("output", "report.json", "Output report file")
	attach := flag.Bool("attach", true, "Attach to existing cluster (don't manage processes)")

	// CLI flags — managed mode.
	managed := flag.Bool("managed", false, "Manage cluster lifecycle (start/stop PD+TiKV+TiDB)")
	minioBin := flag.String("minio-bin", "", "MinIO binary path (managed mode)")
	mcBin := flag.String("mc-bin", "", "mc (MinIO Client) binary path (managed mode)")
	pdBinpath := flag.String("pd-binpath", "", "PD binary path (managed mode, optional, default: tiup-managed)")
	tidbBinpath := flag.String("tidb-binpath", "", "TiDB binary path (managed mode, optional, default: tiup-managed)")
	tikvCountManaged := flag.Int("tikv-count-managed", 2, "Number of TiKV nodes (managed mode)")
	flag.Parse()

	// --- Storage benchmark mode ---
	if *storageLoad {
		runStorageLoad()
		return
	}

	// --- Scale test mode ---
	if *scaleTest {
		runScaleTest()
		return
	}

	_ = tikvCount

	// --- Managed mode ---
	if *managed {
		runManaged(*tikvBin, *minioBin, *mcBin, *pdBinpath, *tidbBinpath,
			*tikvCountManaged, *workloadFlag, *nemesisFlag, *killTargetFlag,
			*concurrency, *timeLimit, *output)
		return
	}

	// --- Attach mode (default) ---
	_ = attach

	// Create cluster handle.
	cluster := NewCluster(*pdEndpoints, *tikvBin)

	// Verify cluster accessibility.
	if err := cluster.CheckPDHealthy(); err != nil {
		fmt.Fprintf(os.Stderr, "Cluster not accessible: %v\n", err)
		os.Exit(2)
	}
	fmt.Println("PD is healthy")
	infos, err := cluster.GetStoreInfo()
	if err != nil {
		fmt.Fprintf(os.Stderr, "Cannot list stores: %v\n", err)
		os.Exit(2)
	}
	for _, s := range infos {
		fmt.Printf("  Store %d: %s (state=%s)\n", s.ID, s.Address, s.StateName)
	}

	os.Exit(runWorkloads(cluster, *workloadFlag, *nemesisFlag, *killTargetFlag,
		*concurrency, *timeLimit, *output))
}

// runManaged starts a managed cluster, runs workloads/nemesis, then stops.
func runManaged(tikvBin, minioBin, mcBin, pdBinpath, tidbBinpath string,
	tikvCount int, workloadFlag, nemesisFlag, killTargetFlag string,
	concurrency int, timeLimit time.Duration, output string) {

	// Validate binary paths.
	for _, entry := range []struct{ name, path string }{
		{"tikv-bin", tikvBin},
		{"minio-bin", minioBin},
		{"mc-bin", mcBin},
	} {
		if entry.path == "" {
			fmt.Fprintf(os.Stderr, "Error: --%s is required in managed mode\n", entry.name)
			os.Exit(2)
		}
		if _, err := os.Stat(entry.path); err != nil {
			fmt.Fprintf(os.Stderr, "Error: --%s path %q: %v\n", entry.name, entry.path, err)
			os.Exit(2)
		}
	}

	// Start managed cluster.
	mc := NewManagedCluster(tikvBin, minioBin, mcBin, pdBinpath, tidbBinpath, tikvCount)
	if err := mc.Start(); err != nil {
		fmt.Fprintf(os.Stderr, "Failed to start cluster: %v\n", err)
		os.Exit(2)
	}
	defer mc.Stop()

	// Preserve data dir on env var or failure.
	if os.Getenv("CHAOS_KEEP_LOGS") != "" {
		mc.KeepLogs()
	}

	exitCode := runWorkloads(mc.Cluster, workloadFlag, nemesisFlag, killTargetFlag,
		concurrency, timeLimit, output)
	if exitCode != 0 {
		mc.KeepLogs()
		mc.Stop()
		os.Exit(exitCode)
	}
}

// runWorkloads executes workloads and nemesis against an existing cluster.
// Returns 0 on success, 1 if any check failed.
func runWorkloads(cluster *Cluster, workloadFlag, nemesisFlag, killTargetFlag string,
	concurrency int, timeLimit time.Duration, output string) int {

	// Create checker reporter.
	reporter := NewCheckReporter()

	// Parse workloads.
	var workloads []Workload
	for _, w := range strings.Split(workloadFlag, ",") {
		w = strings.TrimSpace(w)
		switch w {
		case "counter":
			workloads = append(workloads, NewCounterWorkload(cluster, cluster.PDAddr))
		case "bank":
			workloads = append(workloads, NewBankWorkload(cluster, cluster.PDAddr))
		case "set":
			workloads = append(workloads, &SetWorkload{pdAddr: cluster.PDAddr})
		case "none":
			// No workload.
		default:
			fmt.Fprintf(os.Stderr, "Unknown workload: %s\n", w)
			os.Exit(2)
		}
	}

	// Parse nemesis.
	var nemeses []Nemesis
	for _, n := range strings.Split(nemesisFlag, ",") {
		n = strings.TrimSpace(n)
		switch n {
		case "kill":
			var target KillTarget
			switch killTargetFlag {
			case "random":
				target = KillTargetRandom
			case "leader":
				target = KillTargetLeader
			default:
				target = KillTargetFollower
			}
			nemeses = append(nemeses, &KillNemesis{Target: target})
		case "pause":
			var target KillTarget
			switch killTargetFlag {
			case "random":
				target = KillTargetRandom
			case "leader":
				target = KillTargetLeader
			default:
				target = KillTargetFollower
			}
			nemeses = append(nemeses, &PauseNemesis{Target: target})
		case "partition":
			var target KillTarget
			switch killTargetFlag {
			case "random":
				target = KillTargetRandom
			case "leader":
				target = KillTargetLeader
			default:
				target = KillTargetFollower
			}
			nemeses = append(nemeses, &PartitionNemesis{Target: target})
		case "cascade":
			nemeses = append(nemeses, &CascadeNemesis{Order: 1})
		case "cascade-2":
			nemeses = append(nemeses, &CascadeNemesis{Order: 2})
		case "none":
			// No nemesis.
		default:
			fmt.Fprintf(os.Stderr, "Unknown nemesis: %s\n", n)
			os.Exit(2)
		}
	}

	// Create context with timeout.
	ctx, cancel := context.WithTimeout(context.Background(), timeLimit)
	defer cancel()

	// Handle OS signals (SIGINT/SIGTERM).
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt)
	go func() {
		<-sigCh
		fmt.Println("\nReceived interrupt, shutting down ...")
		cancel()
	}()

	// Start nemesis loop with random 30-60s interval between injections.
	// The randomization prevents alignment with periodic cluster behavior
	// and ensures the cluster has enough time to fully recover between
	// injections (store restart takes ~10-30s + raft catch-up time).
	nemCtx, nemCancel := context.WithCancel(ctx)
	cluster.Ctx = nemCtx // propagate cancellation to cluster operations
	var nemWg sync.WaitGroup
	if len(nemeses) > 0 {
		nemWg.Add(1)
		go func() {
			defer nemWg.Done()
			for {
				interval := time.Duration(30+rand.Intn(31)) * time.Second
				select {
				case <-nemCtx.Done():
					return
				case <-time.After(interval):
					for _, nem := range nemeses {
						fmt.Printf("[nemesis] Injecting %s (interval=%ds) ...\n", nem.Name(), int(interval.Seconds()))
						if err := nem.Inject(cluster, reporter); err != nil {
							reporter.RecordCheck("nemesis_"+nem.Name(), false,
								"Injection failed: "+err.Error())
						} else {
							reporter.RecordCheck("nemesis_"+nem.Name(), true,
								"Injection succeeded")
						}
					}
				}
			}
		}()
	}

	// Run all workloads concurrently.
	var wg sync.WaitGroup
	for _, wl := range workloads {
		wg.Add(1)
		go func(w Workload) {
			defer wg.Done()
			fmt.Printf("[workload] Starting %s (concurrency=%d)\n", w.Name(), concurrency)
			if err := w.Run(ctx, cluster, concurrency, reporter); err != nil {
				reporter.RecordCheck("workload_"+w.Name(), false,
					"Failed: "+err.Error())
			} else {
				reporter.RecordCheck("workload_"+w.Name(), true,
					"Completed successfully")
			}
		}(wl)
	}

	// Wait for workloads or context expiry, whichever comes first.
	if len(workloads) > 0 {
		waitDone := make(chan struct{})
		go func() {
			wg.Wait()
			close(waitDone)
		}()
		select {
		case <-waitDone:
			// Workloads finished naturally.
		case <-ctx.Done():
			fmt.Println("\n[timeout] Time limit reached — waiting for in-flight ops to drain ...")
		}
	} else {
		// No workloads — nemesis-only mode, wait for timeout.
		// Useful when running external workloads (e.g. sysbench) alongside
		// this tool's fault injection.
		fmt.Println("[nemesis-only] No internal workloads — waiting for time limit ...")
		<-ctx.Done()
		fmt.Println("\n[timeout] Time limit reached.")
	}
	cancel() // cancel again to be safe (ctx from WithTimeout may already be done)

	// Stop nemesis.
	nemCancel()
	// Give nemesis a grace period to finish its current Inject, then force-return.
	nemDone := make(chan struct{})
	go func() {
		nemWg.Wait()
		close(nemDone)
	}()
	select {
	case <-nemDone:
	case <-time.After(10 * time.Second):
		fmt.Println("\n[timeout] Nemesis cleanup taking too long — forcing exit")
	}

	// Final cluster health check.
	fmt.Println("\n[final] Running final cluster health check ...")
	if err := cluster.WaitForAllStoresUp(15 * time.Second); err != nil {
		reporter.RecordCheck("final_health", false, "Stores not all Up: "+err.Error())
	} else if err := cluster.WaitForRegionConsistency(15 * time.Second); err != nil {
		reporter.RecordCheck("final_health", false, "Regions inconsistent: "+err.Error())
	} else {
		noSplit, _ := cluster.CheckNoSplitBrain()
		if noSplit {
			reporter.RecordCheck("final_health", true, "Cluster healthy (all stores Up, all regions have leader, no split-brain)")
		} else {
			reporter.RecordCheck("final_health", false, "Split-brain detected!")
		}
	}

	// Print report.
	summary := reporter.Summary()
	fmt.Println("\n" + summary.String())

	// Save report to file.
	if output != "" {
		data, err := json.MarshalIndent(summary, "", "  ")
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error marshaling report: %v\n", err)
		} else if err := os.WriteFile(output, data, 0644); err != nil {
			fmt.Fprintf(os.Stderr, "Error writing report to %s: %v\n", output, err)
		} else {
			fmt.Printf("Report saved to %s\n", output)
		}
	}

	// Exit with failure if any checks failed.
	if summary.Failed > 0 {
		return 1
	}
	return 0
}
