package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	_ "github.com/go-sql-driver/mysql"
)

// ─── storage-load flags ───────────────────────────────────────────────

var (
	storageLoad  = flag.Bool("storage-load", false, "Run storage benchmarking load")
	dataSizeMB   = flag.Int("data-size-mb", 500, "Total data to insert in MB")
	rowSizeBytes = flag.Int("row-size", 200, "Approx bytes per row (payload column)")
	insertConc   = flag.Int("insert-concurrency", 16, "Number of concurrent insert workers")
	batchRows    = flag.Int("batch-rows", 200, "Rows per INSERT statement")
	tidbAddr     = flag.String("tidb-addr", "127.0.0.1:4000", "TiDB address")
	pdAddr       = flag.String("pd-addr", "127.0.0.1:2379", "PD API address")
)

// ─── storage-load entry point ─────────────────────────────────────────

func runStorageLoad() {
	fmt.Println("=== Storage Benchmark ===")
	fmt.Printf("target: %d MB, row-size: %d bytes, concurrency: %d, batch: %d\n",
		*dataSizeMB, *rowSizeBytes, *insertConc, *batchRows)

	totalRows := *dataSizeMB * 1024 * 1024 / *rowSizeBytes
	dbName := "storage_bench"

	dsn := fmt.Sprintf("root@tcp(%s)/", *tidbAddr)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to connect TiDB: %v\n", err)
		os.Exit(1)
	}
	defer db.Close()
	db.SetMaxOpenConns(*insertConc + 4)
	db.SetMaxIdleConns(*insertConc)

	ctx := context.Background()

	// Schema.
	fmt.Println("[schema] creating database and table ...")
	mustExec(db, ctx, fmt.Sprintf("DROP DATABASE IF EXISTS %s", dbName))
	mustExec(db, ctx, fmt.Sprintf("CREATE DATABASE %s", dbName))
	mustExec(db, ctx, `
		CREATE TABLE storage_bench.bench_data (
			id       BIGINT AUTO_INCREMENT PRIMARY KEY,
			k        BIGINT NOT NULL DEFAULT 0,
			c        CHAR(120) NOT NULL DEFAULT '',
			pad      CHAR(60) NOT NULL DEFAULT '',
			payload  TEXT NOT NULL
		)
	`)

	// Generate fixed payload string (~150 bytes compressed into 200 chars base64).
	payload := randString(150)

	// Insert concurrently.
	fmt.Printf("[insert] %d rows with %d workers, batch size %d ...\n", totalRows, *insertConc, *batchRows)
	rowsPerWorker := totalRows / *insertConc
	remainder := totalRows % *insertConc

	var wg sync.WaitGroup
	var done atomic.Int64
	start := time.Now()

	for w := 0; w < *insertConc; w++ {
		wg.Add(1)
		n := rowsPerWorker
		if w == 0 {
			n += remainder
		}
		go func(workerID, numRows int) {
			defer wg.Done()
			insertRows(db, workerID, numRows, payload, &done)
		}(w, n)
	}

	// Progress reporter.
	done2 := make(chan struct{})
	go func() {
		ticker := time.NewTicker(3 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				d := done.Load()
				elapsed := time.Since(start).Seconds()
				mb := float64(d) * float64(*rowSizeBytes) / 1024 / 1024
				speed := mb / (elapsed + 0.001) * 60
				pct := float64(d) / float64(totalRows) * 100
				fmt.Printf("[%v] %.0f/%.0f MB (%.1f%%)  %.0f MB/min  rows=%d/%d\n",
					time.Now().Format("15:04:05"), mb, float64(*dataSizeMB), pct, speed, d, totalRows)
			case <-done2:
				return
			}
		}
	}()

	wg.Wait()
	close(done2)
	elapsed := time.Since(start)
	mb := float64(totalRows) * float64(*rowSizeBytes) / 1024 / 1024
	fmt.Printf("[insert] done: %.0f MB in %v (%.1f MB/min)\n", mb, elapsed, mb/elapsed.Seconds()*60)

	// Verify.
	fmt.Println("[verify] checking row count ...")
	var actualRows int64
	err = db.QueryRowContext(ctx, fmt.Sprintf("SELECT COUNT(*) FROM %s.bench_data", dbName)).Scan(&actualRows)
	if err != nil {
		fmt.Fprintf(os.Stderr, "COUNT failed: %v\n", err)
	}
	okCount := actualRows == int64(totalRows)
	fmt.Printf("[verify] rows: expected=%d actual=%d %s\n", totalRows, actualRows, passFail(okCount))

	// Region stats.
	regionCount := getRegionCount()
	fmt.Printf("[pd] region count: %d\n", regionCount)

	// Store sizes.
	fmt.Println("[pd] store sizes:")
	storeSizes := getStoreSizes()
	for _, s := range storeSizes {
		fmt.Printf("  store_id=%d addr=%-25s state=%-4s used=%-10s\n",
			s.ID, s.Addr, s.State, formatMB(s.UsedMB))
	}

	// Summary.
	totalUsed := 0.0
	for _, s := range storeSizes {
		totalUsed += s.UsedMB
	}
	fmt.Println()
	fmt.Println("=== Summary ===")
	fmt.Printf("  Data:      %d MB (%d rows)\n", *dataSizeMB, totalRows)
	fmt.Printf("  Duration:  %v\n", elapsed.Round(time.Millisecond))
	fmt.Printf("  Row count: %s\n", passFail(okCount))
	fmt.Printf("  Regions:   %d\n", regionCount)
	fmt.Printf("  Total used (all stores): %.0f MB\n", totalUsed)
	fmt.Printf("  3-replica estimate:      %.0f MB\n", totalUsed*3/2)
	fmt.Printf("  Saved vs 3-replica:      ~%.0f MB\n", totalUsed/2)
	fmt.Println()

	// Write JSON report.
	report := map[string]any{
		"data_mb":    *dataSizeMB,
		"total_rows": totalRows,
		"row_count":  actualRows,
		"regions":    regionCount,
		"stores":     storeSizes,
		"duration_s": elapsed.Seconds(),
		"pass":       okCount,
	}
	b, _ := json.MarshalIndent(report, "", "  ")
	os.WriteFile("storage-bench.json", b, 0o644)
	fmt.Println("Report written to storage-bench.json")
}

// ─── helpers ──────────────────────────────────────────────────────────

func insertRows(db *sql.DB, workerID, numRows int, payload string, done *atomic.Int64) {
	batch := *batchRows
	batches := numRows / batch
	rem := numRows % batch

	pool := db // use same db; connections are pooled

	for i := 0; i < batches; i++ {
		sql := buildInsertSQL(batch, payload)
		if _, err := pool.Exec(sql); err != nil {
			fmt.Fprintf(os.Stderr, "worker %d batch %d: %v\n", workerID, i, err)
		}
		done.Add(int64(batch))
	}
	if rem > 0 {
		sql := buildInsertSQL(rem, payload)
		if _, err := pool.Exec(sql); err != nil {
			fmt.Fprintf(os.Stderr, "worker %d last batch: %v\n", workerID, err)
		}
		done.Add(int64(rem))
	}
}

func buildInsertSQL(n int, payload string) string {
	// INSERT INTO bench_data (k, c, pad, payload) VALUES (...), (...), ...
	b := make([]byte, 0, n*350)
	b = append(b, "INSERT INTO storage_bench.bench_data (k, c, pad, payload) VALUES "...)
	for i := 0; i < n; i++ {
		if i > 0 {
			b = append(b, ',')
		}
		b = append(b, '\n')
		b = append(b, fmt.Sprintf("  (%d, '%s', '%s', '%s')",
			rand.Int63n(1_000_000),
			randString(120),
			randString(60),
			payload,
		)...)
	}
	return string(b)
}

func mustExec(db *sql.DB, ctx context.Context, query string) {
	_, err := db.ExecContext(ctx, query)
	if err != nil {
		fmt.Fprintf(os.Stderr, "SQL error: %v\nquery: %s\n", err, query[:min(200, len(query))])
		os.Exit(1)
	}
}

func passFail(ok bool) string {
	if ok {
		return "PASS"
	}
	return "FAIL"
}

func formatMB(v float64) string {
	return fmt.Sprintf("%.1f MB", v)
}

var letters = []byte("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789")

func randString(n int) string {
	b := make([]byte, n)
	for i := range b {
		b[i] = letters[rand.Intn(len(letters))]
	}
	return string(b)
}

// ─── PD API ───────────────────────────────────────────────────────────

func getRegionCount() int {
	resp, err := httpGet(fmt.Sprintf("http://%s/pd/api/v1/stats/region", *pdAddr))
	if err != nil {
		return 0
	}
	var v struct {
		Count int `json:"count"`
	}
	json.Unmarshal(resp, &v)
	return v.Count
}

type storeSizeInfo struct {
	ID     uint64  `json:"id"`
	Addr   string  `json:"address"`
	State  string  `json:"state"`
	UsedMB float64 `json:"used_mb"`
}

func getStoreSizes() []storeSizeInfo {
	resp, err := httpGet(fmt.Sprintf("http://%s/pd/api/v1/stores", *pdAddr))
	if err != nil {
		return nil
	}
	var wrapper struct {
		Stores []struct {
			Store struct {
				ID      uint64 `json:"id"`
				Address string `json:"address"`
				State   int    `json:"state"`
			} `json:"store"`
			Status struct {
				UsedSize    string `json:"used_size"`
				Available   string `json:"available"`
				Capacity    string `json:"capacity"`
				RegionCount int    `json:"region_count"`
				RegionSize  int64  `json:"region_size"`
			} `json:"status"`
		} `json:"stores"`
	}
	json.Unmarshal(resp, &wrapper)

	stateNames := map[int]string{0: "Up", 1: "Down", 2: "Offline", 3: "Tombstone"}
	out := make([]storeSizeInfo, 0, len(wrapper.Stores))
	for _, s := range wrapper.Stores {
		st := s.Store
		state := stateNames[st.State]
		if state == "" {
			state = fmt.Sprintf("?%d", st.State)
		}
		out = append(out, storeSizeInfo{
			ID:     st.ID,
			Addr:   st.Address,
			State:  state,
			UsedMB: parseHumanSize(s.Status.UsedSize),
		})
	}
	return out
}

// parseHumanSize parses strings like "623MiB", "1.2GiB", "500KiB" to float64 MB.
func parseHumanSize(s string) float64 {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0
	}
	var num float64
	var unit string
	fmt.Sscanf(s, "%f%s", &num, &unit)
	switch strings.ToLower(unit) {
	case "kib", "kb":
		return num / 1024
	case "mib", "mb":
		return num
	case "gib", "gb":
		return num * 1024
	case "tib", "tb":
		return num * 1024 * 1024
	default:
		return num / 1024 / 1024 // assume bytes
	}
}

func httpGet(url string) ([]byte, error) {
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	return io.ReadAll(resp.Body)
}
