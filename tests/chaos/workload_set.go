package main

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"sync/atomic"

	_ "github.com/go-sql-driver/mysql"
)

// SetWorkload performs unique key insertions and verifies all confirmed writes
// are readable at the end.
type SetWorkload struct {
	pdAddr  string
	written sync.Map // confirmed written key → value (both int64)
}

// Name returns "set".
func (w *SetWorkload) Name() string { return "set" }

// dsn returns the TiDB connection string.
func (w *SetWorkload) dsn() string {
	return "root@tcp(127.0.0.1:4000)/test"
}

// Run starts the set workload. Each worker inserts rows with a unique key,
// records successful writes, and at the end verifies all recorded keys exist
// in the database.
func (w *SetWorkload) Run(ctx context.Context, _ *Cluster, concurrency int, reporter CheckReporter) error {
	db, err := sql.Open("mysql", w.dsn())
	if err != nil {
		return fmt.Errorf("open db: %w", err)
	}
	defer db.Close()

	db.SetMaxOpenConns(concurrency + 2)
	db.SetMaxIdleConns(concurrency)

	// Create the table if it doesn't exist.
	if _, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS chaos_set (k INT PRIMARY KEY, v INT)`); err != nil {
		return fmt.Errorf("create table: %w", err)
	}

	var (
		wg       sync.WaitGroup
		opsCount atomic.Int64
		counter  atomic.Int64
	)

	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for {
				if err := ctx.Err(); err != nil {
					return
				}

				key := counter.Add(1)
				val := key

				_, err := db.ExecContext(ctx, "INSERT INTO chaos_set (k, v) VALUES (?, ?)", key, val)
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					reporter.RecordCheck("set_write", false,
						fmt.Sprintf("worker %d: insert key %d: %v", workerID, key, err))
					continue
				}

				w.written.Store(key, key)
				opsCount.Add(1)

				if opsCount.Load()%100 == 0 {
					reporter.RecordCheck("set_progress", true,
						fmt.Sprintf("ops=%d, last_key=%d", opsCount.Load(), key))
				}
			}
		}(i)
	}

	wg.Wait()

	// Verify: read all keys from DB and check against written set.
	rows, err := db.QueryContext(ctx, "SELECT k FROM chaos_set")
	if err != nil {
		return fmt.Errorf("select all: %w", err)
	}
	defer rows.Close()

	dbKeys := make(map[int64]struct{})
	for rows.Next() {
		var k int64
		if err := rows.Scan(&k); err != nil {
			return fmt.Errorf("scan: %w", err)
		}
		dbKeys[k] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("rows iteration: %w", err)
	}

	var missingCount int
	w.written.Range(func(key, _ interface{}) bool {
		k := key.(int64)
		if _, ok := dbKeys[k]; !ok {
			missingCount++
		}
		return true
	})

	reporter.RecordCheck("set_final", missingCount == 0,
		fmt.Sprintf("total_ops=%d, db_rows=%d, missing_keys=%d", opsCount.Load(), len(dbKeys), missingCount))
	return nil
}
