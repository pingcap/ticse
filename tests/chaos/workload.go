package main

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"sync/atomic"

	_ "github.com/go-sql-driver/mysql"
)

// Workload defines a test workload that runs on the cluster.
type Workload interface {
	// Name returns the workload name for reporting.
	Name() string
	// Run executes the workload. It should respect context cancellation.
	Run(ctx context.Context, cluster *Cluster, concurrency int, reporter CheckReporter) error
}

// CounterWorkload maintains a single integer row in TiDB.
// It atomically increments on each write and verifies monotonicity.
type CounterWorkload struct {
	pdAddr string
}

// NewCounterWorkload creates a new CounterWorkload.
func NewCounterWorkload(cluster *Cluster, pdAddr string) *CounterWorkload {
	return &CounterWorkload{pdAddr: pdAddr}
}

// Name returns "counter".
func (w *CounterWorkload) Name() string { return "counter" }

// Run starts the counter workload. It uses a single SQL row shared by all
// workers. Each worker acquires a transaction lock, reads the value, checks
// monotonicity, increments it, and writes it back.
func (w *CounterWorkload) Run(ctx context.Context, cluster *Cluster, concurrency int, reporter CheckReporter) error {
	db, err := sql.Open("mysql", cluster.DSN())
	if err != nil {
		return fmt.Errorf("open db: %w", err)
	}
	defer db.Close()

	db.SetMaxOpenConns(concurrency + 2)
	db.SetMaxIdleConns(concurrency)

	// Create the table and initial counter row.
	if _, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS chaos_counter (id INT PRIMARY KEY, val BIGINT)`); err != nil {
		return fmt.Errorf("create table: %w", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT IGNORE INTO chaos_counter (id, val) VALUES (1, 0)`); err != nil {
		return fmt.Errorf("insert initial: %w", err)
	}

	var (
		wg       sync.WaitGroup
		opsCount atomic.Int64
		finalVal atomic.Int64
		canceled atomic.Bool
	)

	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			lastRead := int64(-1)

			for {
				// Check if context is canceled before starting a new operation.
				if err := ctx.Err(); err != nil {
					return
				}

				if canceled.Load() {
					return
				}

				// Use a transaction with SELECT ... FOR UPDATE for atomic increment.
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					// If context is done, just exit silently.
					if ctx.Err() != nil {
						return
					}
					// Transient errors are retried by the outer loop.
					if isTransientError(err) {
						continue
					}
					reporter.RecordCheck("counter_tx", false,
						fmt.Sprintf("worker %d: begin tx: %v", workerID, err))
					canceled.Store(true)
					return
				}

				var cur int64
				err = tx.QueryRowContext(ctx, "SELECT val FROM chaos_counter WHERE id = 1 FOR UPDATE").Scan(&cur)
				if err != nil {
					tx.Rollback()
					// Context cancellation is expected at time limit — exit silently.
					if ctx.Err() != nil {
						return
					}
					if isTransientError(err) {
						continue
					}
					reporter.RecordCheck("counter_read", false,
						fmt.Sprintf("worker %d: select error: %v", workerID, err))
					canceled.Store(true)
					return
				}

				// Verify monotonicity: current value must be >= last read value.
				if cur < lastRead {
					tx.Rollback()
					reporter.RecordCheck("counter_monotonic", false,
						fmt.Sprintf("worker %d: monotonicity violated: last_read=%d, cur=%d", workerID, lastRead, cur))
					canceled.Store(true)
					return
				}
				lastRead = cur

				newVal := cur + 1
				_, err = tx.ExecContext(ctx, "UPDATE chaos_counter SET val = ? WHERE id = 1", newVal)
				if err != nil {
					tx.Rollback()
					if ctx.Err() != nil {
						return
					}
					if isTransientError(err) {
						continue
					}
					reporter.RecordCheck("counter_write", false,
						fmt.Sprintf("worker %d: update error: %v", workerID, err))
					canceled.Store(true)
					return
				}

				if err := tx.Commit(); err != nil {
					if ctx.Err() != nil {
						return
					}
					if isTransientError(err) {
						continue
					}
					reporter.RecordCheck("counter_commit", false,
						fmt.Sprintf("worker %d: commit error: %v", workerID, err))
					canceled.Store(true)
					return
				}

				opsCount.Add(1)
				finalVal.Store(newVal)

				if workerID == 0 && opsCount.Load()%100 == 0 {
					reporter.RecordCheck("counter_progress", true,
						fmt.Sprintf("ops=%d, value=%d", opsCount.Load(), newVal))
				}
			}
		}(i)
	}

	wg.Wait()

	final := finalVal.Load()
	reporter.RecordCheck("counter_final", true,
		fmt.Sprintf("total_ops=%d, final_value=%d", opsCount.Load(), final))
	return nil
}
