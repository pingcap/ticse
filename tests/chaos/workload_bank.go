package main

import (
	"context"
	"database/sql"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	_ "github.com/go-sql-driver/mysql"
)

// BankWorkload simulates money transfers between K accounts.
// It verifies that the total sum of all account balances remains invariant.
type BankWorkload struct {
	AccountCount   int
	InitialBalance int64
	pdAddr         string
}

// NewBankWorkload creates a new BankWorkload with default values.
func NewBankWorkload(cluster *Cluster, pdAddr string) *BankWorkload {
	return &BankWorkload{
		AccountCount:   10,
		InitialBalance: 100,
		pdAddr:         pdAddr,
	}
}

// Name returns "bank".
func (w *BankWorkload) Name() string { return "bank" }

// Run starts the bank workload.
func (w *BankWorkload) Run(ctx context.Context, cluster *Cluster, concurrency int, reporter CheckReporter) error {
	db, err := sql.Open("mysql", cluster.DSN())
	if err != nil {
		return fmt.Errorf("open db: %w", err)
	}
	defer db.Close()

	db.SetMaxOpenConns(concurrency + 2)
	db.SetMaxIdleConns(concurrency)

	// Create table.
	if _, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS chaos_bank (id INT PRIMARY KEY, balance BIGINT)`); err != nil {
		return fmt.Errorf("create table: %w", err)
	}

	// Insert accounts.
	accountCount := w.AccountCount
	if accountCount <= 0 {
		accountCount = 10
	}
	initialBalance := w.InitialBalance
	if initialBalance <= 0 {
		initialBalance = 100
	}
	totalBalance := int64(accountCount) * initialBalance

	for i := 0; i < accountCount; i++ {
		if _, err := db.ExecContext(ctx, `INSERT IGNORE INTO chaos_bank (id, balance) VALUES (?, ?)`, i, initialBalance); err != nil {
			return fmt.Errorf("insert account %d: %w", i, err)
		}
	}

	var (
		wg          sync.WaitGroup
		opsCount    atomic.Int64
		verifyCount atomic.Int64
		canceled    atomic.Bool
	)

	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(time.Now().UnixNano() + int64(workerID)))

			for {
				if err := ctx.Err(); err != nil {
					return
				}
				if canceled.Load() {
					return
				}

				// Pick random from/to pair.
				from := rng.Intn(accountCount)
				to := rng.Intn(accountCount)
				if from == to {
					continue
				}
				amount := int64(rng.Intn(100) + 1)

				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					reporter.RecordCheck("bank_tx", false,
						fmt.Sprintf("worker %d: begin tx: %v", workerID, err))
					canceled.Store(true)
					return
				}

				// Lock accounts in ID order to avoid deadlocks.
				first, second := from, to
				if first > second {
					first, second = second, first
				}

				var bal1, bal2 int64
				err = tx.QueryRowContext(ctx, "SELECT balance FROM chaos_bank WHERE id = ? FOR UPDATE", first).Scan(&bal1)
				if err != nil {
					tx.Rollback()
					if ctx.Err() != nil {
						return
					}
					// Transient errors are retried by the outer loop; only
					// report non-transient failures.
					if isTransientError(err) {
						continue
					}
					reporter.RecordCheck("bank_read", false,
						fmt.Sprintf("worker %d: read %d: %v", workerID, first, err))
					canceled.Store(true)
					return
				}

				err = tx.QueryRowContext(ctx, "SELECT balance FROM chaos_bank WHERE id = ? FOR UPDATE", second).Scan(&bal2)
				if err != nil {
					tx.Rollback()
					if ctx.Err() != nil {
						return
					}
					if isTransientError(err) {
						continue
					}
					reporter.RecordCheck("bank_read", false,
						fmt.Sprintf("worker %d: read %d: %v", workerID, second, err))
					canceled.Store(true)
					return
				}

				// Determine which balance belongs to the 'from' account.
				fromBal, toBal := bal1, bal2
				if from != first {
					fromBal, toBal = bal2, bal1
				}

				if fromBal < amount {
					tx.Rollback()
					continue
				}

				newFrom := fromBal - amount
				newTo := toBal + amount

				if _, err := tx.ExecContext(ctx, "UPDATE chaos_bank SET balance = ? WHERE id = ?", newFrom, from); err != nil {
					tx.Rollback()
					if ctx.Err() != nil {
						return
					}
					if isTransientError(err) {
						continue
					}
					reporter.RecordCheck("bank_write", false,
						fmt.Sprintf("worker %d: update %d: %v", workerID, from, err))
					canceled.Store(true)
					return
				}

				if _, err := tx.ExecContext(ctx, "UPDATE chaos_bank SET balance = ? WHERE id = ?", newTo, to); err != nil {
					tx.Rollback()
					if ctx.Err() != nil {
						return
					}
					if isTransientError(err) {
						continue
					}
					reporter.RecordCheck("bank_write", false,
						fmt.Sprintf("worker %d: update %d: %v", workerID, to, err))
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
					reporter.RecordCheck("bank_commit", false,
						fmt.Sprintf("worker %d: commit: %v", workerID, err))
					canceled.Store(true)
					return
				}

				opsCount.Add(1)
				ops := opsCount.Load()

				if ops%500 == 0 {
					// Verify invariant: sum of all balances should equal initial total.
					var sum sql.NullInt64
					if err := db.QueryRowContext(ctx, "SELECT SUM(balance) FROM chaos_bank").Scan(&sum); err != nil {
						reporter.RecordCheck("bank_verify", false,
							fmt.Sprintf("sum query: %v", err))
					} else if !sum.Valid || sum.Int64 != totalBalance {
						reporter.RecordCheck("bank_invariant", false,
							fmt.Sprintf("total=%d, expected=%d (ops=%d)", sum.Int64, totalBalance, ops))
						canceled.Store(true)
						return
					} else {
						reporter.RecordCheck("bank_invariant", true,
							fmt.Sprintf("total=%d, expected=%d (ops=%d)", sum.Int64, totalBalance, ops))
					}
					verifyCount.Add(1)
				}
			}
		}(i)
	}

	wg.Wait()

	reporter.RecordCheck("bank_final", true,
		fmt.Sprintf("total_transfers=%d, verifications=%d", opsCount.Load(), verifyCount.Load()))
	return nil
}
