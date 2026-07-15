package main

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"time"

	_ "github.com/go-sql-driver/mysql"
)

// WriteProbe continuously writes to the cluster and tracks availability
// metrics: when writes first failed, when they recovered, max latency, etc.
// It is designed to run concurrently with a nemesis to measure the actual
// unavailability window from the client's perspective.
type WriteProbe struct {
	dsn string
	db  *sql.DB

	mu            sync.Mutex
	totalAttempts int
	totalFailures int
	firstFailAt   time.Time
	firstOkAfter  time.Time // first success after a failure
	maxLatency    time.Duration
	lastError     string
	startedAt     time.Time
}

// NewWriteProbe creates a write probe targeting the given DSN.
func NewWriteProbe(dsn string) *WriteProbe {
	return &WriteProbe{dsn: dsn}
}

// Start begins probing in a background goroutine. Returns when the probe
// table is created, or an error. The probe runs until ctx is cancelled.
func (p *WriteProbe) Start(ctx context.Context) error {
	db, err := sql.Open("mysql", p.dsn)
	if err != nil {
		return fmt.Errorf("open db: %w", err)
	}
	p.db = db
	db.SetMaxOpenConns(1)

	// Create probe table.
	if _, err := db.ExecContext(ctx,
		`CREATE TABLE IF NOT EXISTS chaos_probe (id INT AUTO_INCREMENT PRIMARY KEY, ts DATETIME(3))`); err != nil {
		db.Close()
		return fmt.Errorf("create probe table: %w", err)
	}

	p.startedAt = time.Now()
	go p.run(ctx)
	return nil
}

func (p *WriteProbe) run(ctx context.Context) {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	failStreak := false

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		p.mu.Lock()
		p.totalAttempts++
		p.mu.Unlock()

		start := time.Now()
		_, err := p.db.ExecContext(ctx, "INSERT INTO chaos_probe (ts) VALUES (NOW(3))")
		latency := time.Since(start)

		p.mu.Lock()

		if latency > p.maxLatency {
			p.maxLatency = latency
		}

		if err != nil {
			if ctx.Err() != nil {
				p.mu.Unlock()
				return
			}
			p.totalFailures++
			if !failStreak {
				p.firstFailAt = time.Now()
				failStreak = true
			}
			p.lastError = err.Error()
		} else {
			if failStreak {
				p.firstOkAfter = time.Now()
				failStreak = false
			}
		}
		p.mu.Unlock()
	}
}

// Stop closes the database connection. Should be called after cancelling
// the context passed to Start.
func (p *WriteProbe) Stop() {
	if p.db != nil {
		p.db.Close()
	}
}

// ProbeSummary holds the availability metrics collected by a WriteProbe.
type ProbeSummary struct {
	TotalAttempts int
	TotalFailures int
	UnavailableMs int64 // 0 if no failures occurred
	MaxLatencyMs  int64
	LastError     string
}

// Summary returns the collected metrics.
func (p *WriteProbe) Summary() ProbeSummary {
	p.mu.Lock()
	defer p.mu.Unlock()

	s := ProbeSummary{
		TotalAttempts: p.totalAttempts,
		TotalFailures: p.totalFailures,
		MaxLatencyMs:  p.maxLatency.Milliseconds(),
		LastError:     p.lastError,
	}
	if !p.firstFailAt.IsZero() {
		end := p.firstOkAfter
		if end.IsZero() {
			end = time.Now() // still failing
		}
		s.UnavailableMs = end.Sub(p.firstFailAt).Milliseconds()
	}
	return s
}

func (s ProbeSummary) String() string {
	return fmt.Sprintf("attempts=%d, failures=%d, unavailable_ms=%d, max_latency_ms=%d",
		s.TotalAttempts, s.TotalFailures, s.UnavailableMs, s.MaxLatencyMs)
}
