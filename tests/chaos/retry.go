package main

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
)

// transientErrorPatterns are error substrings that indicate a transient
// failure likely caused by network partition, leader election, or temporary
// unavailability. These should be retried rather than treated as test failures.
var transientErrorPatterns = []string{
	"invalid connection",
	"connection refused",
	"connection reset",
	"broken pipe",
	"EOF",
	"bad connection",
	"Region is unavailable",             // TiDB error 9005
	"Information schema is out of date", // TiDB error 8027
	"Retryable error",
	"requested lease not found",
	"write conflict",
	"deadlock",
}

// isTransientError returns true if the error is likely caused by a transient
// cluster condition that will resolve on retry.
func isTransientError(err error) bool {
	if err == nil {
		return false
	}
	if err == sql.ErrConnDone {
		return true
	}
	s := err.Error()
	for _, pattern := range transientErrorPatterns {
		if strings.Contains(s, pattern) {
			return true
		}
	}
	return false
}

// withRetry executes fn up to maxAttempts times, retrying on transient errors
// with exponential backoff. Non-transient errors and context cancellation
// stop retries immediately.
func withRetry(ctx context.Context, maxAttempts int, fn func() error) error {
	var lastErr error
	backoff := 100 * time.Millisecond
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		err := fn()
		if err == nil {
			return nil
		}
		lastErr = err
		if !isTransientError(err) {
			return err
		}
		if attempt < maxAttempts-1 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(backoff):
			}
			backoff *= 2
			if backoff > 2*time.Second {
				backoff = 2 * time.Second
			}
		}
	}
	return fmt.Errorf("failed after %d attempts: %w", maxAttempts, lastErr)
}
