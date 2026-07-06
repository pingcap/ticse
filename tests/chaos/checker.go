package main

import (
	"fmt"
	"strings"
	"sync"
)

// CheckDetail records a single check result.
type CheckDetail struct {
	Name   string `json:"name"`
	Pass   bool   `json:"pass"`
	Detail string `json:"detail,omitempty"`
}

// CheckSummary holds the aggregated check results.
type CheckSummary struct {
	Total   int           `json:"total"`
	Passed  int           `json:"passed"`
	Failed  int           `json:"failed"`
	Details []CheckDetail `json:"details"`
}

// String returns a human-readable summary.
func (s *CheckSummary) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "Checks: %d total, %d passed, %d failed\n", s.Total, s.Passed, s.Failed)
	for _, d := range s.Details {
		status := "PASS"
		if !d.Pass {
			status = "FAIL"
		}
		fmt.Fprintf(&b, "  %s  %s", status, d.Name)
		if d.Detail != "" {
			fmt.Fprintf(&b, " (%s)", d.Detail)
		}
		fmt.Fprintln(&b)
	}
	return b.String()
}

// CheckReporter records check results and produces a summary.
type CheckReporter interface {
	RecordCheck(name string, pass bool, detail string)
	Summary() CheckSummary
}

type checkReporter struct {
	mu      sync.Mutex
	details []CheckDetail
}

// NewCheckReporter creates a new CheckReporter.
func NewCheckReporter() CheckReporter {
	return &checkReporter{}
}

func (r *checkReporter) RecordCheck(name string, pass bool, detail string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.details = append(r.details, CheckDetail{Name: name, Pass: pass, Detail: detail})
}

func (r *checkReporter) Summary() CheckSummary {
	r.mu.Lock()
	defer r.mu.Unlock()
	total := len(r.details)
	passed := 0
	for _, d := range r.details {
		if d.Pass {
			passed++
		}
	}
	return CheckSummary{
		Total:   total,
		Passed:  passed,
		Failed:  total - passed,
		Details: append([]CheckDetail{}, r.details...),
	}
}
