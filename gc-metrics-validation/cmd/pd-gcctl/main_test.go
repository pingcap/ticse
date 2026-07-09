package main

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

func TestStatesOutputWrapsSortedStates(t *testing.T) {
	states := []stateOutput{
		{KeyspaceID: 2, TxnSafePoint: 20, GCSafePoint: 10},
		{KeyspaceID: 1, TxnSafePoint: 15, GCSafePoint: 5},
	}

	var stdout bytes.Buffer
	if err := writeStatesJSON(&stdout, states); err != nil {
		t.Fatalf("write states JSON: %v", err)
	}

	var payload struct {
		States []stateOutput `json:"states"`
	}
	if err := json.Unmarshal(stdout.Bytes(), &payload); err != nil {
		t.Fatalf("unmarshal states JSON: %v", err)
	}
	if len(payload.States) != 2 {
		t.Fatalf("expected 2 states, got %d in %s", len(payload.States), stdout.String())
	}
	if payload.States[0].KeyspaceID != 1 || payload.States[1].KeyspaceID != 2 {
		t.Fatalf("states are not sorted by keyspace_id: %s", stdout.String())
	}
	if strings.HasPrefix(strings.TrimSpace(stdout.String()), "[") {
		t.Fatalf("states JSON must be an object, got top-level array: %s", stdout.String())
	}
}

func TestParseGlobalPDFlagBeforeSubcommand(t *testing.T) {
	cfg, rest, err := parseGlobalFlags([]string{"--pd", "127.0.0.1:2380", "states"})
	if err != nil {
		t.Fatalf("parse global flags: %v", err)
	}
	if cfg.pdAddr != "127.0.0.1:2380" {
		t.Fatalf("expected global PD address, got %q", cfg.pdAddr)
	}
	if len(rest) != 1 || rest[0] != "states" {
		t.Fatalf("expected states subcommand, got %#v", rest)
	}
}

func TestValidateAdvanceOptionsRequiresExplicitKeyspaceID(t *testing.T) {
	err := validateAdvanceOptions(advanceOptions{
		keyspaceID: 0,
		safePoint:  "1",
	})
	if err == nil {
		t.Fatal("expected missing --keyspace-id error")
	}
	if !strings.Contains(err.Error(), "--keyspace-id is required") {
		t.Fatalf("expected clear keyspace-id error, got %v", err)
	}
}
