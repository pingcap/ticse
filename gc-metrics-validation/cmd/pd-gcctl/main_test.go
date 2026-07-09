package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	pingcaplog "github.com/pingcap/log"
	clientgc "github.com/tikv/pd/client/clients/gc"
	"go.uber.org/zap/zapcore"
)

var (
	_ gcController = (*fakeGCController)(nil)
	_ pdGCClient   = (*fakePDGCClient)(nil)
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

func TestConfigureLibraryLoggingSuppressesPDClientInfoLogs(t *testing.T) {
	previousLevel := pingcaplog.GetLevel()
	t.Cleanup(func() {
		pingcaplog.SetLevel(previousLevel)
	})

	pingcaplog.SetLevel(zapcore.InfoLevel)
	configureLibraryLogging()

	if got := pingcaplog.GetLevel(); got != zapcore.FatalLevel {
		t.Fatalf("expected library log level %s, got %s", zapcore.FatalLevel, got)
	}
}

func TestAdvanceAutoSafePointUsesTSOAndAdvancesGCToNewTxnSafePoint(t *testing.T) {
	controller := &fakeGCController{
		txnResult: clientgc.AdvanceTxnSafePointResult{
			OldTxnSafePoint:    10,
			NewTxnSafePoint:    12345,
			BlockerDescription: "blocked by test barrier",
		},
		gcResult: clientgc.AdvanceGCSafePointResult{
			OldGCSafePoint: 7,
			NewGCSafePoint: 12345,
		},
	}
	client := &fakePDGCClient{
		physical:   100,
		logical:    3,
		controller: controller,
	}

	var stdout bytes.Buffer
	err := advanceWithClient(context.Background(), client, advanceOptions{
		keyspaceID:        9,
		keyspaceIDPresent: true,
		safePoint:         "auto",
	}, &stdout)
	if err != nil {
		t.Fatalf("advance with fake client: %v", err)
	}

	expectedTarget := uint64(100)<<18 | uint64(3)
	if client.getTSCalls != 1 {
		t.Fatalf("expected GetTS to be called once, got %d", client.getTSCalls)
	}
	if client.controllerKeyspaceID != 9 {
		t.Fatalf("expected controller keyspace 9, got %d", client.controllerKeyspaceID)
	}
	if controller.txnTarget != expectedTarget {
		t.Fatalf("expected txn target %d, got %d", expectedTarget, controller.txnTarget)
	}
	if controller.gcTarget != controller.txnResult.NewTxnSafePoint {
		t.Fatalf("expected GC target %d, got %d", controller.txnResult.NewTxnSafePoint, controller.gcTarget)
	}

	var output map[string]any
	if err := json.Unmarshal(stdout.Bytes(), &output); err != nil {
		t.Fatalf("unmarshal advance output: %v", err)
	}
	assertJSONNumber(t, output, "keyspace_id", 9)
	assertJSONNumber(t, output, "target", expectedTarget)
	assertJSONNumber(t, output, "old_txn_safe_point", controller.txnResult.OldTxnSafePoint)
	assertJSONNumber(t, output, "new_txn_safe_point", controller.txnResult.NewTxnSafePoint)
	assertJSONNumber(t, output, "old_gc_safe_point", controller.gcResult.OldGCSafePoint)
	assertJSONNumber(t, output, "new_gc_safe_point", controller.gcResult.NewGCSafePoint)
	if _, ok := output["blocker_description"]; !ok {
		t.Fatalf("expected blocker_description field in %s", stdout.String())
	}
}

func TestFetchKeyspaceIDWritesResponseBodyToStderrOnFailure(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
	}{
		{name: "non-2xx", status: http.StatusInternalServerError, body: `{"error":"boom"}`},
		{name: "missing id", status: http.StatusOK, body: `{"keyspace":{"name":"ks1"}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer server.Close()

			var stderr bytes.Buffer
			_, err := fetchKeyspaceID(server.URL, "ks1", &stderr)
			if err == nil {
				t.Fatal("expected fetchKeyspaceID to fail")
			}
			if !strings.Contains(stderr.String(), tc.body) {
				t.Fatalf("expected stderr to contain response body %q, got %q", tc.body, stderr.String())
			}
		})
	}
}

type fakePDGCClient struct {
	physical             int64
	logical              int64
	getTSErr             error
	getTSCalls           int
	controllerKeyspaceID uint32
	controller           *fakeGCController
}

func (c *fakePDGCClient) GetTS(ctx context.Context) (int64, int64, error) {
	c.getTSCalls++
	return c.physical, c.logical, c.getTSErr
}

func (c *fakePDGCClient) GetGCInternalController(keyspaceID uint32) gcController {
	c.controllerKeyspaceID = keyspaceID
	return c.controller
}

type fakeGCController struct {
	txnTarget uint64
	gcTarget  uint64
	txnResult clientgc.AdvanceTxnSafePointResult
	gcResult  clientgc.AdvanceGCSafePointResult
	txnErr    error
	gcErr     error
}

func (c *fakeGCController) AdvanceTxnSafePoint(ctx context.Context, target uint64) (clientgc.AdvanceTxnSafePointResult, error) {
	c.txnTarget = target
	if c.txnErr != nil {
		return clientgc.AdvanceTxnSafePointResult{}, c.txnErr
	}
	return c.txnResult, nil
}

func (c *fakeGCController) AdvanceGCSafePoint(ctx context.Context, target uint64) (clientgc.AdvanceGCSafePointResult, error) {
	c.gcTarget = target
	if c.gcErr != nil {
		return clientgc.AdvanceGCSafePointResult{}, c.gcErr
	}
	return c.gcResult, nil
}

func assertJSONNumber(t *testing.T, output map[string]any, field string, expected uint64) {
	t.Helper()
	value, ok := output[field]
	if !ok {
		t.Fatalf("expected field %q in output %#v", field, output)
	}
	number, ok := value.(float64)
	if !ok {
		t.Fatalf("expected field %q to be numeric, got %T", field, value)
	}
	if uint64(number) != expected {
		t.Fatalf("expected field %q to be %d, got %v", field, expected, value)
	}
}
