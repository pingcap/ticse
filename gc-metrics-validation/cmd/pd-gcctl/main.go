package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/pkg/caller"
)

const defaultPDAddr = "127.0.0.1:2379"

type keyspaceIDOutput struct {
	Name string `json:"name"`
	ID   uint32 `json:"id"`
}

type advanceOutput struct {
	KeyspaceID         uint32 `json:"keyspace_id"`
	Target             uint64 `json:"target"`
	OldTxnSafePoint    uint64 `json:"old_txn_safe_point"`
	NewTxnSafePoint    uint64 `json:"new_txn_safe_point"`
	BlockerDescription string `json:"blocker_description,omitempty"`
	OldGCSafePoint     uint64 `json:"old_gc_safe_point"`
	NewGCSafePoint     uint64 `json:"new_gc_safe_point"`
}

type stateOutput struct {
	KeyspaceID   uint32 `json:"keyspace_id"`
	TxnSafePoint uint64 `json:"txn_safe_point"`
	GCSafePoint  uint64 `json:"gc_safe_point"`
}

func main() {
	if err := run(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string, stdout io.Writer, stderr io.Writer) error {
	if len(args) == 0 {
		printUsage(stderr)
		return errors.New("missing command")
	}

	switch args[0] {
	case "keyspace-id":
		return runKeyspaceID(args[1:], stdout, stderr)
	case "advance":
		return runAdvance(args[1:], stdout)
	case "states":
		return runStates(args[1:], stdout)
	case "-h", "--help", "help":
		printUsage(stdout)
		return nil
	default:
		printUsage(stderr)
		return fmt.Errorf("unknown command %q", args[0])
	}
}

func printUsage(w io.Writer) {
	fmt.Fprintln(w, "usage: pd-gcctl <keyspace-id|advance|states> [flags]")
}

func runKeyspaceID(args []string, stdout io.Writer, stderr io.Writer) error {
	fs := flag.NewFlagSet("keyspace-id", flag.ContinueOnError)
	fs.SetOutput(stderr)
	pdAddr := fs.String("pd", defaultPDAddr, "PD address")
	name := fs.String("name", "", "keyspace name")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *name == "" {
		return errors.New("--name is required")
	}

	id, err := fetchKeyspaceID(*pdAddr, *name, stderr)
	if err != nil {
		return err
	}
	return writeJSON(stdout, keyspaceIDOutput{Name: *name, ID: id})
}

func runAdvance(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("advance", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	pdAddr := fs.String("pd", defaultPDAddr, "PD address")
	keyspaceID := fs.Uint64("keyspace-id", 0, "keyspace ID")
	safePoint := fs.String("safe-point", "", "safe point target or auto")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *safePoint == "" {
		return errors.New("--safe-point is required")
	}
	if *keyspaceID > uint64(^uint32(0)) {
		return fmt.Errorf("--keyspace-id %d exceeds uint32", *keyspaceID)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cli, err := pd.NewClientWithContext(ctx, caller.TestComponent, []string{*pdAddr}, pd.SecurityOption{})
	if err != nil {
		return fmt.Errorf("create PD client: %w", err)
	}
	defer cli.Close()

	target, err := resolveSafePoint(ctx, cli, *safePoint)
	if err != nil {
		return err
	}

	controller := cli.GetGCInternalController(uint32(*keyspaceID))
	txnResult, err := controller.AdvanceTxnSafePoint(ctx, target)
	if err != nil {
		return fmt.Errorf("advance txn safe point for keyspace %d to %d: %w", *keyspaceID, target, err)
	}
	gcResult, err := controller.AdvanceGCSafePoint(ctx, txnResult.NewTxnSafePoint)
	if err != nil {
		return fmt.Errorf("advance GC safe point for keyspace %d to %d: %w", *keyspaceID, txnResult.NewTxnSafePoint, err)
	}

	return writeJSON(stdout, advanceOutput{
		KeyspaceID:         uint32(*keyspaceID),
		Target:             target,
		OldTxnSafePoint:    txnResult.OldTxnSafePoint,
		NewTxnSafePoint:    txnResult.NewTxnSafePoint,
		BlockerDescription: txnResult.BlockerDescription,
		OldGCSafePoint:     gcResult.OldGCSafePoint,
		NewGCSafePoint:     gcResult.NewGCSafePoint,
	})
}

func runStates(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("states", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	pdAddr := fs.String("pd", defaultPDAddr, "PD address")
	if err := fs.Parse(args); err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cli, err := pd.NewClientWithContext(ctx, caller.TestComponent, []string{*pdAddr}, pd.SecurityOption{})
	if err != nil {
		return fmt.Errorf("create PD client: %w", err)
	}
	defer cli.Close()

	states, err := cli.GetGCStatesClient(0).GetAllKeyspacesGCStates(ctx)
	if err != nil {
		return fmt.Errorf("get all keyspaces GC states: %w", err)
	}

	output := make([]stateOutput, 0, len(states.GCStates))
	for keyspaceID, state := range states.GCStates {
		output = append(output, stateOutput{
			KeyspaceID:   keyspaceID,
			TxnSafePoint: state.TxnSafePoint,
			GCSafePoint:  state.GCSafePoint,
		})
	}
	sort.Slice(output, func(i, j int) bool {
		return output[i].KeyspaceID < output[j].KeyspaceID
	})
	return writeJSON(stdout, output)
}

func resolveSafePoint(ctx context.Context, cli pd.Client, safePoint string) (uint64, error) {
	if safePoint != "auto" {
		target, err := strconv.ParseUint(safePoint, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("parse --safe-point %q: %w", safePoint, err)
		}
		return target, nil
	}

	physical, logical, err := cli.GetTS(ctx)
	if err != nil {
		return 0, fmt.Errorf("get TSO for auto safe point: %w", err)
	}
	return uint64(physical)<<18 | uint64(logical), nil
}

func fetchKeyspaceID(pdAddr string, name string, stderr io.Writer) (uint32, error) {
	endpoint, err := keyspaceURL(pdAddr, name)
	if err != nil {
		return 0, err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return 0, fmt.Errorf("build keyspace request: %w", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, fmt.Errorf("query keyspace %q from %s: %w", name, endpoint, err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, fmt.Errorf("read keyspace response body: %w", err)
	}
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		fmt.Fprintln(stderr, string(body))
		return 0, fmt.Errorf("keyspace API returned %s", resp.Status)
	}

	id, ok := parseKeyspaceID(body)
	if !ok {
		fmt.Fprintln(stderr, string(body))
		return 0, errors.New("keyspace API response does not contain id")
	}
	return id, nil
}

func keyspaceURL(pdAddr string, name string) (string, error) {
	base := pdAddr
	if !strings.HasPrefix(base, "http://") && !strings.HasPrefix(base, "https://") {
		base = "http://" + base
	}
	u, err := url.Parse(base)
	if err != nil {
		return "", fmt.Errorf("parse --pd %q: %w", pdAddr, err)
	}
	u.Path = strings.TrimRight(u.Path, "/") + "/pd/api/v2/keyspaces/" + url.PathEscape(name)
	u.RawQuery = ""
	u.Fragment = ""
	return u.String(), nil
}

func parseKeyspaceID(body []byte) (uint32, bool) {
	var payload struct {
		ID       json.Number `json:"id"`
		Keyspace struct {
			ID json.Number `json:"id"`
		} `json:"keyspace"`
	}
	decoder := json.NewDecoder(strings.NewReader(string(body)))
	decoder.UseNumber()
	if err := decoder.Decode(&payload); err != nil {
		return 0, false
	}
	fallback, fallbackOK := numberToUint32Fallback(payload.Keyspace.ID)
	return numberToUint32(payload.ID, fallback, fallbackOK)
}

func numberToUint32Fallback(number json.Number) (uint32, bool) {
	if number == "" {
		return 0, false
	}
	value, err := strconv.ParseUint(number.String(), 10, 32)
	if err != nil {
		return 0, false
	}
	return uint32(value), true
}

func numberToUint32(number json.Number, fallback uint32, fallbackOK bool) (uint32, bool) {
	if number == "" {
		return fallback, fallbackOK
	}
	value, err := strconv.ParseUint(number.String(), 10, 32)
	if err != nil {
		return 0, false
	}
	return uint32(value), true
}

func writeJSON(w io.Writer, value any) error {
	encoder := json.NewEncoder(w)
	encoder.SetEscapeHTML(false)
	return encoder.Encode(value)
}
