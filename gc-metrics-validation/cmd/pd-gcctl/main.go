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

	pingcaplog "github.com/pingcap/log"
	pd "github.com/tikv/pd/client"
	clientgc "github.com/tikv/pd/client/clients/gc"
	"github.com/tikv/pd/client/pkg/caller"
	"go.uber.org/zap/zapcore"
)

const defaultPDAddr = "127.0.0.1:2379"

type globalConfig struct {
	pdAddr string
}

type advanceOptions struct {
	pdAddr            string
	keyspaceID        uint64
	keyspaceIDPresent bool
	safePoint         string
}

type pdGCClient interface {
	GetTS(ctx context.Context) (int64, int64, error)
	GetGCInternalController(keyspaceID uint32) gcController
}

type gcController interface {
	AdvanceTxnSafePoint(ctx context.Context, target uint64) (clientgc.AdvanceTxnSafePointResult, error)
	AdvanceGCSafePoint(ctx context.Context, target uint64) (clientgc.AdvanceGCSafePointResult, error)
}

type pdGCClientAdapter struct {
	cli pd.Client
}

func (c pdGCClientAdapter) GetTS(ctx context.Context) (int64, int64, error) {
	return c.cli.GetTS(ctx)
}

func (c pdGCClientAdapter) GetGCInternalController(keyspaceID uint32) gcController {
	return c.cli.GetGCInternalController(keyspaceID)
}

type keyspaceIDOutput struct {
	Name string `json:"name"`
	ID   uint32 `json:"id"`
}

type advanceOutput struct {
	KeyspaceID         uint32 `json:"keyspace_id"`
	Target             uint64 `json:"target"`
	OldTxnSafePoint    uint64 `json:"old_txn_safe_point"`
	NewTxnSafePoint    uint64 `json:"new_txn_safe_point"`
	BlockerDescription string `json:"blocker_description"`
	OldGCSafePoint     uint64 `json:"old_gc_safe_point"`
	NewGCSafePoint     uint64 `json:"new_gc_safe_point"`
}

type stateOutput struct {
	KeyspaceID   uint32 `json:"keyspace_id"`
	TxnSafePoint uint64 `json:"txn_safe_point"`
	GCSafePoint  uint64 `json:"gc_safe_point"`
}

type statesOutput struct {
	States []stateOutput `json:"states"`
}

func main() {
	if err := run(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string, stdout io.Writer, stderr io.Writer) error {
	configureLibraryLogging()

	cfg, args, err := parseGlobalFlags(args)
	if err != nil {
		printUsage(stderr)
		return err
	}
	if len(args) == 0 {
		printUsage(stderr)
		return errors.New("missing command")
	}

	switch args[0] {
	case "keyspace-id":
		return runKeyspaceID(cfg, args[1:], stdout, stderr)
	case "advance":
		return runAdvance(cfg, args[1:], stdout, stderr)
	case "states":
		return runStates(cfg, args[1:], stdout, stderr)
	case "-h", "--help", "help":
		printUsage(stdout)
		return nil
	default:
		printUsage(stderr)
		return fmt.Errorf("unknown command %q", args[0])
	}
}

func configureLibraryLogging() {
	pingcaplog.SetLevel(zapcore.FatalLevel)
}

func printUsage(w io.Writer) {
	fmt.Fprintln(w, "usage: pd-gcctl [--pd addr] <keyspace-id|advance|states> [flags]")
}

func parseGlobalFlags(args []string) (globalConfig, []string, error) {
	cfg := globalConfig{pdAddr: defaultPDAddr}
	for len(args) > 0 {
		switch args[0] {
		case "--pd":
			if len(args) < 2 {
				return cfg, nil, errors.New("--pd requires a value")
			}
			cfg.pdAddr = args[1]
			args = args[2:]
		case "-pd":
			if len(args) < 2 {
				return cfg, nil, errors.New("-pd requires a value")
			}
			cfg.pdAddr = args[1]
			args = args[2:]
		default:
			if strings.HasPrefix(args[0], "--pd=") {
				cfg.pdAddr = strings.TrimPrefix(args[0], "--pd=")
				args = args[1:]
				continue
			}
			if strings.HasPrefix(args[0], "-pd=") {
				cfg.pdAddr = strings.TrimPrefix(args[0], "-pd=")
				args = args[1:]
				continue
			}
			return cfg, args, nil
		}
	}
	return cfg, args, nil
}

func runKeyspaceID(cfg globalConfig, args []string, stdout io.Writer, stderr io.Writer) error {
	fs := flag.NewFlagSet("keyspace-id", flag.ContinueOnError)
	fs.SetOutput(stderr)
	pdAddr := fs.String("pd", cfg.pdAddr, "PD address")
	name := fs.String("name", "", "keyspace name")
	if err := fs.Parse(args); err != nil {
		return fmt.Errorf("parse keyspace-id flags: %w", err)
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

func runAdvance(cfg globalConfig, args []string, stdout io.Writer, stderr io.Writer) error {
	fs := flag.NewFlagSet("advance", flag.ContinueOnError)
	fs.SetOutput(stderr)
	opts := advanceOptions{pdAddr: cfg.pdAddr}
	fs.StringVar(&opts.pdAddr, "pd", cfg.pdAddr, "PD address")
	fs.Uint64Var(&opts.keyspaceID, "keyspace-id", 0, "keyspace ID")
	fs.StringVar(&opts.safePoint, "safe-point", "", "safe point target or auto")
	if err := fs.Parse(args); err != nil {
		return fmt.Errorf("parse advance flags: %w", err)
	}
	fs.Visit(func(flag *flag.Flag) {
		if flag.Name == "keyspace-id" {
			opts.keyspaceIDPresent = true
		}
	})
	if err := validateAdvanceOptions(opts); err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cli, err := pd.NewClientWithContext(ctx, caller.TestComponent, []string{opts.pdAddr}, pd.SecurityOption{})
	if err != nil {
		return fmt.Errorf("create PD client: %w", err)
	}
	defer cli.Close()

	return advanceWithClient(ctx, pdGCClientAdapter{cli: cli}, opts, stdout)
}

func advanceWithClient(ctx context.Context, cli pdGCClient, opts advanceOptions, stdout io.Writer) error {
	if err := validateAdvanceOptions(opts); err != nil {
		return err
	}

	target, err := resolveSafePoint(ctx, cli, opts.safePoint)
	if err != nil {
		return err
	}

	controller := cli.GetGCInternalController(uint32(opts.keyspaceID))
	txnResult, err := controller.AdvanceTxnSafePoint(ctx, target)
	if err != nil {
		return fmt.Errorf("advance txn safe point for keyspace %d to %d: %w", opts.keyspaceID, target, err)
	}
	gcResult, err := controller.AdvanceGCSafePoint(ctx, txnResult.NewTxnSafePoint)
	if err != nil {
		return fmt.Errorf("advance GC safe point for keyspace %d to %d: %w", opts.keyspaceID, txnResult.NewTxnSafePoint, err)
	}

	return writeJSON(stdout, advanceOutput{
		KeyspaceID:         uint32(opts.keyspaceID),
		Target:             target,
		OldTxnSafePoint:    txnResult.OldTxnSafePoint,
		NewTxnSafePoint:    txnResult.NewTxnSafePoint,
		BlockerDescription: txnResult.BlockerDescription,
		OldGCSafePoint:     gcResult.OldGCSafePoint,
		NewGCSafePoint:     gcResult.NewGCSafePoint,
	})
}

func validateAdvanceOptions(opts advanceOptions) error {
	if !opts.keyspaceIDPresent {
		return errors.New("--keyspace-id is required")
	}
	if opts.safePoint == "" {
		return errors.New("--safe-point is required")
	}
	if opts.keyspaceID > uint64(^uint32(0)) {
		return fmt.Errorf("--keyspace-id %d exceeds uint32", opts.keyspaceID)
	}
	return nil
}

func runStates(cfg globalConfig, args []string, stdout io.Writer, stderr io.Writer) error {
	fs := flag.NewFlagSet("states", flag.ContinueOnError)
	fs.SetOutput(stderr)
	pdAddr := fs.String("pd", cfg.pdAddr, "PD address")
	if err := fs.Parse(args); err != nil {
		return fmt.Errorf("parse states flags: %w", err)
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
	return writeStatesJSON(stdout, output)
}

func writeStatesJSON(stdout io.Writer, states []stateOutput) error {
	sort.Slice(states, func(i, j int) bool {
		return states[i].KeyspaceID < states[j].KeyspaceID
	})
	return writeJSON(stdout, statesOutput{States: states})
}

func resolveSafePoint(ctx context.Context, cli interface {
	GetTS(ctx context.Context) (int64, int64, error)
}, safePoint string) (uint64, error) {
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
