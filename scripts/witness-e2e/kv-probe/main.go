// Copyright 2026 PingCAP, Inc.

// kv-probe sends bounded, explicitly routed MVCC RPCs without a PD client.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/kvproto/pkg/errorpb"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/tikvpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const maxInputBytes = 16 << 20

var dnsLabel = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]*[a-z0-9])?$`)

type operation struct {
	ID          string `json:"id"`
	Kind        string `json:"kind"`
	Address     string `json:"address"`
	Capability  string `json:"capability"`
	RegionID    uint64 `json:"region_id"`
	ConfVer     uint64 `json:"conf_ver"`
	Version     uint64 `json:"version"`
	PeerID      uint64 `json:"peer_id"`
	StoreID     uint64 `json:"store_id"`
	Key         []byte `json:"key"`
	Value       []byte `json:"value,omitempty"`
	StartTS     uint64 `json:"start_ts,omitempty"`
	CommitTS    uint64 `json:"commit_ts,omitempty"`
	ReadTS      uint64 `json:"read_ts,omitempty"`
	LockTTLMS   uint64 `json:"lock_ttl_ms,omitempty"`
	MinCommitTS uint64 `json:"min_commit_ts,omitempty"`
	TimeoutMS   uint64 `json:"timeout_ms"`
	ReturnValue bool   `json:"return_value,omitempty"`
}

type batch struct {
	Namespace    string      `json:"namespace"`
	ClusterID    uint64      `json:"cluster_id"`
	KeyspaceID   uint32      `json:"keyspace_id"`
	KeyspaceName string      `json:"keyspace_name"`
	Parallelism  int         `json:"parallelism"`
	Requests     []operation `json:"requests"`
}

type result struct {
	ID          string              `json:"id"`
	OK          bool                `json:"ok"`
	Error       string              `json:"error,omitempty"`
	RegionError *errorpb.Error      `json:"region_error,omitempty"`
	KeyErrors   []*kvrpcpb.KeyError `json:"key_errors,omitempty"`
	NotFound    bool                `json:"not_found,omitempty"`
	Value       []byte              `json:"value,omitempty"`
	ValueSHA256 string              `json:"value_sha256,omitempty"`
	ValueBytes  int                 `json:"value_bytes,omitempty"`
	MinCommitTS uint64              `json:"min_commit_ts,omitempty"`
	ElapsedUS   int64               `json:"elapsed_us"`
}

// kvClient deliberately contains no metadata or timestamp lookup methods.
type kvClient interface {
	KvGet(context.Context, *kvrpcpb.GetRequest, ...grpc.CallOption) (*kvrpcpb.GetResponse, error)
	KvPrewrite(context.Context, *kvrpcpb.PrewriteRequest, ...grpc.CallOption) (*kvrpcpb.PrewriteResponse, error)
	KvCommit(context.Context, *kvrpcpb.CommitRequest, ...grpc.CallOption) (*kvrpcpb.CommitResponse, error)
	KvBatchRollback(context.Context, *kvrpcpb.BatchRollbackRequest, ...grpc.CallOption) (*kvrpcpb.BatchRollbackResponse, error)
}

func (b batch) validate() error {
	if len(b.Namespace) > 63 || !dnsLabel.MatchString(b.Namespace) || b.ClusterID == 0 ||
		b.KeyspaceID > 0xffffff || b.KeyspaceName == "" || b.Parallelism < 1 || b.Parallelism > 16 ||
		len(b.Requests) < 1 || len(b.Requests) > 256 {
		return errors.New("invalid namespace, cluster/keyspace identity or batch bound")
	}
	ids := make(map[string]bool)
	for _, request := range b.Requests {
		host, port, err := net.SplitHostPort(request.Address)
		if err != nil || port != "20160" || !strings.HasSuffix(host, "."+b.Namespace+".svc.cluster.local") {
			return fmt.Errorf("request %q is outside the owned namespace", request.ID)
		}
		for _, label := range strings.Split(host, ".") {
			if len(label) > 63 || !dnsLabel.MatchString(label) {
				return fmt.Errorf("request %q has an invalid endpoint", request.ID)
			}
		}
		if request.ID == "" || len(request.ID) > 128 || ids[request.ID] || request.Capability != "full-v1" ||
			request.RegionID == 0 || request.ConfVer == 0 || request.Version == 0 ||
			request.PeerID == 0 || request.StoreID == 0 || request.TimeoutMS < 1 || request.TimeoutMS > 5000 ||
			len(request.Key) < 5 || len(request.Key) > 4096 || len(request.Value) > 65536 {
			return fmt.Errorf("request %q has invalid routing, capability or size limits", request.ID)
		}
		ids[request.ID] = true
		prefix := []byte{'x', byte(b.KeyspaceID >> 16), byte(b.KeyspaceID >> 8), byte(b.KeyspaceID)}
		if !bytes.Equal(request.Key[:4], prefix) {
			return fmt.Errorf("request %q has a foreign API-v2 transaction key", request.ID)
		}
		switch request.Kind {
		case "get":
			if request.ReadTS == 0 {
				return errors.New("get requires a reserved read timestamp")
			}
		case "prewrite":
			if request.StartTS == 0 || request.LockTTLMS < 1000 || request.LockTTLMS > 1800000 {
				return errors.New("prewrite requires a start timestamp and bounded lock TTL")
			}
		case "commit":
			if request.StartTS == 0 || request.CommitTS <= request.StartTS {
				return errors.New("commit timestamp must exceed the prewritten transaction's start timestamp")
			}
		case "rollback":
			if request.StartTS == 0 {
				return errors.New("rollback requires a start timestamp")
			}
		default:
			return fmt.Errorf("unsupported operation %q", request.Kind)
		}
	}
	return nil
}

func (b batch) requestContext(request operation) *kvrpcpb.Context {
	return &kvrpcpb.Context{
		ClusterId: b.ClusterID, RegionId: request.RegionID,
		RegionEpoch:  &metapb.RegionEpoch{ConfVer: request.ConfVer, Version: request.Version},
		Peer:         &metapb.Peer{Id: request.PeerID, StoreId: request.StoreID},
		ApiVersion:   kvrpcpb.APIVersion_V2,
		Keyspace:     &kvrpcpb.Context_KeyspaceId{KeyspaceId: b.KeyspaceID},
		KeyspaceName: b.KeyspaceName, RequestSource: "witness-e2e-cached-kv-probe",
	}
}

func executeOne(parent context.Context, b batch, request operation, client kvClient) (output result) {
	started := time.Now()
	output.ID = request.ID
	defer func() { output.ElapsedUS = time.Since(started).Microseconds() }()
	ctx, cancel := context.WithTimeout(parent, time.Duration(request.TimeoutMS)*time.Millisecond)
	defer cancel()
	routing := b.requestContext(request)
	var err error
	switch request.Kind {
	case "get":
		var response *kvrpcpb.GetResponse
		response, err = client.KvGet(ctx, &kvrpcpb.GetRequest{Context: routing, Key: request.Key, Version: request.ReadTS})
		if err == nil && response == nil {
			err = errors.New("empty Get response")
		}
		if err == nil {
			output.RegionError = response.GetRegionError()
			if response.GetError() != nil {
				output.KeyErrors = []*kvrpcpb.KeyError{response.GetError()}
			}
			output.NotFound = response.GetNotFound()
			if output.RegionError == nil && len(output.KeyErrors) == 0 && !output.NotFound {
				digest := sha256.Sum256(response.GetValue())
				output.ValueSHA256 = hex.EncodeToString(digest[:])
				output.ValueBytes = len(response.GetValue())
				if request.ReturnValue {
					output.Value = response.GetValue()
				}
			}
		}
	case "prewrite":
		var response *kvrpcpb.PrewriteResponse
		response, err = client.KvPrewrite(ctx, &kvrpcpb.PrewriteRequest{
			Context: routing, Mutations: []*kvrpcpb.Mutation{{Op: kvrpcpb.Op_Put, Key: request.Key, Value: request.Value}},
			PrimaryLock: request.Key, StartVersion: request.StartTS, LockTtl: request.LockTTLMS, TxnSize: 1,
			MinCommitTs: request.MinCommitTS,
		})
		if err == nil && response == nil {
			err = errors.New("empty Prewrite response")
		}
		if err == nil {
			output.RegionError, output.KeyErrors, output.MinCommitTS = response.GetRegionError(), response.GetErrors(), response.GetMinCommitTs()
		}
	case "commit":
		var response *kvrpcpb.CommitResponse
		response, err = client.KvCommit(ctx, &kvrpcpb.CommitRequest{
			Context: routing, StartVersion: request.StartTS, CommitVersion: request.CommitTS,
			Keys: [][]byte{request.Key}, PrimaryKey: request.Key,
		})
		if err == nil && response == nil {
			err = errors.New("empty Commit response")
		}
		if err == nil {
			output.RegionError = response.GetRegionError()
			if response.GetError() != nil {
				output.KeyErrors = []*kvrpcpb.KeyError{response.GetError()}
			}
		}
	case "rollback":
		var response *kvrpcpb.BatchRollbackResponse
		response, err = client.KvBatchRollback(ctx, &kvrpcpb.BatchRollbackRequest{
			Context: routing, StartVersion: request.StartTS, Keys: [][]byte{request.Key},
		})
		if err == nil && response == nil {
			err = errors.New("empty Rollback response")
		}
		if err == nil {
			output.RegionError = response.GetRegionError()
			if response.GetError() != nil {
				output.KeyErrors = []*kvrpcpb.KeyError{response.GetError()}
			}
		}
	default:
		err = fmt.Errorf("unsupported operation %q", request.Kind)
	}
	if err != nil {
		output.Error = err.Error()
		if len(output.Error) > 2048 {
			output.Error = output.Error[:2048]
		}
	}
	output.OK = err == nil && output.RegionError == nil && len(output.KeyErrors) == 0
	return output
}

func executeBatch(ctx context.Context, b batch) ([]result, error) {
	if err := b.validate(); err != nil {
		return nil, err
	}
	connections := make(map[string]*grpc.ClientConn)
	defer func() {
		for _, connection := range connections {
			_ = connection.Close()
		}
	}()
	for _, request := range b.Requests {
		if connections[request.Address] != nil {
			continue
		}
		connection, err := grpc.NewClient("passthrough:///"+request.Address, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, err
		}
		connections[request.Address] = connection
	}
	results := make([]result, len(b.Requests))
	jobs := make(chan int)
	var workers sync.WaitGroup
	for range b.Parallelism {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for index := range jobs {
				request := b.Requests[index]
				results[index] = executeOne(ctx, b, request, tikvpb.NewTikvClient(connections[request.Address]))
			}
		}()
	}
	for index := range b.Requests {
		jobs <- index
	}
	close(jobs)
	workers.Wait()
	return results, nil
}

func run(input io.Reader, output io.Writer) error {
	raw, err := io.ReadAll(io.LimitReader(input, maxInputBytes+1))
	if err != nil {
		return err
	}
	if len(raw) > maxInputBytes {
		return errors.New("input exceeds 16MiB")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var b batch
	if err := decoder.Decode(&b); err != nil {
		return err
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return errors.New("expected exactly one JSON batch")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	results, err := executeBatch(ctx, b)
	if err != nil {
		return err
	}
	return json.NewEncoder(output).Encode(struct {
		Results []result `json:"results"`
	}{results})
}

func main() {
	if err := run(os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
