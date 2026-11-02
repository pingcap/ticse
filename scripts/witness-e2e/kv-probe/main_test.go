// Copyright 2026 PingCAP, Inc.

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/errorpb"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"google.golang.org/grpc"
)

type fakeClient struct {
	get      func(context.Context, *kvrpcpb.GetRequest) (*kvrpcpb.GetResponse, error)
	prewrite func(context.Context, *kvrpcpb.PrewriteRequest) (*kvrpcpb.PrewriteResponse, error)
	commit   func(context.Context, *kvrpcpb.CommitRequest) (*kvrpcpb.CommitResponse, error)
	rollback func(context.Context, *kvrpcpb.BatchRollbackRequest) (*kvrpcpb.BatchRollbackResponse, error)
}

func (f fakeClient) KvGet(ctx context.Context, request *kvrpcpb.GetRequest, _ ...grpc.CallOption) (*kvrpcpb.GetResponse, error) {
	if f.get == nil {
		return nil, nil
	}
	return f.get(ctx, request)
}

func (f fakeClient) KvPrewrite(ctx context.Context, request *kvrpcpb.PrewriteRequest, _ ...grpc.CallOption) (*kvrpcpb.PrewriteResponse, error) {
	if f.prewrite == nil {
		return nil, nil
	}
	return f.prewrite(ctx, request)
}

func (f fakeClient) KvCommit(ctx context.Context, request *kvrpcpb.CommitRequest, _ ...grpc.CallOption) (*kvrpcpb.CommitResponse, error) {
	if f.commit == nil {
		return nil, nil
	}
	return f.commit(ctx, request)
}

func (f fakeClient) KvBatchRollback(ctx context.Context, request *kvrpcpb.BatchRollbackRequest, _ ...grpc.CallOption) (*kvrpcpb.BatchRollbackResponse, error) {
	if f.rollback == nil {
		return nil, nil
	}
	return f.rollback(ctx, request)
}

func validBatch() batch {
	return batch{
		Namespace: "witness-test", ClusterID: 123, KeyspaceID: 37, KeyspaceName: "cluster1", Parallelism: 2,
		Requests: []operation{{
			ID: "region-a", Kind: "get", Address: "full-a-0.full-a.witness-test.svc.cluster.local:20160",
			Capability: "full-v1", RegionID: 17, ConfVer: 2, Version: 3, PeerID: 41, StoreID: 11,
			Key: []byte{'x', 0, 0, 37, 't', 1}, ReadTS: 200, TimeoutMS: 1000,
		}},
	}
}

func TestRejectInvalidBatchBeforeRPC(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*batch)
	}{
		{"foreign namespace", func(b *batch) { b.Namespace = "another-test" }},
		{"unscoped endpoint", func(b *batch) { b.Requests[0].Address = "127.0.0.1:20160" }},
		{"foreign suffix", func(b *batch) { b.Requests[0].Address += ".example.com" }},
		{"PD endpoint", func(b *batch) { b.Requests[0].Address = strings.Replace(b.Requests[0].Address, "20160", "2379", 1) }},
		{"LogOnly peer", func(b *batch) { b.Requests[0].Capability = "logonly-v1" }},
		{"missing epoch", func(b *batch) { b.Requests[0].Version = 0 }},
		{"missing peer", func(b *batch) { b.Requests[0].PeerID = 0 }},
		{"missing cluster", func(b *batch) { b.ClusterID = 0 }},
		{"foreign keyspace", func(b *batch) { b.Requests[0].Key[3]++ }},
		{"raw key", func(b *batch) { b.Requests[0].Key[0] = 'r' }},
		{"oversized keyspace", func(b *batch) { b.KeyspaceID = 1 << 24 }},
		{"oversized value", func(b *batch) { b.Requests[0].Value = make([]byte, 65537) }},
		{"unbounded deadline", func(b *batch) { b.Requests[0].TimeoutMS = 5001 }},
		{"unbounded parallelism", func(b *batch) { b.Parallelism = 17 }},
		{"missing read timestamp", func(b *batch) { b.Requests[0].ReadTS = 0 }},
		{"duplicate operation", func(b *batch) { b.Requests = append(b.Requests, b.Requests[0]) }},
		{"empty batch", func(b *batch) { b.Requests = nil }},
		{"unknown operation", func(b *batch) { b.Requests[0].Kind = "resolve-all-locks" }},
		{"missing prewrite timestamp", func(b *batch) { b.Requests[0].Kind = "prewrite"; b.Requests[0].LockTTLMS = 10000 }},
		{"unbounded lock TTL", func(b *batch) {
			b.Requests[0].Kind = "prewrite"
			b.Requests[0].StartTS = 100
			b.Requests[0].LockTTLMS = 1800001
		}},
		{"nonincreasing commit timestamp", func(b *batch) {
			b.Requests[0].Kind = "commit"
			b.Requests[0].StartTS = 100
			b.Requests[0].CommitTS = 100
		}},
		{"missing rollback timestamp", func(b *batch) { b.Requests[0].Kind = "rollback" }},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			b := validBatch()
			test.mutate(&b)
			if _, err := executeBatch(context.Background(), b); err == nil {
				t.Fatal("invalid batch accepted")
			}
		})
	}
}

func assertRouting(t *testing.T, b batch, request operation, actual *kvrpcpb.Context) {
	t.Helper()
	if actual.GetClusterId() != b.ClusterID || actual.GetRegionId() != request.RegionID ||
		actual.GetRegionEpoch().GetConfVer() != request.ConfVer || actual.GetRegionEpoch().GetVersion() != request.Version ||
		actual.GetPeer().GetId() != request.PeerID || actual.GetPeer().GetStoreId() != request.StoreID ||
		actual.GetApiVersion() != kvrpcpb.APIVersion_V2 || actual.GetKeyspaceId() != b.KeyspaceID ||
		actual.GetKeyspaceName() != b.KeyspaceName {
		t.Fatalf("incorrect cached routing: %+v", actual)
	}
	if _, ok := actual.Keyspace.(*kvrpcpb.Context_KeyspaceId); !ok {
		t.Fatal("numeric keyspace identity was not set")
	}
}

func TestGetReturnsDigestAndOptionalValue(t *testing.T) {
	b := validBatch()
	value := []byte("distinct-staged-row-value")
	digest := sha256.Sum256(value)
	for _, raw := range []bool{false, true} {
		request := b.Requests[0]
		request.ReturnValue = raw
		client := fakeClient{get: func(ctx context.Context, actual *kvrpcpb.GetRequest) (*kvrpcpb.GetResponse, error) {
			assertRouting(t, b, request, actual.Context)
			if !bytes.Equal(actual.Key, request.Key) || actual.Version != request.ReadTS {
				t.Fatal("Get changed the cached key or reserved timestamp")
			}
			deadline, ok := ctx.Deadline()
			if !ok || time.Until(deadline) > time.Second {
				t.Fatal("RPC deadline missing")
			}
			return &kvrpcpb.GetResponse{Value: value}, nil
		}}
		output := executeOne(context.Background(), b, request, client)
		if !output.OK || output.ValueSHA256 != hex.EncodeToString(digest[:]) || output.ValueBytes != len(value) ||
			(raw && !bytes.Equal(output.Value, value)) || (!raw && output.Value != nil) {
			t.Fatalf("incorrect value evidence: %+v", output)
		}
	}
}

func TestPrewriteUsesOrdinaryTwoPhaseCommit(t *testing.T) {
	b := validBatch()
	request := b.Requests[0]
	request.Kind, request.StartTS, request.LockTTLMS, request.Value = "prewrite", 100, 60000, []byte("new-row")
	if err := (batch{Namespace: b.Namespace, ClusterID: b.ClusterID, KeyspaceID: b.KeyspaceID,
		KeyspaceName: b.KeyspaceName, Parallelism: 1, Requests: []operation{request}}).validate(); err != nil {
		t.Fatal(err)
	}
	client := fakeClient{prewrite: func(_ context.Context, actual *kvrpcpb.PrewriteRequest) (*kvrpcpb.PrewriteResponse, error) {
		assertRouting(t, b, request, actual.Context)
		if actual.UseAsyncCommit || actual.TryOnePc || actual.StartVersion != 100 || actual.LockTtl != 60000 ||
			actual.TxnSize != 1 || !bytes.Equal(actual.PrimaryLock, request.Key) || len(actual.Mutations) != 1 ||
			actual.Mutations[0].Op != kvrpcpb.Op_Put || !bytes.Equal(actual.Mutations[0].Key, request.Key) ||
			!bytes.Equal(actual.Mutations[0].Value, request.Value) {
			t.Fatalf("unexpected prewrite: %+v", actual)
		}
		return &kvrpcpb.PrewriteResponse{MinCommitTs: 101}, nil
	}}
	output := executeOne(context.Background(), b, request, client)
	if !output.OK || output.MinCommitTS != 101 {
		t.Fatalf("prewrite result lost commit bound: %+v", output)
	}
}

func TestCommitAndRollbackUseExactPreparedKey(t *testing.T) {
	b := validBatch()
	request := b.Requests[0]
	request.Kind, request.StartTS, request.CommitTS = "commit", 100, 150
	client := fakeClient{
		commit: func(_ context.Context, actual *kvrpcpb.CommitRequest) (*kvrpcpb.CommitResponse, error) {
			assertRouting(t, b, request, actual.Context)
			if actual.StartVersion != 100 || actual.CommitVersion != 150 || !bytes.Equal(actual.PrimaryKey, request.Key) ||
				!reflect.DeepEqual(actual.Keys, [][]byte{request.Key}) {
				t.Fatalf("incorrect commit: %+v", actual)
			}
			return &kvrpcpb.CommitResponse{}, nil
		},
		rollback: func(_ context.Context, actual *kvrpcpb.BatchRollbackRequest) (*kvrpcpb.BatchRollbackResponse, error) {
			assertRouting(t, b, request, actual.Context)
			if actual.StartVersion != 100 || !reflect.DeepEqual(actual.Keys, [][]byte{request.Key}) {
				t.Fatalf("incorrect rollback: %+v", actual)
			}
			return &kvrpcpb.BatchRollbackResponse{}, nil
		},
	}
	if output := executeOne(context.Background(), b, request, client); !output.OK {
		t.Fatalf("commit failed: %+v", output)
	}
	request.Kind = "rollback"
	if output := executeOne(context.Background(), b, request, client); !output.OK {
		t.Fatalf("rollback failed: %+v", output)
	}
}

func TestPreservesRegionKeyAndTransportErrors(t *testing.T) {
	b := validBatch()
	request := b.Requests[0]
	regionError := &errorpb.Error{Message: "not leader"}
	keyError := &kvrpcpb.KeyError{Abort: "write conflict"}
	for _, response := range []*kvrpcpb.GetResponse{
		{RegionError: regionError}, {Error: keyError}, {NotFound: true},
	} {
		output := executeOne(context.Background(), b, request, fakeClient{get: func(context.Context, *kvrpcpb.GetRequest) (*kvrpcpb.GetResponse, error) {
			return response, nil
		}})
		if response.NotFound {
			if !output.OK || !output.NotFound {
				t.Fatal("not-found observation lost")
			}
		} else if output.OK || (output.RegionError != regionError && len(output.KeyErrors) == 0) {
			t.Fatalf("RPC error was hidden: %+v", output)
		}
		if output.ValueSHA256 != "" {
			t.Fatal("failed or missing Get produced a value digest")
		}
	}
	output := executeOne(context.Background(), b, request, fakeClient{get: func(context.Context, *kvrpcpb.GetRequest) (*kvrpcpb.GetResponse, error) {
		return nil, errors.New(strings.Repeat("transport failed", 1000))
	}})
	if output.OK || len(output.Error) != 2048 {
		t.Fatal("transport error was hidden or unbounded")
	}
}

func TestDeadlineAndEmptyResponsesFail(t *testing.T) {
	b := validBatch()
	request := b.Requests[0]
	request.TimeoutMS = 5
	output := executeOne(context.Background(), b, request, fakeClient{get: func(ctx context.Context, _ *kvrpcpb.GetRequest) (*kvrpcpb.GetResponse, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}})
	if output.OK || !strings.Contains(output.Error, "deadline exceeded") {
		t.Fatalf("RPC did not stop at deadline: %+v", output)
	}
	for _, kind := range []string{"get", "prewrite", "commit", "rollback", "invalid"} {
		request.Kind = kind
		output := executeOne(context.Background(), b, request, fakeClient{})
		if output.OK || output.Error == "" {
			t.Fatalf("empty %s response reported success", kind)
		}
	}
}

func TestInputRejectsUnknownFieldsAndMultipleBatches(t *testing.T) {
	for _, input := range []string{`{"pd_address":"pd:2379"}`, `{} {}`, strings.Repeat(" ", maxInputBytes+1)} {
		var output bytes.Buffer
		if err := run(strings.NewReader(input), &output); err == nil || output.Len() != 0 {
			t.Fatal("invalid input produced an RPC result")
		}
	}
}
