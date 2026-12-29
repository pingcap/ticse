// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

func TestUpstreamFailure(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	listener.Close()
	transport := &http.Transport{DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, addr)
	}}
	defer transport.CloseIdleConnections()
	p := &pool{control: t.TempDir(), transport: transport, active: make(map[string]int), ready: []string{"127.0.0.1"}}
	rec := httptest.NewRecorder()
	p.ServeHTTP(rec, httptest.NewRequest("POST", "/coprocessor", nil))
	if rec.Code != 503 || strings.TrimSpace(rec.Body.String()) == "" || rec.Header().Get("X-Tikv-Coprocessor-Busy") != "" {
		t.Fatalf("unexpected failure: %v", rec)
	}
}

func TestDrainDuringDiscovery(t *testing.T) {
	const ip = "127.0.0.1"
	p := &pool{control: t.TempDir(), ready: []string{ip}, active: map[string]int{ip: 1}}
	marker := filepath.Join(p.control, "drain-"+ip)
	if err := os.WriteFile(marker, nil, 0600); err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	p.ServeHTTP(rec, httptest.NewRequest("POST", "/coprocessor", nil))
	if rec.Body.String() != "no ready workers\n" || p.forget(ip, nil) {
		t.Fatal("admitted or removed active replica")
	}
	p.active[ip]--
	if p.forget(ip, []string{ip}) || !p.forget(ip, nil) {
		t.Fatal("wrong discovery acknowledgment")
	}
	if err := os.Remove(marker); err != nil {
		t.Fatal(err)
	}
	p.publish(0, []string{ip})
	if len(p.ready) != 0 {
		t.Fatal("stale discovery restored removed replica")
	}
}

func TestReadinessAndRetryOnPeer(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/coprocessor" {
			w.Header().Set("X-Tikv-Coprocessor-Busy", "permits")
			http.Error(w, "busy", 503)
			return
		}
		if r.URL.Path == "/healthz" {
			w.WriteHeader(200)
			return
		}
		if r.URL.Path == "/readyz" {
			http.Error(w, "draining", 503)
			return
		}
		w.Write([]byte("rows"))
	}))
	defer server.Close()
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("rows"))
	}))
	defer peer.Close()
	transport := &http.Transport{DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
		target := server
		if address == "127.0.0.2:19000" {
			target = peer
		}
		return (&net.Dialer{}).DialContext(ctx, network, target.Listener.Addr().String())
	}}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport}
	if workerReady(client, "127.0.0.1") || !workerReady(client, "127.0.0.2") {
		t.Fatal("draining worker passed readiness or peer was rejected")
	}
	// Exercise two separate client attempts through the same pool.
	p := &pool{transport: transport, control: t.TempDir(), active: make(map[string]int), ready: []string{"127.0.0.1", "127.0.0.2"}}
	for i := 0; i < 2; i++ {
		rec := httptest.NewRecorder()
		p.ServeHTTP(rec, httptest.NewRequest("POST", "/coprocessor", nil))
		body := rec.Body.String()
		if i == 0 && rec.Code == 503 && rec.Header().Get("X-Tikv-Coprocessor-Busy") == "permits" {
			continue
		}
		if i != 1 || rec.Code != 200 || body != "rows" {
			t.Fatalf("unexpected response %d %q", rec.Code, body)
		}
	}
}

func TestDrainRequiresReadyPeer(t *testing.T) {
	var ready atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/metrics" || (r.URL.Path == "/readyz" && ready.Load()) {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	transport := &http.Transport{DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, server.Listener.Addr().String())
	}}
	defer transport.CloseIdleConnections()
	const target = "127.0.0.1"
	p := &pool{control: t.TempDir(), transport: transport, ready: []string{target, "127.0.0.2"}}
	if p.drainStatus(target) != "unsafe" {
		t.Fatal("draining peer allowed scale-in")
	}
	ready.Store(true)
	if p.drainStatus(target) != "available" {
		t.Fatal("ready peer should allow drain")
	}
	if err := os.WriteFile(filepath.Join(p.control, "drain-"+target), nil, 0600); err != nil {
		t.Fatal(err)
	}
	if p.drainStatus(target) != "idle" {
		t.Fatal("expected idle worker")
	}
	ready.Store(false)
	if p.drainStatus(target) != "unsafe" {
		t.Fatal("peer lost during drain")
	}
}
