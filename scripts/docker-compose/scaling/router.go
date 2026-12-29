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
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"sync"
	"time"
)

// The benchmark proxy forwards each attempt once. TiKV owns retries.
type pool struct {
	sync.Mutex
	transport  http.RoundTripper
	control    string
	ready      []string
	active     map[string]int
	next       int
	generation uint64
}

func workerReady(client *http.Client, ip string) bool {
	resp, err := client.Get("http://" + ip + ":19000/readyz")
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

func (p *pool) discover() {
	client := http.Client{Timeout: time.Second}
	for {
		p.Lock()
		generation := p.generation
		p.Unlock()
		hosts, err := net.LookupHost("copr-worker")
		if err != nil {
			log.Print(err)
		}
		sort.Strings(hosts)
		var ready []string
		for _, ip := range hosts {
			if workerReady(&client, ip) {
				ready = append(ready, ip)
			}
		}
		p.publish(generation, ready)
		time.Sleep(time.Second)
	}
}

func (p *pool) publish(generation uint64, ready []string) {
	p.Lock()
	defer p.Unlock()
	if generation == p.generation {
		p.ready = slices.DeleteFunc(ready, func(ip string) bool { return !p.available(ip) })
	}
}

func (p *pool) available(ip string) bool {
	_, err := os.Stat(filepath.Join(p.control, "drain-"+ip))
	return os.IsNotExist(err)
}

func upstreamError(w http.ResponseWriter, r *http.Request, err error) {
	log.Printf("client=%s upstream error=%v", r.RemoteAddr, err)
	http.Error(w, "coprocessor upstream unavailable", http.StatusServiceUnavailable)
}

// Invalidate discovery passes that started while the worker still existed.
func (p *pool) forget(ip string, hosts []string) bool {
	p.Lock()
	defer p.Unlock()
	if slices.Contains(hosts, ip) || p.active[ip] != 0 || p.available(ip) {
		return false
	}
	p.generation++
	p.ready = slices.DeleteFunc(p.ready, func(host string) bool { return host == ip })
	delete(p.active, ip)
	return true
}

func (p *pool) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p.Lock()
	for range p.ready {
		ip := p.ready[p.next%len(p.ready)]
		p.next++
		if !p.available(ip) {
			continue
		}
		p.active[ip]++
		p.Unlock()
		defer func() { p.Lock(); p.active[ip]--; p.Unlock() }()
		proxy := httputil.ReverseProxy{
			Transport:    p.transport,
			ErrorHandler: upstreamError,
			Rewrite: func(req *httputil.ProxyRequest) {
				req.Out.URL.Scheme = "http"
				req.Out.URL.Host = ip + ":19000"
			},
			ModifyResponse: func(resp *http.Response) error {
				log.Printf("client=%s worker=%s status=%d busy=%s", r.RemoteAddr, ip, resp.StatusCode, resp.Header.Get("X-Tikv-Coprocessor-Busy"))
				return nil
			},
		}
		proxy.ServeHTTP(w, r)
		return
	}
	p.Unlock()
	http.Error(w, "no ready workers", 503)
}

// Probe outside the lock so a slow peer cannot block request forwarding.
func (p *pool) drainStatus(ip string) string {
	p.Lock()
	hosts := slices.Clone(p.ready)
	p.Unlock()
	client := &http.Client{Transport: p.transport, Timeout: time.Second}
	for _, peer := range hosts {
		if peer == ip || !p.available(peer) || !workerReady(client, peer) {
			continue
		}
		p.Lock()
		defer p.Unlock()
		if !slices.Contains(p.ready, peer) || !p.available(peer) {
			return "unsafe"
		}
		if p.available(ip) {
			return "available"
		}
		if p.active[ip] > 0 {
			return "busy"
		}
		return "idle"
	}
	return "unsafe"
}

func main() {
	p := &pool{control: "/control", active: make(map[string]int)}
	go p.discover()
	http.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		p.Lock()
		defer p.Unlock()
		for _, ip := range p.ready {
			if p.available(ip) {
				w.WriteHeader(http.StatusOK)
				return
			}
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	http.HandleFunc("/idle/", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(p.drainStatus(r.URL.Path[len("/idle/"):])))
	})
	http.HandleFunc("/removed/", func(w http.ResponseWriter, r *http.Request) {
		ip := r.URL.Path[len("/removed/"):]
		hosts, err := net.LookupHost("copr-worker")
		if err == nil && p.forget(ip, hosts) {
			w.Write([]byte("removed"))
			return
		}
		w.Write([]byte("pending"))
	})
	http.Handle("/", p)
	server := &http.Server{
		Addr:              ":19000",
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	log.Fatal(server.ListenAndServe())
}
