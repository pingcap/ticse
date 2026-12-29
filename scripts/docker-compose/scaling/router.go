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
	"sort"
	"sync"
	"time"
)

// The benchmark proxy forwards each attempt once. TiKV owns retries.
type pool struct {
	sync.Mutex
	ready  []string
	active map[string]int
	next   int
}

func (p *pool) discover() {
	client := http.Client{Timeout: time.Second}
	for {
		hosts, err := net.LookupHost("copr-worker")
		if err != nil {
			log.Print(err)
		}
		sort.Strings(hosts)
		var ready []string
		for _, ip := range hosts {
			resp, err := client.Get("http://" + ip + ":19000/healthz")
			if err == nil {
				resp.Body.Close()
				if resp.StatusCode == 200 {
					ready = append(ready, ip)
				}
			}
		}
		p.Lock()
		p.ready = ready
		p.Unlock()
		time.Sleep(time.Second)
	}
}

func available(ip string) bool {
	_, err := os.Stat("/control/drain-" + ip)
	return os.IsNotExist(err)
}

func (p *pool) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p.Lock()
	for range p.ready {
		ip := p.ready[p.next%len(p.ready)]
		p.next++
		if !available(ip) {
			continue
		}
		p.active[ip]++
		p.Unlock()
		defer func() { p.Lock(); p.active[ip]--; p.Unlock() }()
		proxy := httputil.ReverseProxy{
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

func main() {
	p := &pool{active: make(map[string]int)}
	go p.discover()
	http.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		p.Lock()
		defer p.Unlock()
		for _, ip := range p.ready {
			if available(ip) {
				w.WriteHeader(http.StatusOK)
				return
			}
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	http.HandleFunc("/idle/", func(w http.ResponseWriter, r *http.Request) {
		p.Lock()
		defer p.Unlock()
		if p.active[r.URL.Path[len("/idle/"):]] > 0 {
			w.Write([]byte("busy"))
		} else {
			w.Write([]byte("idle"))
		}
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
