// SPDX-License-Identifier: Apache-2.0
package main

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// These tests require the release binary. They do not run during k6 measurements.
func startProxy(t *testing.T, full, archive http.HandlerFunc) string {
	t.Helper()
	return startWithTopology(t, topology, full, archive)
}

func startWithTopology(t *testing.T, configTemplate string, full, archive http.HandlerFunc) string {
	t.Helper()
	a, b := httptest.NewServer(full), httptest.NewServer(archive)
	t.Cleanup(a.Close)
	t.Cleanup(b.Close)
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	config := fmt.Sprintf(configTemplate, l.Addr().(*net.TCPAddr).Port, 18182, a.URL, b.URL)
	l.Close()
	path := t.TempDir() + "/proxy.toml"
	if err := os.WriteFile(path, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("./lobster-blood", path)
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cmd.Process.Kill()
		cmd.Wait()
	})
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if conn, err := net.DialTimeout("tcp4", addr, 100*time.Millisecond); err == nil {
			conn.Close()
			return "http://" + addr + "/"
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("proxy did not start")
	return ""
}

func TestDirectEndpoint(t *testing.T) {
	const call = `{"jsonrpc":"2.0","id":1,"method":"eth_call","params":[]}`
	const valid = " [ " + call + " ]\n"
	const reply = " [ " + `{"jsonrpc":"2.0","id":1,"result":"ok"}` + " ]\n"
	var calls atomic.Int32
	full := func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		body, err := io.ReadAll(r.Body)
		if err != nil || string(body) != valid {
			t.Errorf("unexpected upstream request: %q (%v)", body, err)
		}
		io.WriteString(w, reply)
	}
	direct := strings.Replace(topology, `remote = "router"`, `remote = "full"`, 1)
	url := startWithTopology(t, direct, full, func(http.ResponseWriter, *http.Request) {
		t.Error("unexpected archive request")
	})
	for _, tc := range []struct {
		body   string
		status int
	}{
		{"[" + call + ",{}]", 400},
		{valid, 200},
	} {
		res, err := client.Post(url, "application/json", strings.NewReader(tc.body))
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(res.Body)
		res.Body.Close()
		if err != nil || res.StatusCode != tc.status || (tc.status == 200 && string(data) != reply) {
			t.Fatalf("unexpected response: %d %q (%v)", res.StatusCode, data, err)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("expected only the valid request upstream, got %d calls", calls.Load())
	}
}

func TestUpstreamReuseAcrossBursts(t *testing.T) {
	const concurrency = 16
	var peers sync.Map
	var opened atomic.Int32
	arrived := make(chan struct{}, concurrency)
	release := make(chan struct{}, concurrency)
	url := startProxy(t, func(w http.ResponseWriter, r *http.Request) {
		if _, seen := peers.LoadOrStore(r.RemoteAddr, true); !seen {
			opened.Add(1)
		}
		arrived <- struct{}{}
		select {
		case <-release:
			io.WriteString(w, `{"jsonrpc":"2.0","id":1,"result":"0x1"}`)
		case <-r.Context().Done():
		}
	}, func(http.ResponseWriter, *http.Request) { t.Error("unexpected archive request") })
	s := workload("small", "eth_blockNumber")
	for range 5 {
		done := make(chan error, concurrency)
		for range concurrency {
			go func() { done <- s.send(url, new(bytes.Buffer)) }()
		}
		for range concurrency {
			select {
			case <-arrived:
			case err := <-done:
				t.Fatalf("request ended before all clients arrived: %v", err)
			case <-time.After(4 * time.Second):
				t.Fatal("upstream burst did not reach full concurrency")
			}
		}
		for range concurrency {
			release <- struct{}{}
		}
		for range concurrency {
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}
	}
	if n := opened.Load(); n > concurrency {
		t.Fatalf("opened %d upstream connections for %d persistent clients", n, concurrency)
	}
}

func TestStreaming(t *testing.T) {
	for _, split := range []bool{false, true} {
		t.Run(fmt.Sprintf("split=%v", split), func(t *testing.T) {
			// Both backends must receive their group before either can finish.
			// The client must see part of the first object before we send its tail.
			archiveReady := make(chan struct{}, 1)
			resume := make(chan struct{})
			var fullCalls, archiveCalls atomic.Int32
			s := workload("single", "eth_blockNumber")
			first := `{"jsonrpc":"2.0","id":1,"result":"0x`
			last := `1"}`
			if split {
				s = workload("split", "eth_blockNumber", "eth_getLogs", "eth_blockNumber")
				last += `,{"jsonrpc":"2.0","id":3,"result":"0x1"}]`
			}
			full := func(w http.ResponseWriter, r *http.Request) {
				fullCalls.Add(1)
				data, _ := io.ReadAll(r.Body)
				if split {
					if !bytes.HasPrefix(data, []byte("[")) || bytes.Count(data, []byte(`"method"`)) != 2 {
						t.Errorf("expected one two-call sub-batch: %s", data)
					}
					select {
					case <-archiveReady:
					case <-r.Context().Done():
						return
					}
					io.WriteString(w, "[")
				}
				io.WriteString(w, first)
				w.(http.Flusher).Flush()
				select {
				case <-resume:
					io.WriteString(w, last)
				case <-r.Context().Done():
				}
			}
			archive := func(w http.ResponseWriter, r *http.Request) {
				archiveCalls.Add(1)
				data, _ := io.ReadAll(r.Body)
				if !bytes.HasPrefix(data, []byte("{")) || !bytes.Contains(data, []byte("eth_getLogs")) {
					t.Errorf("expected a single call: %s", data)
				}
				select {
				case archiveReady <- struct{}{}:
				case <-r.Context().Done():
					return
				}
				select {
				case <-resume:
					fmt.Fprintf(w, `{"jsonrpc":"2.0","id":2,"result":"%s"}`, results["eth_getLogs"])
				case <-r.Context().Done():
				}
			}
			url := startProxy(t, full, archive)
			res, err := client.Post(url, "application/json", strings.NewReader(s.request))
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			prefix := make([]byte, len(first))
			if _, err := io.ReadFull(res.Body, prefix); err != nil {
				t.Fatal("no response fragment before upstream EOF:", err)
			}
			close(resume)
			tail, err := io.ReadAll(res.Body)
			if err != nil {
				t.Fatal(err)
			}
			if err := s.check(append(prefix, tail...)); err != nil {
				t.Fatal(err)
			}
			if fullCalls.Load() != 1 || (split && archiveCalls.Load() != 1) || (!split && archiveCalls.Load() != 0) {
				t.Fatalf("unexpected calls: full=%d archive=%d", fullCalls.Load(), archiveCalls.Load())
			}
		})
	}
}

func TestMergeBetweenObjects(t *testing.T) {
	const a = `{"jsonrpc":"2.0","id":1,"result":"first"}`
	const b = `{"jsonrpc":"2.0","id":2,"result":"other"}`
	const c = `{"jsonrpc":"2.0","id":3,"result":"last"}`
	firstSeen := make(chan struct{})
	secondSeen := make(chan struct{})
	full := func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "["+a+",")
		w.(http.Flusher).Flush()
		select {
		case <-secondSeen:
			io.WriteString(w, c+"]")
		case <-r.Context().Done():
		}
	}
	archive := func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-firstSeen:
			io.WriteString(w, b)
		case <-r.Context().Done():
		}
	}
	url := startProxy(t, full, archive)
	s := workload("split", "eth_call", "eth_getLogs", "eth_call")
	res, err := client.Post(url, "application/json", strings.NewReader(s.request))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	for _, want := range []string{"[" + a, "," + b, "," + c + "]"} {
		buf := make([]byte, len(want))
		if _, err := io.ReadFull(res.Body, buf); err != nil || string(buf) != want {
			t.Fatalf("expected %q before next upstream write, got %q (%v)", want, buf, err)
		}
		switch want {
		case "[" + a:
			close(firstSeen)
		case "," + b:
			close(secondSeen)
		}
	}
	if extra, err := io.ReadAll(res.Body); err != nil || len(extra) != 0 {
		t.Fatalf("bad stream termination: %q (%v)", extra, err)
	}
}

func TestTruncatedResponse(t *testing.T) {
	var calls atomic.Int32
	broken := func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		io.WriteString(w, `{"jsonrpc":"2.0","id":1,"result":"partial`)
		w.(http.Flusher).Flush()
	}
	url := startProxy(t, broken, func(w http.ResponseWriter, _ *http.Request) {
		io.WriteString(w, `{"jsonrpc":"2.0","id":2,"result":"ok"}`)
	})
	for _, s := range []scenario{
		workload("single", "eth_call"),
		workload("split", "eth_call", "eth_getLogs"),
	} {
		resp, err := client.Post(url, "application/json", strings.NewReader(s.request))
		if err != nil {
			continue // The proxy can abort before it sends the headers.
		}
		_, err = io.ReadAll(resp.Body)
		resp.Body.Close()
		if err == nil && resp.StatusCode == 200 {
			t.Fatalf("%s: clean EOF on a truncated response", s.name)
		}
	}
	if calls.Load() != 2 {
		t.Fatalf("expected one upstream attempt per request, got %d", calls.Load())
	}
}
