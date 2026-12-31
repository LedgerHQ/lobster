// SPDX-License-Identifier: Apache-2.0
package main

import (
	"bytes"
	"encoding/json"
	"flag"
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

var proxyBinary = flag.String("proxy", "./lobster-blood", "proxy executable for network tests")
var roundRobin = flag.Bool("round-robin", false, "run network tests with round-robin connection acceptance")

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
	args := []string{path}
	if *roundRobin {
		args = []string{"--round-robin", path}
	}
	cmd := exec.Command(*proxyBinary, args...)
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
		var got, want bytes.Buffer
		if err != nil || res.StatusCode != tc.status || (tc.status == 200 &&
			(json.Compact(&got, data) != nil || json.Compact(&want, []byte(reply)) != nil || got.String() != want.String())) {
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

func TestMergeBeforeHeader(t *testing.T) {
	// A has started an object but has no result yet. B must be able to finish
	// before A receives the rest of its header.
	const header = `{"jsonrpc":"2.0","id":1,"result":`
	const other = `{"jsonrpc":"2.0","id":2,"result":"ready"}`
	started := make(chan struct{})
	release := make(chan struct{})
	full := func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, header)
		w.(http.Flusher).Flush()
		close(started)
		select {
		case <-release:
			io.WriteString(w, `{"nested":[true,null]}}`)
		case <-r.Context().Done():
		}
	}
	archive := func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-started:
			io.WriteString(w, other)
		case <-r.Context().Done():
		}
	}
	url := startProxy(t, full, archive)
	s := workload("split", "eth_call", "eth_getLogs")
	res, err := client.Post(url, "application/json", strings.NewReader(s.request))
	if err != nil {
		close(release)
		t.Fatal(err)
	}
	defer res.Body.Close()
	first := make([]byte, len(other)+1)
	_, err = io.ReadFull(res.Body, first)
	close(release)
	if err != nil || string(first) != "["+other {
		t.Fatalf("incomplete header blocked the ready group: %q (%v)", first, err)
	}
	tail, err := io.ReadAll(res.Body)
	if err != nil || string(tail) != ","+header+`{"nested":[true,null]}}]` {
		t.Fatalf("unexpected tail %q (%v)", tail, err)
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
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err == nil && resp.StatusCode == 200 && json.Valid(body) {
			t.Fatalf("%s: accepted a truncated object: %s", s.name, body)
		}
	}
	if calls.Load() != 2 {
		t.Fatalf("expected one upstream attempt per request, got %d", calls.Load())
	}
}

func withRouter(node string) string {
	return topology[:strings.Index(topology, "[remote.backends.router]")] +
		"[remote.backends.router]\nname = \"router\"\n" + node + "\n" +
		topology[strings.Index(topology, "[remote.frontends]"):]
}

func unexpected(w http.ResponseWriter, r *http.Request) { http.Error(w, "unexpected route", 500) }

func postRPC(url, request string) (string, error) {
	res, err := client.Post(url, "application/json", strings.NewReader(request))
	if err != nil {
		return "", err
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil || res.StatusCode != 200 || !json.Valid(body) {
		return "", fmt.Errorf("HTTP %d: %q (%v)", res.StatusCode, body, err)
	}
	return string(body), nil
}

func rpc(t *testing.T, url, request string, expected ...string) {
	t.Helper()
	body, err := postRPC(url, request)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range expected {
		if !strings.Contains(body, want) {
			t.Fatalf("response %s lacks %q", body, want)
		}
	}
}

func TestComposedRouting(t *testing.T) {
	cfg := withRouter(`type = "QueryParamSwitch"
key = "network"
default = {type = "Deny"}
remotes = [{value = "main", remote = "rewrite"}]
[remote.backends.rewrite]
type = "Rewrite"
mapping = {old = "eth_call"}
remote = {type = "Instrumented", name = "wrapped", remote = "filter"}
[remote.backends.filter]
type = "MethodFilter"
mode = "Allow"
methods = ["eth_(call|getCode)"]
remote = {type = "Switch", routing = "Regexp", remotes = [{name = "eth_.*", remote = "full"}, {name = "eth_call", remote = "archive"}], default = "archive"}`)
	var count atomic.Int32
	url := startWithTopology(t, cfg, func(w http.ResponseWriter, r *http.Request) {
		count.Add(1)
		data, _ := io.ReadAll(r.Body)
		var req call
		if json.Unmarshal(data, &req) != nil || req.Method != "eth_call" || string(req.ID) != "1" ||
			!bytes.Contains(data, []byte(`"method":"old"`)) {
			t.Errorf("unexpected forwarded request: %s", data)
		}
		io.WriteString(w, `{"id":1,"jsonrpc":"2.0","result":"ok"}`)
	}, unexpected)
	one := `{"id":1,"method":"old","params":[{"method":"old"}]}`
	rpc(t, url, one, `"code":-32601`)
	rpc(t, url+"?network=test&network=main", "["+one+`,{"id":2,"method":"eth_callMany"}]`,
		`"result":"ok"`, `"code":-32601`, `Method not found: eth_callMany`)
	if count.Load() != 1 {
		t.Fatalf("forwarded %d requests", count.Load())
	}
}

func TestVersionAuthAndOrigin(t *testing.T) {
	cfg := strings.Replace(topology, `name = "full"`, `name = "full", version = "V1", authToken = "fixture", path = "/rpc"`, 1)
	cfg = strings.Replace(cfg, `httpPath = "/"`, `httpPath = "/", exposeMetadata = true`, 1)
	url := startWithTopology(t, cfg, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RequestURI() != "/rpc" || r.Header.Get("Authorization") != "Basic fixture" {
			t.Errorf("wrong path or auth")
		}
		io.WriteString(w, `{"result":{"id":3},"id":1,"error":null}`)
	}, unexpected)
	rpc(t, url, `{"method":"a","id":1}`, `"jsonrpc":"2.0"`, `"__lobster_origin"`, `"full"`, `"result":{"id":3}`)
}

func TestCacheMissesAndID(t *testing.T) {
	cfg := withRouter(`type = "Cache"
ttl = "60s"
remote = "full"`)
	var calls atomic.Int32
	url := startWithTopology(t, cfg, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		data, _ := io.ReadAll(r.Body)
		var req call
		if err := json.Unmarshal(data, &req); err != nil {
			t.Errorf("expected only one cache miss: %s", data)
			return
		}
		fmt.Fprintf(w, `{"jsonrpc":"2.0","result":{"id":1,"method":"%s"},"id":%s}`, req.Method, req.ID)
	}, unexpected)
	rpc(t, url+"?k=v&a", `{"id":1,"method":"a"}`, `"id":1`)
	rpc(t, url+"?a=&k=v", `{"id":"new","method":"a"}`, `"id":"new"`, `"result":{"id":1`)
	rpc(t, url+"?a&k=v", `[{"id":11,"method":"a"},{"id":12,"method":"b"}]`, `"id":11`, `"id":12`, `"method":"b"`)
	rpc(t, url, `{"id":2,"method":"a"}`, `"id":2`)
	if calls.Load() != 3 {
		t.Fatalf("expected three upstream calls, got %d", calls.Load())
	}
}

func TestSingleFlight(t *testing.T) {
	cfg := withRouter(`type = "Coalesce"
remote = "full"`)
	started := make(chan struct{}, 4)
	release := make(chan struct{})
	var calls atomic.Int32
	url := startWithTopology(t, cfg, func(w http.ResponseWriter, r *http.Request) {
		var req call
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}
		calls.Add(1)
		started <- struct{}{}
		select {
		case <-release:
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":{"id":7}}`, req.ID)
		case <-r.Context().Done():
		}
	}, unexpected)
	done := make(chan error, 4)
	send := func(id, params string) {
		got, err := postRPC(url, `{"method":"getSlot","params":`+params+`,"id":`+id+`}`)
		if err == nil && (!strings.Contains(got, `"id":`+id) || !strings.Contains(got, `"result":{"id":7}`)) {
			err = fmt.Errorf("bad response for %s: %s", id, got)
		}
		done <- err
	}
	go send("1", "[1]")
	go send("4", "[2]")
	for range 2 {
		select {
		case <-started:
		case <-time.After(3 * time.Second):
			close(release)
			t.Fatal("distinct parameters did not reach two upstream calls")
		}
	}
	go send("2", "[1]")
	go send(`"req-3"`, "[1]")
	time.Sleep(75 * time.Millisecond)
	close(release)
	for range 4 {
		if err := <-done; err != nil {
			t.Error(err)
		}
	}
	if calls.Load() != 2 {
		t.Fatalf("expected one upstream call per parameter set, got %d", calls.Load())
	}
}

func TestRecoveryBetweenObjects(t *testing.T) {
	url := startProxy(t, func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `[{"jsonrpc":"2.0","id":1,"result":"ok"},`)
		w.(http.Flusher).Flush()
		io.WriteString(w, `!`)
	}, unexpected)
	got, err := postRPC(url, `[{"id":1,"method":"a"},{"id":2,"method":"a"}]`)
	if err != nil || strings.Count(got, `"id":1`) != 1 || strings.Count(got, `"id":2`) != 1 ||
		!strings.Contains(got, `"result":"ok"`) || strings.Count(got, `-32603`) != 1 {
		t.Fatalf("unexpected recovery: %s (%v)", got, err)
	}
}

func TestHTTPError(t *testing.T) {
	url := startProxy(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(503)
	}, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(429)
		io.WriteString(w, `{"jsonrpc":"2.0","id":2,"error":{"code":-32000,"message":"node"}}`)
	})
	rpc(t, url, `{"id":1,"method":"a"}`, `"id":1`, `-32603`, `Upstream returned 503`)
	rpc(t, url, `{"id":2,"method":"eth_getLogs"}`, `"id":2`, `-32000`, `"node"`)
}

func TestAtomicBucket(t *testing.T) {
	cfg := withRouter(`type = "Backpressure"
strategy = {type = "TokenBucket", capacity = 5, refresh = {interval = "1h"}}
remote = "full"`)
	var calls atomic.Int32
	url := startWithTopology(t, cfg, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var batch []call
		if err := json.NewDecoder(r.Body).Decode(&batch); err != nil {
			t.Error(err)
			return
		}
		var out []string
		for _, c := range batch {
			out = append(out, fmt.Sprintf(`{"jsonrpc":"2.0","id":%s,"result":1}`, c.ID))
		}
		io.WriteString(w, "["+strings.Join(out, ",")+"]")
	}, unexpected)
	for i, n := range []int{3, 3, 2, 1} {
		var batch []string
		for j := range n {
			batch = append(batch, fmt.Sprintf(`{"id":%d,"method":"m"}`, j))
		}
		body, err := postRPC(url, "["+strings.Join(batch, ",")+"]")
		if err != nil || strings.Count(body, `"id":`) != n ||
			(i%2 == 0 && strings.Count(body, `"result":1`) != n) ||
			(i%2 == 1 && (strings.Count(body, "-32005") != n || !strings.Contains(body, `"limit":5`))) {
			t.Fatalf("step %d: %s (%v)", i, body, err)
		}
	}
	if calls.Load() != 2 {
		t.Fatalf("expected two whole batches upstream, got %d", calls.Load())
	}
}
