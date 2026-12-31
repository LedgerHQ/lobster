// SPDX-License-Identifier: Apache-2.0

// Local comparison harness. Only the proxy runs in the measured process.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

var (
	duration = flag.Duration("duration", 5*time.Second, "measurement per run")
	warmup   = flag.Duration("warmup", 5*time.Second, "warmup per scenario")
	runs     = flag.Int("runs", 3, "measurements per scenario")
	clients  = flag.Int("clients", 16, "concurrent clients")
	client   = &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 128}}
	results  = map[string]string{
		"eth_blockNumber": "0x1",
		"eth_call":        strings.Repeat("a", 24<<10),
		"eth_getLogs":     strings.Repeat("b", 1<<20),
	}
)

const topology = `
host = "127.0.0.1"
port = %d
adminHost = "127.0.0.1"
adminPort = %d
telemetry = "No"
log = "ERROR"
maxIncomingBatchSize = 100
[remote.backends]
full = { type = "HttpEndpoint", name = "full", uri = "%s" }
archive = { type = "HttpEndpoint", name = "archive", uri = "%s" }
[remote.backends.router]
type = "Switch"
name = "router"
routing = "Exact"
remotes = [{ name = "eth_getLogs", remote = "archive" }]
default = "full"
[remote.frontends]
"/" = { httpPath = "/", remote = "router" }
`

type call struct {
	ID     json.RawMessage `json:"id"`
	Method string          `json:"method"`
}

// Reject misrouted requests and echo actual IDs, including any proxy rewrites.
func mock(archive bool) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		body = bytes.TrimSpace(body)
		if err != nil || len(body) == 0 || r.Method != "POST" {
			w.WriteHeader(400)
			return
		}
		batch := body[0] == '['
		if !batch {
			body = append(append([]byte{'['}, body...), ']')
		}
		var calls []call
		if json.Unmarshal(body, &calls) != nil || len(calls) == 0 {
			w.WriteHeader(400)
			return
		}
		for _, c := range calls {
			if (c.Method == "eth_getLogs") != archive || results[c.Method] == "" || len(c.ID) == 0 {
				w.WriteHeader(422)
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		if batch {
			io.WriteString(w, "[")
		}
		for i, c := range calls {
			if i > 0 {
				io.WriteString(w, ",")
			}
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":"`, c.ID)
			io.WriteString(w, results[c.Method])
			io.WriteString(w, `"}`)
		}
		if batch {
			io.WriteString(w, "]")
		}
	}))
}

type scenario struct {
	name, request string
	methods       []string
	expected      []byte
}

func workload(name string, methods ...string) scenario {
	var calls []string
	for i, method := range methods {
		calls = append(calls, fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"%s","params":[]}`, i+1, method))
	}
	body := calls[0]
	if len(calls) > 1 {
		body = "[" + strings.Join(calls, ",") + "]"
	}
	return scenario{name: name, request: body, methods: methods}
}

func (s scenario) check(body []byte) error {
	var replies []struct {
		Version string `json:"jsonrpc"`
		ID      int    `json:"id"`
		Result  string `json:"result"`
		Error   any    `json:"error"`
	}
	if len(s.methods) == 1 {
		body = append(append([]byte{'['}, body...), ']')
	}
	if json.Unmarshal(body, &replies) != nil || len(replies) != len(s.methods) {
		return fmt.Errorf("%s: unexpected reply %.180s", s.name, body)
	}
	seen := make(map[int]bool)
	for _, v := range replies {
		if v.Version != "2.0" || v.Error != nil || seen[v.ID] || v.ID < 1 || v.ID > len(s.methods) ||
			v.Result != results[s.methods[v.ID-1]] {
			return fmt.Errorf("%s: invalid result for ID %d", s.name, v.ID)
		}
		seen[v.ID] = true
	}
	return nil
}

func (s scenario) send(url string, buf *bytes.Buffer) error {
	res, err := client.Post(url, "application/json", strings.NewReader(s.request))
	if err != nil {
		return err
	}
	defer res.Body.Close()
	buf.Reset()
	if _, err := buf.ReadFrom(res.Body); err != nil {
		return err
	}
	if res.StatusCode != 200 {
		return fmt.Errorf("%s: HTTP %d %.160s", s.name, res.StatusCode, buf.Bytes())
	}
	// Compare every byte against a validated reference. Batches may change order.
	if s.expected == nil || !bytes.Equal(buf.Bytes(), s.expected) {
		return s.check(buf.Bytes())
	}
	return nil
}

func load(url string, s scenario, d time.Duration) ([]time.Duration, time.Duration, error) {
	start := time.Now()
	end := start.Add(d)
	var mu sync.Mutex
	var samples []time.Duration
	var firstErr error
	var wg sync.WaitGroup
	for range *clients {
		wg.Go(func() {
			buf := bytes.NewBuffer(make([]byte, 0, len(s.expected)+1024))
			var local []time.Duration
			for time.Now().Before(end) {
				t := time.Now()
				if err := s.send(url, buf); err != nil {
					mu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					mu.Unlock()
					break
				}
				local = append(local, time.Since(t))
			}
			mu.Lock()
			samples = append(samples, local...)
			mu.Unlock()
		})
	}
	wg.Wait()
	return samples, time.Since(start), firstErr
}

// macOS ps: resident KiB and cumulative user + system CPU time (minutes:seconds).
func stats(pid int) (float64, float64, error) {
	data, err := exec.Command("ps", "-p", strconv.Itoa(pid), "-o", "rss=,time=").Output()
	if err != nil {
		return 0, 0, err
	}
	var kib float64
	var clock string
	if _, err := fmt.Sscan(string(data), &kib, &clock); err != nil {
		return 0, 0, err
	}
	var seconds float64
	for _, part := range strings.Split(clock, ":") {
		n, err := strconv.ParseFloat(part, 64)
		if err != nil {
			return 0, 0, err
		}
		seconds = 60*seconds + n
	}
	return kib / 1024, seconds, nil
}

func measure(pid int, url string, s scenario) error {
	var probe bytes.Buffer
	if err := s.send(url, &probe); err != nil {
		return err
	}
	s.expected = probe.Bytes()
	if _, _, err := load(url, s, *warmup); err != nil {
		return err
	}
	for run := 1; run <= *runs; run++ {
		_, before, err := stats(pid)
		if err != nil {
			return err
		}
		samples, elapsed, err := load(url, s, *duration)
		if err != nil {
			return err
		}
		rss, after, err := stats(pid)
		if err != nil {
			return err
		}
		if len(samples) == 0 {
			return fmt.Errorf("empty measurement")
		}
		slices.Sort(samples)
		n := float64(len(samples))
		percentile := func(p float64) float64 {
			return float64(samples[int(math.Ceil(n*p))-1]) / 1e6
		}
		fmt.Printf("%s,%d,%d,%.4f,%.1f,%.3f,%.3f,%.2f,%.1f\n",
			s.name, run, len(samples), elapsed.Seconds(), n/elapsed.Seconds(),
			percentile(.50), percentile(.99), (after-before)*1e6/n, rss)
	}
	return nil
}

func run() error {
	full, archive := mock(false), mock(true)
	defer full.Close()
	defer archive.Close()
	defer client.CloseIdleConnections()
	// Reserve distinct ephemeral ports until just before starting the proxy.
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return err
	}
	admin, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		listener.Close()
		return err
	}
	url := "http://" + listener.Addr().String() + "/"
	config := fmt.Sprintf(topology, listener.Addr().(*net.TCPAddr).Port,
		admin.Addr().(*net.TCPAddr).Port, full.URL, archive.URL)
	listener.Close()
	admin.Close()
	tmp, err := os.CreateTemp("", "lobster-*.toml")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	_, err = tmp.WriteString(config)
	if closeErr := tmp.Close(); closeErr != nil {
		return closeErr
	}
	if err != nil {
		return err
	}
	cmd := exec.Command(flag.Arg(0), append(flag.Args()[1:], tmp.Name())...)
	cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
	if err := cmd.Start(); err != nil {
		return err
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	defer func() {
		if cmd.Process.Kill() == nil {
			<-done
		}
	}()
	deadline := time.Now().Add(30 * time.Second)
	for {
		conn, err := net.DialTimeout("tcp4", listener.Addr().String(), time.Second)
		if err == nil {
			conn.Close()
			break
		}
		if time.Now().After(deadline) {
			return err
		}
		select {
		case err := <-done:
			return fmt.Errorf("proxy exited during startup: %v", err)
		case <-time.After(50 * time.Millisecond):
		}
	}
	const small = "eth_blockNumber"
	// Exercise the split path once, outside the timed homogeneous workloads.
	if err := workload("split", small, "eth_getLogs").send(url, new(bytes.Buffer)); err != nil {
		return err
	}
	fmt.Println("scenario,run,requests,seconds,req_per_s,p50_ms,p99_ms,cpu_us_per_req,rss_mib")
	for _, s := range []scenario{
		workload("small", small),
		workload("medium", "eth_call"),
		workload("large", "eth_getLogs"),
		workload("batch10", slices.Repeat([]string{small}, 10)...),
	} {
		if err := measure(cmd.Process.Pid, url, s); err != nil {
			return err
		}
	}
	return nil
}

func main() {
	flag.Parse()
	if flag.NArg() == 0 || *clients <= 0 || *runs <= 0 || *duration <= 0 || *warmup < 0 {
		log.Fatal("usage: go run bench.go [flags] -- PROXY [ARGS...]")
	}
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
