// SPDX-License-Identifier: Apache-2.0
package main

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestProbeRejectsInvalidReplies(t *testing.T) {
	const a = `{"jsonrpc":"2.0","id":1,"result":"0x1"}`
	const b = `{"jsonrpc":"2.0","id":2,"result":"0x1"}`
	s := workload("batch", "eth_blockNumber", "eth_blockNumber")
	for _, body := range []string{"", "[]", "[" + a + "]", "[" + a + "," + a + "]", "[" + a + "," + strings.Replace(b, "0x1", "0x2", 1) + "]"} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			io.WriteString(w, body)
		}))
		err := s.send(server.URL, new(bytes.Buffer))
		server.Close()
		if err == nil {
			t.Errorf("accepted invalid response %q", body)
		}
	}
	if err := s.check([]byte("[" + b + "," + a + "]")); err != nil {
		t.Fatal(err)
	}
}

func TestArchiveRejectsWrongMethod(t *testing.T) {
	server := mock(true)
	defer server.Close()
	s := workload("small", "eth_blockNumber")
	if err := s.send(server.URL, new(bytes.Buffer)); err == nil || !strings.Contains(err.Error(), "HTTP 422") {
		t.Fatalf("expected HTTP 422, got %v", err)
	}
}
