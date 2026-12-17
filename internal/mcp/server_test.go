package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AbrahamCete/digital-csic-cli/internal/csic"
)

func initLine(id string) string {
	return `{"jsonrpc":"2.0","id":` + id + `,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"test","version":"1.0"}}}` + "\n"
}

func newMCPTestServer(t *testing.T, slowDelay time.Duration) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if slowDelay > 0 && r.URL.Path == csic.PathOpenSearch && r.URL.Query().Get("query") == "slow" {
			select {
			case <-time.After(slowDelay):
			case <-r.Context().Done():
				return
			}
		}
		switch r.URL.Path {
		case csic.PathOpenSearch:
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><feed xmlns="http://www.w3.org/2005/Atom" xmlns:opensearch="http://a9.com/-/spec/opensearch/1.1/"><opensearch:totalResults>1</opensearch:totalResults><entry><title>MCP Search Hit</title><id>http://hdl.handle.net/10261/1399</id></entry></feed>`))
		case csic.PathSiteRSS:
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><rss version="2.0"><channel><item><title>MCP Recent</title><link>http://hdl.handle.net/10261/500</link></item></channel></rss>`))
		case csic.PathOAIPMH:
			q := r.URL.Query()
			switch q.Get("verb") {
			case "GetRecord":
				if q.Get("identifier") == "oai:digital.csic.es:10261/404" {
					_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><error code="idDoesNotExist">Missing</error></OAI-PMH>`))
					return
				}
				_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><GetRecord><record><header><identifier>oai:digital.csic.es:10261/1399</identifier></header><metadata><oai_dc:dc xmlns:oai_dc="http://www.openarchives.org/OAI/2.0/oai_dc/" xmlns:dc="http://purl.org/dc/elements/1.1/"><dc:title>MCP Record</dc:title><dc:rights>info:eu-repo/semantics/openAccess</dc:rights></oai_dc:dc></metadata></record></GetRecord></OAI-PMH>`))
			case "ListSets":
				if q.Get("resumptionToken") == "bad" {
					_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><error code="badResumptionToken">Bad token</error></OAI-PMH>`))
					return
				}
				_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><ListSets><set><setSpec>com_10261_1</setSpec><setName>CSIC Set</setName></set></ListSets></OAI-PMH>`))
			case "ListRecords":
				_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><ListRecords><record><header><identifier>oai:digital.csic.es:10261/1399</identifier></header><metadata><oai_dc:dc xmlns:oai_dc="http://www.openarchives.org/OAI/2.0/oai_dc/" xmlns:dc="http://purl.org/dc/elements/1.1/"><dc:title>MCP Harvest</dc:title></oai_dc:dc></metadata></record></ListRecords></OAI-PMH>`))
			}
		}
	}))
}

func parseResponses(t *testing.T, raw string) []rpcResponse {
	t.Helper()
	var res []rpcResponse
	for _, line := range strings.Split(strings.TrimSpace(raw), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var r rpcResponse
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatalf("invalid JSON-RPC response line %q: %v", line, err)
		}
		res = append(res, r)
	}
	return res
}

func TestMCPHandshakeToolsListAndAllFiveTools(t *testing.T) {
	srv := newMCPTestServer(t, 0)
	defer srv.Close()

	input := strings.Join([]string{
		initLine("1"),
		`{"jsonrpc":"2.0","id":2,"method":"ping"}` + "\n",
		`{"jsonrpc":"2.0","id":3,"method":"tools/list"}` + "\n",
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"csic_search","arguments":{"query":"water","limit":5}}}` + "\n",
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"csic_get_record","arguments":{"id":"10261/1399"}}}` + "\n",
		`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"csic_recent","arguments":{"limit":5}}}` + "\n",
		`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"csic_list_sets","arguments":{}}}` + "\n",
		`{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"csic_harvest_records","arguments":{"from":"2025-12-01","until":"2025-12-02"}}}` + "\n",
		`{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"csic_get_record","arguments":{"id":"10261/404"}}}` + "\n",
		`{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"csic_list_sets","arguments":{"resumption_token":"bad"}}}` + "\n",
	}, "")

	var out bytes.Buffer
	client := csic.NewClient(csic.WithBaseURL(srv.URL), csic.WithRetryDelay(0), csic.WithMinInterval(0))
	if err := ServeStdio(context.Background(), client, "v0.1.0", strings.NewReader(input), &out); err != nil {
		t.Fatalf("ServeStdio error: %v", err)
	}

	resps := parseResponses(t, out.String())
	if len(resps) != 10 {
		t.Fatalf("expected 10 responses, got %d:\n%s", len(resps), out.String())
	}

	byID := map[string]rpcResponse{}
	for _, r := range resps {
		byID[string(r.ID)] = r
	}

	// Check tools/list exact 5 read-only tools
	listRaw, _ := json.Marshal(byID["3"].Result)
	var listRes struct {
		Tools []toolDefinition `json:"tools"`
	}
	if err := json.Unmarshal(listRaw, &listRes); err != nil {
		t.Fatalf("unmarshal tools/list: %v", err)
	}
	if len(listRes.Tools) != 5 {
		t.Fatalf("expected 5 MCP tools, got %d", len(listRes.Tools))
	}
	for _, td := range listRes.Tools {
		if !td.Annotations.ReadOnlyHint || td.Annotations.DestructiveHint || !td.Annotations.IdempotentHint || !td.Annotations.OpenWorldHint {
			t.Fatalf("tool %s has wrong read-only annotations: %+v", td.Name, td.Annotations)
		}
	}

	// Check all 5 tool calls succeeded (ids 4..8)
	for _, id := range []string{"4", "5", "6", "7", "8"} {
		r := byID[id]
		if r.Error != nil {
			t.Fatalf("id %s returned RPC error: %+v", id, r.Error)
		}
		b, _ := json.Marshal(r.Result)
		var tc toolCallResult
		_ = json.Unmarshal(b, &tc)
		if tc.IsError || len(tc.Content) != 1 {
			t.Fatalf("id %s unexpected tool result: %+v", id, tc)
		}
	}

	// Check OAI-PMH not_found (id 9) and badResumptionToken (id 10) set isError=true
	for _, tcCase := range []struct {
		id       string
		wantCode string
	}{
		{"9", "not_found"},
		{"10", "invalid_arguments"},
	} {
		b, _ := json.Marshal(byID[tcCase.id].Result)
		var tc toolCallResult
		_ = json.Unmarshal(b, &tc)
		if !tc.IsError || !strings.Contains(tc.Content[0].Text, tcCase.wantCode) {
			t.Fatalf("id %s expected isError=true with %q, got %+v", tcCase.id, tcCase.wantCode, tc)
		}
	}
}

func TestMCPHardeningDuplicateKeysSurrogatesAndValidation(t *testing.T) {
	srv := newMCPTestServer(t, 0)
	defer srv.Close()

	input := strings.Join([]string{
		initLine("1"),
		// Duplicate key inside nested params
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"csic_search","arguments":{"query":"a","query":"b"}}}` + "\n",
		// Unpaired UTF-16 surrogate
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"csic_search","arguments":{"query":"\ud800"}}}` + "\n",
		// Exclusive resumption_token combined with set
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"csic_harvest_records","arguments":{"resumption_token":"abc","set":"com_10261_1"}}}` + "\n",
		// Fractional integer limit
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"csic_search","arguments":{"query":"water","limit":2.5}}}` + "\n",
		// Unknown argument
		`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"csic_recent","arguments":{"bogus":true}}}` + "\n",
	}, "")

	var out bytes.Buffer
	client := csic.NewClient(csic.WithBaseURL(srv.URL), csic.WithRetryDelay(0), csic.WithMinInterval(0))
	if err := ServeStdio(context.Background(), client, "v0.1.0", strings.NewReader(input), &out); err != nil {
		t.Fatalf("ServeStdio error: %v", err)
	}
	resps := parseResponses(t, out.String())
	if len(resps) != 6 {
		t.Fatalf("expected 6 responses, got %d", len(resps))
	}
	for _, r := range resps[1:] {
		if r.Error == nil || r.Error.Code != -32602 {
			t.Fatalf("expected -32602 for id=%s, got %+v", string(r.ID), r)
		}
	}
}

func TestMCPInflightIDCollisionTimeoutAndCancellation(t *testing.T) {
	srv := newMCPTestServer(t, 400*time.Millisecond)
	defer srv.Close()

	pr, pw := io.Pipe()
	var out bytes.Buffer
	var outMu sync.Mutex
	safeOut := &lockedWriter{w: &out, mu: &outMu}

	client := csic.NewClient(csic.WithBaseURL(srv.URL), csic.WithRetryDelay(0), csic.WithMinInterval(0))
	done := make(chan error, 1)
	go func() {
		done <- serveStdio(context.Background(), client, "v0.1.0", pr, safeOut, serveOptions{
			toolTimeout:          120 * time.Millisecond,
			eofDrainTimeout:      1 * time.Second,
			writeShutdownTimeout: 100 * time.Millisecond,
		})
	}()

	// 1. Initialize
	_, _ = io.WriteString(pw, initLine("1"))
	// 2. Slow call id=10 -> will hit timeout (120ms < 400ms) and emit timeout isError=true
	_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"csic_search","arguments":{"query":"slow"}}}`+"\n")
	// 3. Immediate duplicate in-flight id=10.0 (same canonical int 10!) -> must be rejected with -32600
	time.Sleep(15 * time.Millisecond)
	_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","id":10.0,"method":"ping"}`+"\n")
	// 4. Slow call id=20 + immediate notifications/cancelled -> must suppress reply completely
	_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","id":20,"method":"tools/call","params":{"name":"csic_search","arguments":{"query":"slow"}}}`+"\n")
	time.Sleep(15 * time.Millisecond)
	_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":20}}`+"\n")

	time.Sleep(250 * time.Millisecond)
	_ = pw.Close()
	if err := <-done; err != nil {
		t.Fatalf("serveStdio error: %v", err)
	}

	outMu.Lock()
	raw := out.String()
	outMu.Unlock()

	resps := parseResponses(t, raw)
	var sawDup, sawTimeout, sawCanceled bool
	for _, r := range resps {
		switch string(r.ID) {
		case "10.0":
			if r.Error != nil && r.Error.Code == -32600 && strings.Contains(r.Error.Message, "duplicate in-flight") {
				sawDup = true
			}
		case "10":
			b, _ := json.Marshal(r.Result)
			var tc toolCallResult
			if err := json.Unmarshal(b, &tc); err == nil && tc.IsError && len(tc.Content) == 1 && strings.Contains(tc.Content[0].Text, `"timeout"`) {
				sawTimeout = true
			}
		case "20":
			sawCanceled = true
		}
	}
	if !sawDup {
		t.Fatalf("expected duplicate in-flight ID rejection for 10.0, got:\n%s", raw)
	}
	if !sawTimeout {
		t.Fatalf("expected explicit timeout isError=true for id 10, got:\n%s", raw)
	}
	if sawCanceled {
		t.Fatalf("expected canceled id 20 reply to be suppressed, got:\n%s", raw)
	}
}

type lockedWriter struct {
	w  io.Writer
	mu *sync.Mutex
}

func (l *lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}
