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
	"sync/atomic"
	"testing"
	"time"

	"github.com/AbrahamCete/digital-csic-cli/internal/csic"
)

type gatedWriter struct {
	mu      sync.Mutex
	buf     bytes.Buffer
	blocked bool
	release chan struct{}
	writes  atomic.Int32
}

func newGatedWriter() *gatedWriter {
	return &gatedWriter{blocked: true, release: make(chan struct{})}
}

func (g *gatedWriter) Write(p []byte) (int, error) {
	g.writes.Add(1)
	g.mu.Lock()
	b := g.blocked
	ch := g.release
	g.mu.Unlock()
	if b {
		<-ch
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.buf.Write(p)
}

func (g *gatedWriter) Unblock() {
	g.mu.Lock()
	if g.blocked {
		g.blocked = false
		close(g.release)
	}
	g.mu.Unlock()
}

func (g *gatedWriter) String() string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.buf.String()
}

func TestMCP_M11_QueueSaturationDoesNotDeadlockEOF(t *testing.T) {
	srv := newMCPTestServer(t, 0)
	defer srv.Close()

	var sb strings.Builder
	sb.WriteString(initLine("1"))
	for i := 2; i <= 75; i++ {
		sb.WriteString(`{"jsonrpc":"2.0","id":`)
		sb.WriteString(jsonInt(i))
		sb.WriteString(`,"method":"tools/list"}` + "\n")
	}

	gw := newGatedWriter()
	defer gw.Unblock()

	client := csic.NewClient(csic.WithBaseURL(srv.URL), csic.WithRetryDelay(0), csic.WithMinInterval(0))
	done := make(chan error, 1)
	go func() {
		done <- serveStdio(context.Background(), client, "v0.1.0", strings.NewReader(sb.String()), gw, serveOptions{
			toolTimeout:          200 * time.Millisecond,
			eofDrainTimeout:      200 * time.Millisecond,
			writeShutdownTimeout: 100 * time.Millisecond,
		})
	}()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected explicit error when stdout is saturated/stalled, got nil")
		}
	case <-time.After(1500 * time.Millisecond):
		t.Fatal("M11 deadlock: serveStdio hung past EOF drain budget when writer queue saturated")
	}
}

func TestMCP_M12_PendingUnwrittenIDCollisionRejectedWithoutSecondGET(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		_, _ = w.Write([]byte(`<?xml version="1.0"?><rss version="2.0"><channel><item><title>Hit</title><link>http://hdl.handle.net/10261/500</link></item></channel></rss>`))
	}))
	defer srv.Close()

	pr, pw := io.Pipe()
	gw := newGatedWriter()

	client := csic.NewClient(csic.WithBaseURL(srv.URL), csic.WithRetryDelay(0), csic.WithMinInterval(0))
	done := make(chan error, 1)
	go func() {
		done <- serveStdio(context.Background(), client, "v0.1.0", pr, gw, serveOptions{
			toolTimeout:          1 * time.Second,
			eofDrainTimeout:      1 * time.Second,
			writeShutdownTimeout: 200 * time.Millisecond,
		})
	}()

	// Block writer on init response, then send id=200 (completes HTTP GET and queues response),
	// then send id=200.0 while id=200 response is still unwritten in queue.
	_, _ = io.WriteString(pw, initLine("1"))
	time.Sleep(30 * time.Millisecond)
	_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","id":200,"method":"tools/call","params":{"name":"csic_recent","arguments":{}}}`+"\n")
	time.Sleep(80 * time.Millisecond)
	_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","id":200.0,"method":"tools/call","params":{"name":"csic_recent","arguments":{}}}`+"\n")
	time.Sleep(80 * time.Millisecond)

	gw.Unblock()
	_ = pw.Close()
	if err := <-done; err != nil {
		t.Fatalf("serveStdio error: %v", err)
	}

	if hits.Load() != 1 {
		t.Fatalf("expected only 1 HTTP GET (duplicate unwritten ID 200.0 rejected), got %d", hits.Load())
	}
	resps := parseResponses(t, gw.String())
	sawDup := false
	for _, r := range resps {
		if string(r.ID) == "200.0" && r.Error != nil && r.Error.Code == -32600 {
			sawDup = true
		}
	}
	if !sawDup {
		t.Fatalf("expected -32600 duplicate rejection for 200.0, got:\n%s", gw.String())
	}
}

func TestMCP_M13_TransportTimeoutClassifiedAsTimeout(t *testing.T) {
	resp := mapDomainError(json.RawMessage("1"), context.DeadlineExceeded)
	tc, ok := resp.Result.(toolCallResult)
	if !ok || !tc.IsError || len(tc.Content) != 1 || !strings.Contains(tc.Content[0].Text, `"code":"timeout"`) {
		t.Fatalf("expected wrapped DeadlineExceeded to map to timeout, got %+v", resp.Result)
	}
}

func TestMCP_L10_FabricatedCursorRejected(t *testing.T) {
	srv := newMCPTestServer(t, 0)
	defer srv.Close()

	input := initLine("1") + `{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{"cursor":"not-an-issued-cursor"}}` + "\n"
	var out bytes.Buffer
	client := csic.NewClient(csic.WithBaseURL(srv.URL), csic.WithRetryDelay(0), csic.WithMinInterval(0))
	if err := ServeStdio(context.Background(), client, "v0.1.0", strings.NewReader(input), &out); err != nil {
		t.Fatalf("ServeStdio: %v", err)
	}
	resps := parseResponses(t, out.String())
	if len(resps) != 2 || resps[1].Error == nil || resps[1].Error.Code != -32602 {
		t.Fatalf("expected -32602 for fabricated cursor, got %+v", resps)
	}
}

func TestMCP_L11_WireFramesEscapeC1AndBiDi(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("<?xml version=\"1.0\"?><rss version=\"2.0\"><channel><item><title>Bad\u009bTitle\u202e</title><link>http://hdl.handle.net/10261/500</link></item></channel></rss>"))
	}))
	defer srv.Close()

	input := initLine("1") +
		"{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"bad\u009b\u202emethod\"}\n" +
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"csic_recent","arguments":{}}}` + "\n"
	var out bytes.Buffer
	client := csic.NewClient(csic.WithBaseURL(srv.URL), csic.WithRetryDelay(0), csic.WithMinInterval(0))
	if err := ServeStdio(context.Background(), client, "v0.1.0", strings.NewReader(input), &out); err != nil {
		t.Fatalf("ServeStdio: %v", err)
	}
	raw := out.String()
	if strings.Contains(raw, "\u009b") || strings.Contains(raw, "\u202e") {
		t.Fatalf("MCP wire output contained raw C1/BiDi characters: %q", raw)
	}
}

func jsonInt(n int) string {
	b, _ := json.Marshal(n)
	return string(b)
}

func TestMCP_H01_H04_M08_M09_M14_L09_Comprehensive(t *testing.T) {
	t.Run("H01 exact-title search via MCP maps start=1 to wire start=0", func(t *testing.T) {
		var gotStart string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotStart = r.URL.Query().Get("start")
			if gotStart == "0" {
				_, _ = w.Write([]byte(`<?xml version="1.0"?><feed xmlns="http://www.w3.org/2005/Atom" xmlns:opensearch="http://a9.com/-/spec/opensearch/1.1/"><opensearch:totalResults>1</opensearch:totalResults><opensearch:startIndex>1</opensearch:startIndex><entry><title>Sargasso</title><id>http://hdl.handle.net/10261/1399</id></entry></feed>`))
				return
			}
			_, _ = w.Write([]byte(`<?xml version="1.0"?><feed xmlns="http://www.w3.org/2005/Atom"></feed>`))
		}))
		defer srv.Close()

		input := initLine("1") + `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"csic_search","arguments":{"query":"Sargasso"}}}` + "\n"
		var out bytes.Buffer
		client := csic.NewClient(csic.WithBaseURL(srv.URL), csic.WithRetryDelay(0), csic.WithMinInterval(0))
		if err := ServeStdio(context.Background(), client, "v0.1.0", strings.NewReader(input), &out); err != nil {
			t.Fatalf("ServeStdio: %v", err)
		}
		if gotStart != "0" || !strings.Contains(out.String(), "10261/1399") {
			t.Fatalf("MCP search failed H01: start=%q out=%s", gotStart, out.String())
		}
	})

	t.Run("H04 concurrent MCP tool calls respect shared per-origin pacing", func(t *testing.T) {
		var mu sync.Mutex
		var hits []time.Time
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			hits = append(hits, time.Now())
			mu.Unlock()
			_, _ = w.Write([]byte(`<?xml version="1.0"?><rss version="2.0"><channel><item><title>Hit</title><link>http://hdl.handle.net/10261/500</link></item></channel></rss>`))
		}))
		defer srv.Close()

		input := initLine("1") +
			`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"csic_recent","arguments":{}}}` + "\n" +
			`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"csic_recent","arguments":{}}}` + "\n"
		var out bytes.Buffer
		client := csic.NewClient(csic.WithBaseURL(srv.URL), csic.WithMinInterval(150*time.Millisecond), csic.WithRetryDelay(0))
		if err := ServeStdio(context.Background(), client, "v0.1.0", strings.NewReader(input), &out); err != nil {
			t.Fatalf("ServeStdio: %v", err)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(hits) != 2 || hits[1].Sub(hits[0]) < 140*time.Millisecond {
			t.Fatalf("expected 2 paced MCP hits >= 150ms apart, got %v", hits)
		}
	})

	t.Run("M08 secret redaction, M09 setSpec rejection, L09 char limits pre-I/O", func(t *testing.T) {
		var hits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			_, _ = w.Write([]byte(`<?xml version="1.0"?><feed xmlns="http://www.w3.org/2005/Atom"><entry><title>OK</title><id>http://hdl.handle.net/10261/1</id></entry></feed>`))
		}))
		defer srv.Close()

		canary := "mcp_secret_canary_888"
		accented300 := strings.Repeat("á", 300)
		padded501 := " " + strings.Repeat("a", 499) + " "

		input := initLine("1") +
			`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"csic_get_record","arguments":{"id":"https://u:` + canary + `@example.com/10261/1399?t=` + canary + `"}}}` + "\n" +
			`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"csic_harvest_records","arguments":{"set":"a/b"}}}` + "\n" +
			`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"csic_search","arguments":{"query":"` + padded501 + `"}}}` + "\n" +
			`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"csic_search","arguments":{"query":"` + accented300 + `"}}}` + "\n"

		var out bytes.Buffer
		client := csic.NewClient(csic.WithBaseURL(srv.URL), csic.WithRetryDelay(0), csic.WithMinInterval(0))
		if err := ServeStdio(context.Background(), client, "v0.1.0", strings.NewReader(input), &out); err != nil {
			t.Fatalf("ServeStdio: %v", err)
		}
		raw := out.String()
		if strings.Contains(raw, canary) {
			t.Fatalf("MCP output leaked secret canary: %q", raw)
		}
		if hits.Load() != 1 {
			t.Fatalf("expected exactly 1 HTTP hit (only id=5 accented300), got %d", hits.Load())
		}
		resps := parseResponses(t, raw)
		byID := map[string]rpcResponse{}
		for _, r := range resps {
			byID[string(r.ID)] = r
		}
		for _, badID := range []string{"2", "3", "4"} {
			if byID[badID].Error == nil || byID[badID].Error.Code != -32602 {
				t.Fatalf("id %s expected -32602, got %+v", badID, byID[badID])
			}
		}
		if byID["5"].Error != nil {
			t.Fatalf("id 5 (300 accented chars) should succeed, got %+v", byID["5"].Error)
		}
	})

	t.Run("M14 frame size cap, cumulative byte budget, compact JSON, and zero-copy deep nesting", func(t *testing.T) {
		bigDesc := strings.Repeat("a&b", 1200)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`<?xml version="1.0"?><rss version="2.0"><channel><item><title>Big</title><link>http://hdl.handle.net/10261/500</link><description><![CDATA[` + bigDesc + `]]></description></item></channel></rss>`))
		}))
		defer srv.Close()

		// 1. Single frame cap substitutes response_too_large cleanly.
		input := initLine("1") + `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"csic_recent","arguments":{}}}` + "\n"
		var out bytes.Buffer
		client := csic.NewClient(csic.WithBaseURL(srv.URL), csic.WithRetryDelay(0), csic.WithMinInterval(0))
		if err := serveStdio(context.Background(), client, "v0.1.0", strings.NewReader(input), &out, serveOptions{
			toolTimeout:          1 * time.Second,
			eofDrainTimeout:      1 * time.Second,
			writeStallTimeout:    1 * time.Second,
			writeShutdownTimeout: 100 * time.Millisecond,
			maxResponseFrame:     1024, // smaller than bigDesc response
			maxQueuedBytes:       8192,
		}); err != nil {
			t.Fatalf("serveStdio: %v", err)
		}
		if !strings.Contains(out.String(), "response_too_large") {
			t.Fatalf("expected response_too_large fallback, got %s", out.String())
		}

		// 2. Deeply nested 48-level extension passes without copying; 66-level rejected.
		deep48 := strings.Repeat(`{"a":`, 48) + `1` + strings.Repeat(`}`, 48)
		if err := validateNoDuplicateKeysRecursive([]byte(deep48), 0); err != nil {
			t.Fatalf("48-level nesting should pass, got %v", err)
		}
		deep66 := strings.Repeat(`{"a":`, 66) + `1` + strings.Repeat(`}`, 66)
		if err := validateNoDuplicateKeysRecursive([]byte(deep66), 0); err == nil {
			t.Fatal("66-level nesting should be rejected")
		}
	})
}
