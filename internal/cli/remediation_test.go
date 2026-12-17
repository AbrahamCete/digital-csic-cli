package cli

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AbrahamCete/digital-csic-cli/internal/csic"
)

type blockingWriter struct {
	unblock chan struct{}
}

func (b *blockingWriter) Write(p []byte) (int, error) {
	<-b.unblock
	return len(p), nil
}

func TestCLI_L07_RepeatedScalarFlagRejectedPreIO(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	run := func(args ...string) (int, string) {
		var out, errBuf bytes.Buffer
		app := &App{
			Version: "v0.1.0",
			Client:  csic.NewClient(csic.WithBaseURL(srv.URL), csic.WithRetryDelay(0)),
			Stdout:  &out,
			Stderr:  &errBuf,
		}
		return app.Run(context.Background(), args), errBuf.String()
	}

	if code, _ := run("search", "--limit=bogus", "--limit=2", "water"); code != ExitUsage {
		t.Fatalf("expected exit 2 for repeated --limit, got %d", code)
	}
	if code, _ := run("record", "--format=bad", "--format=oai_dc", "10261/1399"); code != ExitUsage {
		t.Fatalf("expected exit 2 for repeated --format, got %d", code)
	}
	if hits.Load() != 0 {
		t.Fatalf("expected 0 HTTP hits on repeated scalar flags, got %d", hits.Load())
	}
}

func TestCLI_L08_InvalidUTF8RejectedPreIO(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	var out, errBuf bytes.Buffer
	app := &App{
		Version: "v0.1.0",
		Client:  csic.NewClient(csic.WithBaseURL(srv.URL), csic.WithRetryDelay(0)),
		Stdout:  &out,
		Stderr:  &errBuf,
	}
	code := app.Run(context.Background(), []string{"search", string([]byte{'q', 0xff})})
	if code != ExitUsage {
		t.Fatalf("expected exit 2 for invalid UTF-8 query, got %d (stderr=%s)", code, errBuf.String())
	}
	if hits.Load() != 0 {
		t.Fatalf("expected 0 HTTP hits for invalid UTF-8, got %d", hits.Load())
	}
}

func TestCLI_M10_FullStderrPipeRespectsContextCancel(t *testing.T) {
	bw := &blockingWriter{unblock: make(chan struct{})}
	defer close(bw.unblock)

	ctx, cancel := context.WithCancel(context.Background())
	var out bytes.Buffer
	app := &App{
		Version: "v0.1.0",
		Stdout:  &out,
		Stderr:  bw,
	}

	done := make(chan int, 1)
	go func() {
		done <- app.Run(ctx, []string{"unknowncmd"})
	}()

	time.Sleep(50 * time.Millisecond)
	cancel()

	select {
	case code := <-done:
		if code != ExitUsage {
			t.Fatalf("expected ExitUsage, got %d", code)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("CLI writeError hung when stderr pipe was blocked and context canceled")
	}
}

func TestCLI_M08_SecretCanaryNotDisclosedInErrors(t *testing.T) {
	canary := "cli_secret_canary_777"
	for _, human := range []bool{false, true} {
		var out, errBuf bytes.Buffer
		app := &App{Version: "v0.1.0", Stdout: &out, Stderr: &errBuf}
		args := []string{"record", "https://user:" + canary + "@example.com/10261/1399?k=" + canary}
		if human {
			args = append(args, "--human")
		}
		code := app.Run(context.Background(), args)
		if code != ExitUsage {
			t.Fatalf("expected ExitUsage, got %d", code)
		}
		if strings.Contains(errBuf.String(), canary) {
			t.Fatalf("human=%v stderr leaked secret canary: %q", human, errBuf.String())
		}
	}
}

func TestCLI_H01_M09_ExactTitleAndInvalidSetPreIO(t *testing.T) {
	var hits atomic.Int32
	var gotStart string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.URL.Path == csic.PathOpenSearch {
			gotStart = r.URL.Query().Get("start")
			if gotStart == "0" {
				_, _ = w.Write([]byte(`<?xml version="1.0"?><feed xmlns="http://www.w3.org/2005/Atom" xmlns:opensearch="http://a9.com/-/spec/opensearch/1.1/"><opensearch:totalResults>1</opensearch:totalResults><opensearch:startIndex>1</opensearch:startIndex><entry><title>An analysis of the Sargasso Sea resource</title><id>http://hdl.handle.net/10261/1399</id></entry></feed>`))
				return
			}
			_, _ = w.Write([]byte(`<?xml version="1.0"?><feed xmlns="http://www.w3.org/2005/Atom"></feed>`))
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	run := func(args ...string) (int, string, string) {
		var out, errBuf bytes.Buffer
		app := &App{
			Version: "v0.1.0",
			Client:  csic.NewClient(csic.WithBaseURL(srv.URL), csic.WithRetryDelay(0), csic.WithMinInterval(0)),
			Stdout:  &out,
			Stderr:  &errBuf,
		}
		return app.Run(context.Background(), args), out.String(), errBuf.String()
	}

	// M09: invalid setSpecs must fail pre-I/O with exit 2 and 0 HTTP GETs
	for _, bad := range []string{"a/b", "a::b", "a=b", "a%26b"} {
		code, _, _ := run("harvest", "--set", bad)
		if code != ExitUsage {
			t.Fatalf("set %q: expected exit 2, got %d", bad, code)
		}
	}
	if hits.Load() != 0 {
		t.Fatalf("invalid setSpecs sent %d HTTP GET(s)", hits.Load())
	}

	// H01: default search sends wire start=0 and returns 10261/1399
	code, out, errOut := run("search", `"An analysis of the Sargasso Sea resource"`)
	if code != ExitOK || errOut != "" || gotStart != "0" || !strings.Contains(out, `"10261/1399"`) || !strings.Contains(out, `"wire_start": 0`) {
		t.Fatalf("CLI exact search failed: code=%d start=%q out=%s err=%s", code, gotStart, out, errOut)
	}
}
