package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/AbrahamCete/digital-csic-cli/internal/csic"
)

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) {
	return 0, errors.New("broken pipe")
}

func newTestServer(t *testing.T) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case csic.PathOpenSearch:
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>
<feed xmlns="http://www.w3.org/2005/Atom" xmlns:dc="http://purl.org/dc/elements/1.1/" xmlns:opensearch="http://a9.com/-/spec/opensearch/1.1/">
  <opensearch:totalResults>42</opensearch:totalResults>
  <entry>
    <title>Water` + "\u009b31m" + ` Study` + "\u202e" + `</title>
    <link href="http://hdl.handle.net/10261/1399" rel="alternate"/>
    <id>http://hdl.handle.net/10261/1399</id>
    <published>2024-01-02T00:00:00Z</published>
  </entry>
</feed>`))
		case csic.PathSiteRSS:
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>
<rss xmlns:dc="http://purl.org/dc/elements/1.1/" version="2.0"><channel>
  <item><title>Recent Item</title><link>http://hdl.handle.net/10261/900</link><dc:date>2026-12-17T10:00:00Z</dc:date></item>
</channel></rss>`))
		case csic.PathOAIPMH:
			q := r.URL.Query()
			switch q.Get("verb") {
			case "GetRecord":
				if q.Get("identifier") == "oai:digital.csic.es:10261/404" {
					_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><error code="idDoesNotExist">Not found</error></OAI-PMH>`))
					return
				}
				_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>
<OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/">
  <GetRecord><record>
    <header><identifier>oai:digital.csic.es:10261/1399</identifier><datestamp>2024-05-01T00:00:00Z</datestamp><setSpec>com_10261_25</setSpec></header>
    <metadata><oai_dc:dc xmlns:oai_dc="http://www.openarchives.org/OAI/2.0/oai_dc/" xmlns:dc="http://purl.org/dc/elements/1.1/">
      <dc:title>Sargasso Sea</dc:title><dc:identifier>10.1186/1471-2105-7-213</dc:identifier><dc:rights>info:eu-repo/semantics/openAccess</dc:rights>
    </oai_dc:dc></metadata>
  </record></GetRecord>
</OAI-PMH>`))
			case "ListSets":
				if q.Get("resumptionToken") == "expired" {
					_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><error code="badResumptionToken">Expired</error></OAI-PMH>`))
					return
				}
				_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>
<OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/">
  <ListSets><set><setSpec>com_10261_25</setSpec><setName>CNB</setName></set><resumptionToken completeListSize="10" cursor="0">////100</resumptionToken></ListSets>
</OAI-PMH>`))
			case "ListRecords":
				_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>
<OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/">
  <ListRecords><record>
    <header><identifier>oai:digital.csic.es:10261/1399</identifier><datestamp>2025-12-01T00:00:00Z</datestamp></header>
    <metadata><oai_dc:dc xmlns:oai_dc="http://www.openarchives.org/OAI/2.0/oai_dc/" xmlns:dc="http://purl.org/dc/elements/1.1/"><dc:title>Harvested</dc:title></oai_dc:dc></metadata>
  </record></ListRecords>
</OAI-PMH>`))
			}
		default:
			http.NotFound(w, r)
		}
	}))
}

func TestCLICommandsAndExitCodes(t *testing.T) {
	srv := newTestServer(t)
	defer srv.Close()

	run := func(args ...string) (int, string, string) {
		var out, errBuf bytes.Buffer
		app := &App{
			Version: "v0.1.0",
			Client:  csic.NewClient(csic.WithBaseURL(srv.URL), csic.WithRetryDelay(0), csic.WithMinInterval(0)),
			Stdout:  &out,
			Stderr:  &errBuf,
		}
		code := app.Run(context.Background(), args)
		return code, out.String(), errBuf.String()
	}

	t.Run("search JSON and human ANSI/BiDi sanitization", func(t *testing.T) {
		code, out, errOut := run("search", "water", "--limit", "5")
		if code != ExitOK || errOut != "" {
			t.Fatalf("exit=%d stderr=%q", code, errOut)
		}
		var parsed csic.SearchResult
		if err := json.Unmarshal([]byte(out), &parsed); err != nil {
			t.Fatalf("invalid JSON: %v\n%s", err, out)
		}
		if strings.Contains(out, "\u202e") {
			t.Fatalf("JSON output failed to escape BiDi control char")
		}
		if parsed.Returned != 1 || parsed.TotalResults == nil || *parsed.TotalResults != 42 {
			t.Fatalf("unexpected search result: %+v", parsed)
		}

		code, out, _ = run("search", "water", "--human")
		if code != ExitOK {
			t.Fatalf("human exit=%d", code)
		}
		if strings.Contains(out, "\u009b") || strings.Contains(out, "\u202e") {
			t.Fatalf("human output contained unsanitized C1/BiDi: %q", out)
		}
		if !strings.Contains(out, "Water31m Study") {
			t.Fatalf("expected sanitized title in human output: %q", out)
		}
	})

	t.Run("record success, human, and exit 3 not_found", func(t *testing.T) {
		code, out, _ := run("record", "10261/1399")
		if code != ExitOK || !strings.Contains(out, `"10.1186/1471-2105-7-213"`) {
			t.Fatalf("code=%d out=%s", code, out)
		}
		code, out, _ = run("record", "10261/1399", "--human")
		if code != ExitOK || !strings.Contains(out, "Open Access: yes") {
			t.Fatalf("human record failed: code=%d out=%s", code, out)
		}
		code, _, errOut := run("record", "10261/404")
		if code != ExitNotFound || !strings.Contains(errOut, `"not_found"`) {
			t.Fatalf("expected exit 3 not_found, got code=%d stderr=%s", code, errOut)
		}
	})

	t.Run("recent, sets, harvest, badResumptionToken exit 2", func(t *testing.T) {
		code, out, _ := run("recent", "--human")
		if code != ExitOK || !strings.Contains(out, "Recent Item") {
			t.Fatalf("recent failed: code=%d out=%s", code, out)
		}
		code, out, _ = run("sets", "--human")
		if code != ExitOK || !strings.Contains(out, "////100") {
			t.Fatalf("sets failed: code=%d out=%s", code, out)
		}
		code, _, errOut := run("sets", "--resumption-token", "expired")
		if code != ExitUsage || !strings.Contains(errOut, `"invalid_arguments"`) {
			t.Fatalf("expected exit 2 on badResumptionToken, got code=%d stderr=%s", code, errOut)
		}
		code, out, _ = run("harvest", "--from", "2025-12-01", "--until", "2025-12-02", "--human")
		if code != ExitOK || !strings.Contains(out, "Harvested") {
			t.Fatalf("harvest failed: code=%d out=%s", code, out)
		}
		// Exclusive resumption-token pre-I/O rejection
		code, _, _ = run("harvest", "--resumption-token", "tok", "--set", "com_10261_25")
		if code != ExitUsage {
			t.Fatalf("expected exit 2 combining resumption-token and set, got %d", code)
		}
	})

	t.Run("version, help, and strict flag validation", func(t *testing.T) {
		code, out, _ := run("version")
		if code != ExitOK || !strings.Contains(out, `"v0.1.0"`) {
			t.Fatalf("version JSON failed: code=%d out=%s", code, out)
		}
		code, out, _ = run("version", "--human")
		if code != ExitOK || !strings.Contains(out, "digital-csic-cli v0.1.0") {
			t.Fatalf("version human failed: code=%d out=%s", code, out)
		}
		code, out, _ = run("help", "harvest")
		if code != ExitOK || !strings.Contains(out, "Usage: digital-csic harvest") {
			t.Fatalf("help harvest failed: code=%d out=%s", code, out)
		}
		code, _, _ = run("help", "nonexistent")
		if code != ExitUsage {
			t.Fatalf("expected exit 2 for invalid help topic, got %d", code)
		}
		code, _, _ = run("search", "--start", "0", "water")
		if code != ExitUsage {
			t.Fatalf("expected exit 2 for --start 0, got %d", code)
		}
		code, _, _ = run("search", "--limit", "010", "water")
		if code != ExitUsage {
			t.Fatalf("expected exit 2 for leading-zero octal --limit 010, got %d", code)
		}
		code, _, _ = run("search", "--", "-leading-dash")
		if code != ExitOK {
			t.Fatalf("expected exit 0 with -- separator, got %d", code)
		}
		code, _, _ = run("unknowncmd")
		if code != ExitUsage {
			t.Fatalf("expected exit 2 for unknown command, got %d", code)
		}
	})

	t.Run("stdout write error propagates exit 1", func(t *testing.T) {
		var errBuf bytes.Buffer
		app := &App{
			Version: "v0.1.0",
			Client:  csic.NewClient(csic.WithBaseURL(srv.URL), csic.WithRetryDelay(0), csic.WithMinInterval(0)),
			Stdout:  failingWriter{},
			Stderr:  &errBuf,
		}
		if code := app.Run(context.Background(), []string{"version"}); code != ExitUpstream {
			t.Fatalf("expected exit 1 on stdout write failure, got %d", code)
		}
	})

	t.Run("sanitizeText strips ANSI CSI/OSC/ESC, C1, and BiDi controls", func(t *testing.T) {
		raw := "Hello\x1b[31mRed\x1b[0m\x1b]0;Title\x07\u009bWorld\u202e!"
		got := sanitizeText(raw)
		if got != "HelloRedWorld!" {
			t.Fatalf("sanitizeText(%q) = %q, want %q", raw, got, "HelloRedWorld!")
		}
	})
}
