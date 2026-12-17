package csic

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestH01_OpenSearchDefaultStartAndPaging(t *testing.T) {
	t.Run("exact title query maps logical start=1 to wire start=0 and returns first hit", func(t *testing.T) {
		var gotStart string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotStart = r.URL.Query().Get("start")
			// Simulate Digital.CSIC live behavior: start=0 or omitted returns 10261/1399, start=1 returns empty.
			if gotStart == "" || gotStart == "0" {
				_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>
<feed xmlns="http://www.w3.org/2005/Atom" xmlns:opensearch="http://a9.com/-/spec/opensearch/1.1/">
  <opensearch:totalResults>1</opensearch:totalResults>
  <opensearch:startIndex>1</opensearch:startIndex>
  <opensearch:itemsPerPage>11</opensearch:itemsPerPage>
  <entry>
    <title>An analysis of the Sargasso Sea resource and the consequences for database composition</title>
    <link href="http://hdl.handle.net/10261/1399" rel="alternate"/>
    <id>http://hdl.handle.net/10261/1399</id>
  </entry>
</feed>`))
				return
			}
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>
<feed xmlns="http://www.w3.org/2005/Atom" xmlns:opensearch="http://a9.com/-/spec/opensearch/1.1/">
  <opensearch:totalResults>1</opensearch:totalResults>
  <opensearch:startIndex>1</opensearch:startIndex>
  <opensearch:itemsPerPage>11</opensearch:itemsPerPage>
</feed>`))
		}))
		defer srv.Close()

		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
		res, err := c.Search(context.Background(), SearchOptions{
			Query: `"An analysis of the Sargasso Sea resource and the consequences for database composition"`,
		})
		if err != nil {
			t.Fatalf("Search error: %v", err)
		}
		if gotStart != "0" && gotStart != "" {
			t.Fatalf("expected wire start=0 or omitted for default first page, got %q", gotStart)
		}
		if res.Returned != 1 || len(res.Entries) != 1 || res.Entries[0].Handle != "10261/1399" {
			t.Fatalf("expected 10261/1399 on default search, got returned=%d entries=%+v", res.Returned, res.Entries)
		}
	})

	t.Run("short cap page emits warning even when count != 99", func(t *testing.T) {
		var sb strings.Builder
		sb.WriteString(`<?xml version="1.0" encoding="UTF-8"?><feed xmlns="http://www.w3.org/2005/Atom" xmlns:opensearch="http://a9.com/-/spec/opensearch/1.1/"><opensearch:totalResults>53668</opensearch:totalResults><opensearch:startIndex>1</opensearch:startIndex><opensearch:itemsPerPage>100</opensearch:itemsPerPage>`)
		for i := 1; i <= 94; i++ {
			fmt.Fprintf(&sb, `<entry><title>Item %d</title><id>http://hdl.handle.net/10261/%d</id></entry>`, i, i)
		}
		sb.WriteString(`</feed>`)
		payload := sb.String()

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(payload))
		}))
		defer srv.Close()

		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
		res, err := c.Search(context.Background(), SearchOptions{Query: "water", Limit: 100})
		if err != nil {
			t.Fatalf("Search error: %v", err)
		}
		if len(res.Warnings) == 0 {
			t.Fatalf("expected short-page warning for 94/53668 when limit=100, got none")
		}
	})
}

func TestH02_DOIExtractionReal324156AndEdgeCases(t *testing.T) {
	dc324156 := `<?xml version="1.0" encoding="UTF-8"?>
<OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/">
  <responseDate>2026-12-17T20:00:00Z</responseDate>
  <GetRecord><record>
    <header><identifier>oai:digital.csic.es:10261/324156</identifier><datestamp>2023-06-01T00:00:00Z</datestamp></header>
    <metadata>
      <oai_dc:dc xmlns:oai_dc="http://www.openarchives.org/OAI/2.0/oai_dc/" xmlns:dc="http://purl.org/dc/elements/1.1/">
        <dc:title>PLOS ONE Article 324156</dc:title>
        <dc:identifier>Author A (2018) Title. PLoS ONE 13(9): e0203308. https://doi.org/10.1371/journal
.pone.0203308</dc:identifier>
        <dc:identifier>https://journals.plos.org/plosone/article?id=10.1371/journal.pone.0203308&amp;type=printable</dc:identifier>
        <dc:identifier>http://hdl.handle.net/10261/324156</dc:identifier>
        <dc:identifier>10.1371/journal.pone.0203308</dc:identifier>
      </oai_dc:dc>
    </metadata>
  </record></GetRecord>
</OAI-PMH>`

	rec, _, _, err := ParseOAIGetRecord([]byte(dc324156), PrefixOAIDC)
	if err != nil {
		t.Fatalf("ParseOAIGetRecord: %v", err)
	}
	if rec.DOI != "10.1371/journal.pone.0203308" {
		t.Fatalf("got primary DOI %q, want %q (all DOIs: %v)", rec.DOI, "10.1371/journal.pone.0203308", rec.DOIs)
	}
	if len(rec.DOIs) != 1 || rec.DOIs[0] != "10.1371/journal.pone.0203308" {
		t.Fatalf("expected only exact DOI, got %v", rec.DOIs)
	}

	// Balanced parenthesis and empty suffix cases
	if doi, _ := ExtractDOI("10.1234/article(1)"); doi != "10.1234/article(1)" {
		t.Fatalf("expected balanced parens preserved, got %q", doi)
	}
	if doi, _ := ExtractDOI("10.1234/."); doi != "" {
		t.Fatalf("expected empty-suffix DOI rejected, got %q", doi)
	}

	// Typed DataCite DOI beats synthetic URL
	citePriority := `<?xml version="1.0" encoding="UTF-8"?>
<OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/">
  <GetRecord><record>
    <header><identifier>oai:digital.csic.es:10261/324156</identifier></header>
    <metadata>
      <resource xmlns="http://datacite.org/schema/kernel-4">
        <identifier identifierType="URL">https://example.org/view?doi=10.9999/fake-first</identifier>
        <alternateIdentifiers>
          <alternateIdentifier alternateIdentifierType="URL">https://doi.org/10.9999/untyped-url</alternateIdentifier>
          <alternateIdentifier alternateIdentifierType="DOI">10.1371/journal.pone.0203308</alternateIdentifier>
        </alternateIdentifiers>
        <titles><title>Test</title></titles>
      </resource>
    </metadata>
  </record></GetRecord>
</OAI-PMH>`
	recCite, _, _, err := ParseOAIGetRecord([]byte(citePriority), PrefixDataCite)
	if err != nil {
		t.Fatalf("ParseOAIGetRecord datacite: %v", err)
	}
	if recCite.DOI != "10.1371/journal.pone.0203308" {
		t.Fatalf("expected typed DataCite DOI to take priority, got %q (dois=%v)", recCite.DOI, recCite.DOIs)
	}
}

func TestH03_RightsClassificationStrictness(t *testing.T) {
	cases := []struct {
		name      string
		xml       string
		prefix    string
		wantOA    *bool
		wantRight string
	}{
		{
			name:   "negated open access must not be open",
			prefix: PrefixOAIDC,
			xml:    `<?xml version="1.0" encoding="UTF-8"?><OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><GetRecord><record><header><identifier>oai:digital.csic.es:10261/1</identifier></header><metadata><oai_dc:dc xmlns:oai_dc="http://www.openarchives.org/OAI/2.0/oai_dc/" xmlns:dc="http://purl.org/dc/elements/1.1/"><dc:title>T</dc:title><dc:rights>not open access</dc:rights></oai_dc:dc></metadata></record></GetRecord></OAI-PMH>`,
			wantOA: nil,
		},
		{
			name:   "future open currently restricted sentence must not be open",
			prefix: PrefixOAIDC,
			xml:    `<?xml version="1.0" encoding="UTF-8"?><OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><GetRecord><record><header><identifier>oai:digital.csic.es:10261/1</identifier></header><metadata><oai_dc:dc xmlns:oai_dc="http://www.openarchives.org/OAI/2.0/oai_dc/" xmlns:dc="http://purl.org/dc/elements/1.1/"><dc:title>T</dc:title><dc:rights>Currently restricted; will become open access after embargo</dc:rights></oai_dc:dc></metadata></record></GetRecord></OAI-PMH>`,
			wantOA: nil,
		},
		{
			name:   "unrelated host ending in /openAccess must not be open",
			prefix: PrefixOAIDC,
			xml:    `<?xml version="1.0" encoding="UTF-8"?><OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><GetRecord><record><header><identifier>oai:digital.csic.es:10261/1</identifier></header><metadata><oai_dc:dc xmlns:oai_dc="http://www.openarchives.org/OAI/2.0/oai_dc/" xmlns:dc="http://purl.org/dc/elements/1.1/"><dc:title>T</dc:title><dc:rights>https://evil.example/openAccess</dc:rights></oai_dc:dc></metadata></record></GetRecord></OAI-PMH>`,
			wantOA: nil,
		},
		{
			name:   "COAR suffix corruption /c_abf2suffix must not be open",
			prefix: PrefixOAIDC,
			xml:    `<?xml version="1.0" encoding="UTF-8"?><OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><GetRecord><record><header><identifier>oai:digital.csic.es:10261/1</identifier></header><metadata><oai_dc:dc xmlns:oai_dc="http://www.openarchives.org/OAI/2.0/oai_dc/" xmlns:dc="http://purl.org/dc/elements/1.1/"><dc:title>T</dc:title><dc:rights>http://purl.org/coar/access_right/c_abf2suffix</dc:rights></oai_dc:dc></metadata></record></GetRecord></OAI-PMH>`,
			wantOA: nil,
		},
		{
			name:   "DataCite text openAccess conflicting with restricted COAR rightsURI must omit open_access",
			prefix: PrefixDataCite,
			xml:    `<?xml version="1.0" encoding="UTF-8"?><OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><GetRecord><record><header><identifier>oai:digital.csic.es:10261/1</identifier></header><metadata><resource xmlns="http://datacite.org/schema/kernel-4"><titles><title>T</title></titles><rightsList><rights rightsURI="http://purl.org/coar/access_right/c_16ec">openAccess</rights></rightsList></resource></metadata></record></GetRecord></OAI-PMH>`,
			wantOA: nil,
		},
		{
			name:      "DataCite open COAR rightsURI alone sets openAccess true",
			prefix:    PrefixDataCite,
			xml:       `<?xml version="1.0" encoding="UTF-8"?><OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><GetRecord><record><header><identifier>oai:digital.csic.es:10261/1</identifier></header><metadata><resource xmlns="http://datacite.org/schema/kernel-4"><titles><title>T</title></titles><rightsList><rights rightsURI="http://purl.org/coar/access_right/c_abf2"/></rightsList></resource></metadata></record></GetRecord></OAI-PMH>`,
			wantOA:    boolPtr(true),
			wantRight: "openAccess",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec, _, _, err := ParseOAIGetRecord([]byte(tc.xml), tc.prefix)
			if err != nil {
				t.Fatalf("ParseOAIGetRecord: %v", err)
			}
			if tc.wantOA == nil {
				if rec.OpenAccess != nil {
					t.Fatalf("expected OpenAccess=nil, got %v (access_rights=%q)", *rec.OpenAccess, rec.AccessRights)
				}
			} else {
				if rec.OpenAccess == nil || *rec.OpenAccess != *tc.wantOA || rec.AccessRights != tc.wantRight {
					t.Fatalf("got OpenAccess=%v AccessRights=%q, want %v %q", rec.OpenAccess, rec.AccessRights, *tc.wantOA, tc.wantRight)
				}
			}
		})
	}
}

func boolPtr(b bool) *bool { return &b }

func TestH04_DefaultPerOriginPacing(t *testing.T) {
	var mu sync.Mutex
	var hits []time.Time
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		hits = append(hits, time.Now())
		mu.Unlock()
		_, _ = w.Write([]byte(sampleSiteRSS))
	}))
	defer srv.Close()

	// Default client (no WithMinInterval override) must pace concurrent requests to the same origin by >= 3s.
	// Use a short context timeout on the 2nd request so this RED/GREEN test completes quickly without waiting 3s!
	c := NewClient(WithBaseURL(srv.URL))
	if _, err := c.Recent(context.Background(), RecentOptions{}); err != nil {
		t.Fatalf("first call failed: %v", err)
	}
	// Second immediate call with 200ms deadline must fail with DeadlineExceeded instead of firing immediately!
	ctx2, cancel2 := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel2()
	_, err := c.Recent(ctx2, RecentOptions{})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected second immediate call with 200ms budget to fail pacing with DeadlineExceeded, got err=%v hits=%d", err, len(hits))
	}
	mu.Lock()
	gotHits := len(hits)
	mu.Unlock()
	if gotHits != 1 {
		t.Fatalf("expected only 1 HTTP hit (2nd blocked by 3s crawl delay), got %d", gotHits)
	}
}

func TestM01_SameOriginRedirectPathBoundary(t *testing.T) {
	forbiddenPaths := []string{
		"/discover",
		"/dc/busqueda-avanzada/",
		"/statistics",
		"/rest",
		"/server/api",
		"/feed/rss_2.0/../../discover",
		"/feed/rss_2.0/site/..%2f..%2fdiscover",
	}
	for _, target := range forbiddenPaths {
		t.Run(target, func(t *testing.T) {
			var forbiddenHits atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == PathSiteRSS {
					w.Header().Set("Location", target)
					w.WriteHeader(http.StatusFound)
					return
				}
				forbiddenHits.Add(1)
				_, _ = w.Write([]byte(sampleSiteRSS))
			}))
			defer srv.Close()

			c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
			_, err := c.Recent(context.Background(), RecentOptions{})
			if err == nil {
				t.Fatalf("expected redirect to %q to be blocked", target)
			}
			if forbiddenHits.Load() != 0 {
				t.Fatalf("forbidden redirect target %q received %d GET(s)", target, forbiddenHits.Load())
			}
		})
	}
}

func TestM02_RetryPolicyStatusesAndDuplicateRetryAfter(t *testing.T) {
	for _, code := range []int{http.StatusInternalServerError, http.StatusBadGateway, http.StatusGatewayTimeout} {
		t.Run(fmt.Sprintf("HTTP %d must not retry", code), func(t *testing.T) {
			var hits atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				w.WriteHeader(code)
			}))
			defer srv.Close()

			c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
			_, err := c.Recent(context.Background(), RecentOptions{})
			if err == nil {
				t.Fatalf("expected error for HTTP %d", code)
			}
			if hits.Load() != 1 {
				t.Fatalf("HTTP %d retried (%d hits), want 1", code, hits.Load())
			}
		})
	}

	t.Run("503 with conflicting repeated Retry-After headers must not retry", func(t *testing.T) {
		var hits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			w.Header().Add("Retry-After", "0")
			w.Header().Add("Retry-After", "120")
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		defer srv.Close()

		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
		_, err := c.Recent(context.Background(), RecentOptions{})
		if err == nil {
			t.Fatal("expected error")
		}
		if hits.Load() != 1 {
			t.Fatalf("expected 1 hit (no retry on conflicting Retry-After), got %d", hits.Load())
		}
	})
}

func TestM03_RecordIdentityAndHandleTrust(t *testing.T) {
	t.Run("GetRecord rejects mismatched identifier", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>
<OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/">
  <GetRecord><record>
    <header><identifier>oai:digital.csic.es:10261/98765</identifier></header>
    <metadata><oai_dc:dc xmlns:oai_dc="http://www.openarchives.org/OAI/2.0/oai_dc/" xmlns:dc="http://purl.org/dc/elements/1.1/"><dc:title>Wrong</dc:title></oai_dc:dc></metadata>
  </record></GetRecord>
</OAI-PMH>`))
		}))
		defer srv.Close()

		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
		if _, err := c.Record(context.Background(), RecordOptions{ID: "10261/1399"}); err == nil {
			t.Fatal("expected mismatch error when GetRecord returns different identifier")
		}
	})

	t.Run("GetRecord rejects multiple records", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>
<OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/">
  <GetRecord>
    <record><header><identifier>oai:digital.csic.es:10261/1399</identifier></header><metadata><oai_dc:dc xmlns:oai_dc="http://www.openarchives.org/OAI/2.0/oai_dc/" xmlns:dc="http://purl.org/dc/elements/1.1/"><dc:title>A</dc:title></oai_dc:dc></metadata></record>
    <record><header><identifier>oai:digital.csic.es:10261/1399</identifier></header><metadata><oai_dc:dc xmlns:oai_dc="http://www.openarchives.org/OAI/2.0/oai_dc/" xmlns:dc="http://purl.org/dc/elements/1.1/"><dc:title>B</dc:title></oai_dc:dc></metadata></record>
  </GetRecord>
</OAI-PMH>`))
		}))
		defer srv.Close()

		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
		if _, err := c.Record(context.Background(), RecordOptions{ID: "10261/1399"}); err == nil {
			t.Fatal("expected error when GetRecord contains multiple records")
		}
	})

	t.Run("ExtractHandle rejects embedded substring and Atom prefers canonical link", func(t *testing.T) {
		if h := ExtractHandle("urn:abc10261/123x"); h != "" {
			t.Fatalf("expected empty handle for urn:abc10261/123x, got %q", h)
		}
		if h := ExtractHandle("oai:other.org:10261/1399"); h != "" {
			t.Fatalf("expected empty handle for foreign OAI authority, got %q", h)
		}
		atomXML := `<?xml version="1.0" encoding="UTF-8"?>
<feed xmlns="http://www.w3.org/2005/Atom">
  <entry>
    <title>Test</title>
    <id>urn:abc10261/123x</id>
    <link href="http://hdl.handle.net/10261/321" rel="alternate"/>
  </entry>
</feed>`
		parsed, err := ParseOpenSearchAtom([]byte(atomXML))
		if err != nil {
			t.Fatalf("ParseOpenSearchAtom: %v", err)
		}
		if len(parsed.Entries) != 1 || parsed.Entries[0].Handle != "10261/321" {
			t.Fatalf("expected handle 10261/321 from canonical link, got %+v", parsed.Entries)
		}
	})
}

func TestM04_M05_XMLNamespacesSchemaAndTrailingData(t *testing.T) {
	t.Run("foreign namespace OAI error rejected as upstream error", func(t *testing.T) {
		xmlData := `<?xml version="1.0"?><OAI-PMH xmlns="http://evil.example/oai"><error code="idDoesNotExist">Fake</error></OAI-PMH>`
		_, _, _, err := ParseOAIGetRecord([]byte(xmlData), PrefixOAIDC)
		var up *UpstreamError
		if !errors.As(err, &up) {
			t.Fatalf("expected UpstreamError for foreign namespace OAI, got %T %v", err, err)
		}
	})

	t.Run("foreign namespace RSS version 9 without channel rejected", func(t *testing.T) {
		xmlData := `<?xml version="1.0"?><rss xmlns="http://evil.example" version="9"/>`
		if _, err := ParseSiteRSS([]byte(xmlData)); err == nil {
			t.Fatal("expected error for foreign-namespace version-9 RSS without channel")
		}
	})

	t.Run("OAI GetRecord rejects schema mismatch datacite returned for oai_dc", func(t *testing.T) {
		if _, _, _, err := ParseOAIGetRecord([]byte(sampleDataCiteGetRecord), PrefixOAIDC); err == nil {
			t.Fatal("expected error when datacite payload returned for requested oai_dc")
		}
	})

	t.Run("inherited dc namespace on OAI-PMH envelope preserved", func(t *testing.T) {
		xmlData := `<?xml version="1.0"?>
<OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/" xmlns:dc="http://purl.org/dc/elements/1.1/">
  <GetRecord><record>
    <header><identifier>oai:digital.csic.es:10261/1399</identifier></header>
    <metadata><oai_dc:dc xmlns:oai_dc="http://www.openarchives.org/OAI/2.0/oai_dc/"><dc:title>Inherited NS Title</dc:title></oai_dc:dc></metadata>
  </record></GetRecord>
</OAI-PMH>`
		rec, _, _, err := ParseOAIGetRecord([]byte(xmlData), PrefixOAIDC)
		if err != nil {
			t.Fatalf("expected inherited dc namespace to parse cleanly, got %v", err)
		}
		if rec.Title != "Inherited NS Title" {
			t.Fatalf("expected title %q, got %q", "Inherited NS Title", rec.Title)
		}
	})

	t.Run("malformed data outside first XML root rejected", func(t *testing.T) {
		badDocs := []struct {
			name string
			fn   func() error
		}{
			{"leading garbage before atom", func() error {
				_, err := ParseOpenSearchAtom([]byte(`junk<feed xmlns="http://www.w3.org/2005/Atom"></feed>`))
				return err
			}},
			{"trailing broken tag after atom", func() error {
				_, err := ParseOpenSearchAtom([]byte(`<feed xmlns="http://www.w3.org/2005/Atom"></feed><broken`))
				return err
			}},
			{"second RSS root", func() error {
				_, err := ParseSiteRSS([]byte(`<rss version="2.0"><channel></channel></rss><rss version="2.0"><channel></channel></rss>`))
				return err
			}},
			{"garbage after OAI", func() error {
				_, _, _, err := ParseOAIGetRecord([]byte(sampleOAIDCGetRecord+"trailing garbage"), PrefixOAIDC)
				return err
			}},
		}
		for _, bd := range badDocs {
			if err := bd.fn(); err == nil {
				t.Fatalf("%s: expected error, got nil", bd.name)
			}
		}
	})

	t.Run("legitimate xml-stylesheet PI allowed on OAI-PMH", func(t *testing.T) {
		xmlWithPI := "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<?xml-stylesheet type=\"text/xsl\" href=\"static/style.xsl\"?>\n" + strings.TrimPrefix(sampleOAIDCGetRecord, "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n")
		if _, _, _, err := ParseOAIGetRecord([]byte(xmlWithPI), PrefixOAIDC); err != nil {
			t.Fatalf("expected xml-stylesheet PI allowed, got %v", err)
		}
	})
}

func TestM06_XMLResourceBudgets(t *testing.T) {
	t.Run("oversized empty Atom entry feed rejected", func(t *testing.T) {
		var sb strings.Builder
		sb.WriteString(`<feed xmlns="http://www.w3.org/2005/Atom">`)
		for i := 0; i < 30000; i++ {
			sb.WriteString(`<entry/>`)
		}
		sb.WriteString(`</feed>`)
		if _, err := ParseOpenSearchAtom([]byte(sb.String())); err == nil {
			t.Fatal("expected oversized Atom feed to be rejected by element/entry budget")
		}
	})

	t.Run("ListRecords with 101 records rejected explicitly", func(t *testing.T) {
		var sb strings.Builder
		sb.WriteString(`<OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><ListRecords>`)
		for i := 1; i <= 101; i++ {
			fmt.Fprintf(&sb, `<record><header status="deleted"><identifier>oai:digital.csic.es:10261/%d</identifier></header></record>`, i)
		}
		sb.WriteString(`</ListRecords></OAI-PMH>`)
		if _, err := ParseOAIListRecords([]byte(sb.String()), PrefixOAIDC); err == nil {
			t.Fatal("expected 101-record OAI-PMH page to be rejected explicitly")
		}
	})
}

func TestM08_URLSecretRedactionAndUnsafeLinks(t *testing.T) {
	canary := "s3cr3t_canary_token_999"
	_, _, err := NormalizeRecordIdentifier("https://user:" + canary + "@example.com/10261/1399?api_key=" + canary)
	if err == nil {
		t.Fatal("expected validation error")
	}
	if strings.Contains(err.Error(), canary) {
		t.Fatalf("NormalizeRecordIdentifier error leaked secret canary: %q", err.Error())
	}

	oaiErrXML := `<OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><error code="badResumptionToken">Bad token https://user:` + canary + `@digital.csic.es/?token=` + canary + `</error></OAI-PMH>`
	_, err = ParseOAIListSets([]byte(oaiErrXML))
	if err == nil {
		t.Fatal("expected OAI error")
	}
	if strings.Contains(err.Error(), canary) {
		t.Fatalf("OAI error leaked secret canary: %q", err.Error())
	}

	atomCredLink := `<feed xmlns="http://www.w3.org/2005/Atom"><entry><title>Cred</title><link href="https://user:pass@digital.csic.es/handle/10261/1399"/></entry></feed>`
	parsed, err := ParseOpenSearchAtom([]byte(atomCredLink))
	if err != nil {
		t.Fatalf("ParseOpenSearchAtom: %v", err)
	}
	if len(parsed.Entries) != 1 || parsed.Entries[0].URL != "" {
		t.Fatalf("expected credential-bearing URL omitted, got %+v", parsed.Entries)
	}
}

func TestM09_SetSpecGrammarValidation(t *testing.T) {
	for _, valid := range []string{"com_10261_25", "col_10261_278", "com_1:col_2", "a.b-c_d!~*'()"} {
		if _, err := ValidateSetSpec(valid); err != nil {
			t.Fatalf("expected valid setSpec %q, got %v", valid, err)
		}
	}
	for _, invalid := range []string{"a/b", "a::b", "a=b", "a%26b", ":leading", "trailing:"} {
		if _, err := ValidateSetSpec(invalid); err == nil {
			t.Fatalf("expected invalid setSpec %q to be rejected", invalid)
		}
	}
}

func TestM15_RSSTimestampsTimezoneIndependentAndFractionalAtom(t *testing.T) {
	origTZ, hadTZ := os.LookupEnv("TZ")
	defer func() {
		if hadTZ {
			_ = os.Setenv("TZ", origTZ)
		} else {
			_ = os.Unsetenv("TZ")
		}
	}()

	for _, tz := range []string{"UTC", "Europe/Madrid", "America/Los_Angeles"} {
		_ = os.Setenv("TZ", tz)
		got := normalizeOptionalTimestamp("Wed, 01 Jul 2026 10:00:00 PDT")
		if got != "2026-07-01T17:00:00Z" {
			t.Fatalf("TZ=%s: PDT timestamp got %q, want 2026-07-01T17:00:00Z", tz, got)
		}
	}
	// Unknown abbreviation preserved instead of inventing UTC
	if got := normalizeOptionalTimestamp("Wed, 01 Jul 2026 10:00:00 XYZ"); got != "Wed, 01 Jul 2026 10:00:00 XYZ" {
		t.Fatalf("unknown timezone abbreviation should preserve original, got %q", got)
	}
	// Fractional Atom seconds preserved
	if got := normalizeOptionalTimestamp("2026-07-01T10:00:00.123456Z"); got != "2026-07-01T10:00:00.123456Z" {
		t.Fatalf("fractional Atom timestamp lost precision: got %q", got)
	}
}

func TestLowFindings_L01_L02_L03_L04_L05_L06_L08_L09_L12(t *testing.T) {
	t.Run("L01 DataCite placeholder filtered before selection", func(t *testing.T) {
		xmlData := `<OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><GetRecord><record><header><identifier>oai:digital.csic.es:10261/1</identifier></header><metadata><resource xmlns="http://datacite.org/schema/kernel-4"><titles><title>#PLACEHOLDER_PARENT_METADATA_VALUE#</title><title>Real Title</title></titles><creators><creator><creatorName>#PLACEHOLDER_PARENT_METADATA_VALUE#</creatorName></creator></creators><publisher>#PLACEHOLDER_PARENT_METADATA_VALUE#</publisher></resource></metadata></record></GetRecord></OAI-PMH>`
		rec, _, _, err := ParseOAIGetRecord([]byte(xmlData), PrefixDataCite)
		if err != nil {
			t.Fatalf("err: %v", err)
		}
		if rec.Title != "Real Title" || len(rec.Creators) != 0 || rec.Publisher != "" {
			t.Fatalf("placeholder leaked in DataCite: title=%q creators=%v pub=%q", rec.Title, rec.Creators, rec.Publisher)
		}
	})

	t.Run("L02 DataCite fundingReferences extracted to funder_dois only", func(t *testing.T) {
		xmlData := `<OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><GetRecord><record><header><identifier>oai:digital.csic.es:10261/1</identifier></header><metadata><resource xmlns="http://datacite.org/schema/kernel-4"><identifier identifierType="DOI">10.1186/1471-2105-7-213</identifier><titles><title>T</title></titles><fundingReferences><fundingReference><funderName>MCIN</funderName><funderIdentifier funderIdentifierType="Crossref Funder ID">https://doi.org/10.13039/501100011033</funderIdentifier></fundingReference></fundingReferences></resource></metadata></record></GetRecord></OAI-PMH>`
		rec, _, _, err := ParseOAIGetRecord([]byte(xmlData), PrefixDataCite)
		if err != nil {
			t.Fatalf("err: %v", err)
		}
		if rec.DOI != "10.1186/1471-2105-7-213" || len(rec.FunderDOIs) != 1 || rec.FunderDOIs[0] != "10.13039/501100011033" {
			t.Fatalf("expected funder DOI from fundingReferences, got doi=%q funder=%v", rec.DOI, rec.FunderDOIs)
		}
	})

	t.Run("L03 opaque resumptionToken with space round-trips", func(t *testing.T) {
		if tok, err := ValidateResumptionToken("a b"); err != nil || tok != "a b" {
			t.Fatalf("expected opaque token 'a b' accepted unchanged, got tok=%q err=%v", tok, err)
		}
	})

	t.Run("L04 ListSets flags unusable sets missing spec or name", func(t *testing.T) {
		xmlData := `<OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><ListSets><set><setSpec>com_10261_1</setSpec></set><set><setSpec>com_10261_2</setSpec><setName>Valid Set</setName></set></ListSets></OAI-PMH>`
		parsed, err := ParseOAIListSets([]byte(xmlData))
		if err != nil {
			t.Fatalf("err: %v", err)
		}
		if len(parsed.Sets) != 1 || len(parsed.Warnings) == 0 {
			t.Fatalf("expected unusable set skipped with warning, got sets=%+v warnings=%v", parsed.Sets, parsed.Warnings)
		}
	})

	t.Run("L05 noSetHierarchy maps to UpstreamError not ValidationError", func(t *testing.T) {
		xmlData := `<OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><error code="noSetHierarchy">No sets</error></OAI-PMH>`
		_, err := ParseOAIListSets([]byte(xmlData))
		var up *UpstreamError
		if !errors.As(err, &up) {
			t.Fatalf("expected UpstreamError for noSetHierarchy, got %T %v", err, err)
		}
	})

	t.Run("L06 FoldLatinSearch handles decomposed combining accents", func(t *testing.T) {
		if got := FoldLatinSearch("cafe\u0301"); got != "cafe" {
			t.Fatalf("FoldLatinSearch NFD cafe+acute = %q, want cafe", got)
		}
	})

	t.Run("L08 invalid UTF-8 rejected pre-I/O", func(t *testing.T) {
		if _, err := ValidateSearchOptions(SearchOptions{Query: string([]byte{'a', 0xff})}); err == nil {
			t.Fatal("expected invalid UTF-8 rejected")
		}
	})

	t.Run("L09 character limits match JSON Schema on raw input", func(t *testing.T) {
		// 300 accented chars (600 bytes) must pass 500-char limit
		accented300 := strings.Repeat("á", 300)
		if _, err := ValidateSearchOptions(SearchOptions{Query: accented300}); err != nil {
			t.Fatalf("expected 300-char accented query to pass 500-char limit, got %v", err)
		}
		// 501 raw chars with spaces must fail 500-char limit
		padded501 := " " + strings.Repeat("a", 499) + " "
		if _, err := ValidateSearchOptions(SearchOptions{Query: padded501}); err == nil {
			t.Fatal("expected 501 raw chars with padding to fail 500-char limit")
		}
	})

	t.Run("L12 loopback host list matches documented three forms", func(t *testing.T) {
		for _, rejected := range []string{"http://127.0.0.2:8080", "http://[::ffff:127.0.0.1]:8080"} {
			if _, err := ValidateLoopbackBaseURL(rejected); err == nil {
				t.Fatalf("expected %q rejected by strict documented loopback list", rejected)
			}
		}
	})

	// Suppress unused import warning on bytes if any
	_ = bytes.NewReader
}

func TestH01_WaterHandleSequencesAndNonBlindOffset(t *testing.T) {
	var gotStarts []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		st := r.URL.Query().Get("start")
		gotStarts = append(gotStarts, st)
		switch st {
		case "0":
			_, _ = w.Write([]byte(`<?xml version="1.0"?><feed xmlns="http://www.w3.org/2005/Atom" xmlns:opensearch="http://a9.com/-/spec/opensearch/1.1/"><opensearch:totalResults>53668</opensearch:totalResults><opensearch:startIndex>1</opensearch:startIndex><entry><title>A</title><id>http://hdl.handle.net/10261/237761</id></entry><entry><title>B</title><id>http://hdl.handle.net/10261/277257</id></entry><entry><title>C</title><id>http://hdl.handle.net/10261/157908</id></entry></feed>`))
		case "3":
			_, _ = w.Write([]byte(`<?xml version="1.0"?><feed xmlns="http://www.w3.org/2005/Atom" xmlns:opensearch="http://a9.com/-/spec/opensearch/1.1/"><opensearch:totalResults>53668</opensearch:totalResults><opensearch:startIndex>4</opensearch:startIndex><entry><title>D</title><id>http://hdl.handle.net/10261/176496</id></entry><entry><title>E</title><id>http://hdl.handle.net/10261/339556</id></entry><entry><title>F</title><id>http://hdl.handle.net/10261/339552</id></entry></feed>`))
		case "4":
			_, _ = w.Write([]byte(`<?xml version="1.0"?><feed xmlns="http://www.w3.org/2005/Atom" xmlns:opensearch="http://a9.com/-/spec/opensearch/1.1/"><opensearch:totalResults>53668</opensearch:totalResults><opensearch:startIndex>5</opensearch:startIndex><entry><title>D</title><id>http://hdl.handle.net/10261/176496</id></entry><entry><title>E</title><id>http://hdl.handle.net/10261/339556</id></entry><entry><title>F</title><id>http://hdl.handle.net/10261/339552</id></entry><entry><title>G</title><id>http://hdl.handle.net/10261/166436</id></entry></feed>`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0), WithMinInterval(0))

	r1, err := c.Search(context.Background(), SearchOptions{Query: "water", Start: 1, Limit: 3})
	if err != nil {
		t.Fatalf("start=1: %v", err)
	}
	if r1.Start != 1 || r1.WireStart != 0 || r1.UpstreamCount != 3 || r1.Returned != 3 || r1.Entries[0].Handle != "10261/237761" {
		t.Fatalf("unexpected start=1 result: %+v", r1)
	}

	r3, err := c.Search(context.Background(), SearchOptions{Query: "water", Start: 3, Limit: 3})
	if err != nil {
		t.Fatalf("start=3: %v", err)
	}
	if r3.Start != 3 || r3.WireStart != 3 || r3.Entries[0].Handle != "10261/176496" {
		t.Fatalf("unexpected start=3 result: %+v", r3)
	}

	r4, err := c.Search(context.Background(), SearchOptions{Query: "water", Start: 4, Limit: 3})
	if err != nil {
		t.Fatalf("start=4: %v", err)
	}
	if r4.Start != 4 || r4.WireStart != 4 || r4.UpstreamCount != 4 || r4.Returned != 3 {
		t.Fatalf("expected upstream_count=4 trimmed to returned=3 on start=4, got %+v", r4)
	}
	if len(r4.Warnings) == 0 || !strings.Contains(r4.Warnings[0], "trimmed") {
		t.Fatalf("expected trim warning when 4 upstream items trimmed to 3, got %v", r4.Warnings)
	}
	if strings.Join(gotStarts, ",") != "0,3,4" {
		t.Fatalf("wire starts = %v, want [0 3 4]", gotStarts)
	}
}

func TestH02_ListRecords324156AndFunderOnly(t *testing.T) {
	listXML := `<?xml version="1.0" encoding="UTF-8"?>
<OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/">
  <ListRecords>
    <record>
      <header><identifier>oai:digital.csic.es:10261/324156</identifier></header>
      <metadata>
        <oai_dc:dc xmlns:oai_dc="http://www.openarchives.org/OAI/2.0/oai_dc/" xmlns:dc="http://purl.org/dc/elements/1.1/">
          <dc:title>Article 324156</dc:title>
          <dc:identifier>Citation text https://doi.org/10.1371/journal
.pone.0203308</dc:identifier>
          <dc:identifier>https://journals.plos.org/plosone/article?id=10.1371/journal.pone.0203308&amp;type=printable</dc:identifier>
          <dc:identifier>10.1371/journal.pone.0203308</dc:identifier>
        </oai_dc:dc>
      </metadata>
    </record>
    <record>
      <header><identifier>oai:digital.csic.es:10261/999</identifier></header>
      <metadata>
        <oai_dc:dc xmlns:oai_dc="http://www.openarchives.org/OAI/2.0/oai_dc/" xmlns:dc="http://purl.org/dc/elements/1.1/">
          <dc:title>Funder Only</dc:title>
          <dc:identifier>http://dx.doi.org/10.13039/501100003329</dc:identifier>
        </oai_dc:dc>
      </metadata>
    </record>
  </ListRecords>
</OAI-PMH>`
	parsed, err := ParseOAIListRecords([]byte(listXML), "")
	if err != nil {
		t.Fatalf("ParseOAIListRecords: %v", err)
	}
	if parsed.InferredPrefix != PrefixOAIDC {
		t.Fatalf("expected inferred prefix oai_dc, got %q", parsed.InferredPrefix)
	}
	if len(parsed.Records) != 2 {
		t.Fatalf("expected 2 records, got %d", len(parsed.Records))
	}
	if parsed.Records[0].DOI != "10.1371/journal.pone.0203308" || len(parsed.Records[0].DOIs) != 1 {
		t.Fatalf("record 0 wrong DOI: %q (%v)", parsed.Records[0].DOI, parsed.Records[0].DOIs)
	}
	if parsed.Records[1].DOI != "" || len(parsed.Records[1].DOIs) != 0 || len(parsed.Records[1].FunderDOIs) != 1 {
		t.Fatalf("funder-only record wrong split: doi=%q dois=%v funder=%v", parsed.Records[1].DOI, parsed.Records[1].DOIs, parsed.Records[1].FunderDOIs)
	}
}

func TestH03_LicenseOnlyAbsentClosedAndConflictingRights(t *testing.T) {
	t.Run("license URI alone never implies open_access", func(t *testing.T) {
		xmlData := `<OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><GetRecord><record><header><identifier>oai:digital.csic.es:10261/1</identifier></header><metadata><resource xmlns="http://datacite.org/schema/kernel-4"><titles><title>T</title></titles><rightsList><rights rightsURI="https://creativecommons.org/licenses/by/4.0/">CC BY 4.0</rights></rightsList></resource></metadata></record></GetRecord></OAI-PMH>`
		rec, _, _, err := ParseOAIGetRecord([]byte(xmlData), PrefixDataCite)
		if err != nil {
			t.Fatalf("err: %v", err)
		}
		if rec.OpenAccess != nil || rec.AccessRights != "" {
			t.Fatalf("license alone must not infer access: oa=%v access=%q", rec.OpenAccess, rec.AccessRights)
		}
	})

	t.Run("non-HTTP info:eu-repo rightsURI preserved and classified", func(t *testing.T) {
		xmlData := `<OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><GetRecord><record><header><identifier>oai:digital.csic.es:10261/1</identifier></header><metadata><resource xmlns="http://datacite.org/schema/kernel-4"><titles><title>T</title></titles><rightsList><rights rightsURI="info:eu-repo/semantics/openAccess"/></rightsList></resource></metadata></record></GetRecord></OAI-PMH>`
		rec, _, _, err := ParseOAIGetRecord([]byte(xmlData), PrefixDataCite)
		if err != nil {
			t.Fatalf("err: %v", err)
		}
		if rec.OpenAccess == nil || !*rec.OpenAccess || len(rec.RightsURIs) != 1 {
			t.Fatalf("expected info:eu-repo rightsURI preserved and open, got oa=%v uris=%v", rec.OpenAccess, rec.RightsURIs)
		}
	})

	t.Run("conflicting separate labels omit OpenAccess and explain conflict", func(t *testing.T) {
		xmlData := `<OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><GetRecord><record><header><identifier>oai:digital.csic.es:10261/1</identifier></header><metadata><oai_dc:dc xmlns:oai_dc="http://www.openarchives.org/OAI/2.0/oai_dc/" xmlns:dc="http://purl.org/dc/elements/1.1/"><dc:title>T</dc:title><dc:rights>info:eu-repo/semantics/openAccess</dc:rights><dc:rights>info:eu-repo/semantics/closedAccess</dc:rights></oai_dc:dc></metadata></record></GetRecord></OAI-PMH>`
		rec, _, _, err := ParseOAIGetRecord([]byte(xmlData), PrefixOAIDC)
		if err != nil {
			t.Fatalf("err: %v", err)
		}
		if rec.OpenAccess != nil || rec.AccessRights != "" {
			t.Fatalf("expected nil OpenAccess on conflict, got %v / %q", rec.OpenAccess, rec.AccessRights)
		}
		if len(rec.QualityNotes) == 0 || !strings.Contains(rec.QualityNotes[0], "conflicting_access_rights") {
			t.Fatalf("expected conflicting_access_rights note, got %v", rec.QualityNotes)
		}
	})
}

func TestH04_ControllableClockConcurrencyRetriesAndRedirects(t *testing.T) {
	var mu sync.Mutex
	cur := time.Date(2026, 12, 17, 20, 0, 0, 0, time.UTC)
	var sleeps []time.Duration
	nowFn := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return cur
	}
	sleepFn := func(ctx context.Context, d time.Duration) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		mu.Lock()
		sleeps = append(sleeps, d)
		cur = cur.Add(d)
		mu.Unlock()
		return nil
	}

	var hitTimes []time.Time
	var mode atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		hitTimes = append(hitTimes, cur)
		mu.Unlock()
		switch mode.Load() {
		case 1: // 503 with Retry-After: 4 on first attempt
			mode.Store(0)
			w.Header().Set("Retry-After", "4")
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		case 2: // same-route redirect on first hop
			mode.Store(0)
			http.Redirect(w, r, PathSiteRSS+"?r=1", http.StatusFound)
			return
		}
		_, _ = w.Write([]byte(sampleSiteRSS))
	}))
	defer srv.Close()

	c := NewClient(WithBaseURL(srv.URL), WithNowFunc(nowFn), WithSleepFunc(sleepFn))

	// 1. Four concurrent calls must trigger three >= 3s crawl-delay sleeps on the shared origin clock.
	var wg sync.WaitGroup
	errs := make([]error, 4)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, errs[idx] = c.Recent(context.Background(), RecentOptions{})
		}(i)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("concurrent call %d failed: %v", i, err)
		}
	}
	mu.Lock()
	if len(hitTimes) != 4 {
		t.Fatalf("expected 4 hits, got %d", len(hitTimes))
	}
	if len(sleeps) != 3 {
		t.Fatalf("expected 3 crawl-delay sleeps across 4 concurrent calls, got %v", sleeps)
	}
	for i, d := range sleeps {
		if d < 3*time.Second {
			t.Fatalf("sleep %d = %v, want >= 3s", i, d)
		}
	}
	hitTimes = nil
	sleeps = nil
	mu.Unlock()

	// 2. 503 with Retry-After: 4 must sleep >= 4s (max of 3s crawl delay and 4s Retry-After).
	mode.Store(1)
	if _, err := c.Recent(context.Background(), RecentOptions{}); err != nil {
		t.Fatalf("503 retry failed: %v", err)
	}
	mu.Lock()
	if len(hitTimes) != 2 || len(sleeps) < 2 || sleeps[len(sleeps)-1] < 4*time.Second {
		t.Fatalf("expected >= 4s retry sleep on 503 Retry-After: 4, got hits=%d sleeps=%v", len(hitTimes), sleeps)
	}
	hitTimes = nil
	sleeps = nil
	mu.Unlock()

	// 3. Permitted same-route redirect hop must ALSO sleep >= 3s.
	mode.Store(2)
	if _, err := c.Recent(context.Background(), RecentOptions{}); err != nil {
		t.Fatalf("same-route redirect failed: %v", err)
	}
	mu.Lock()
	if len(hitTimes) != 2 || len(sleeps) < 2 || sleeps[len(sleeps)-1] < 3*time.Second {
		t.Fatalf("expected >= 3s sleep on redirect hop, got hits=%d sleeps=%v", len(hitTimes), sleeps)
	}
	mu.Unlock()
}

func TestM03_M04_M06_M07_L04_AdditionalHardening(t *testing.T) {
	t.Run("M03 deleted tombstone matching ID succeeds; mismatched tombstone fails", func(t *testing.T) {
		okXML := `<OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><GetRecord><record><header status="deleted"><identifier>oai:digital.csic.es:10261/1399</identifier><datestamp>2025-01-01T00:00:00Z</datestamp></header></record></GetRecord></OAI-PMH>`
		rec, _, _, err := ParseOAIGetRecordContext(context.Background(), []byte(okXML), "oai:digital.csic.es:10261/1399", PrefixOAIDC)
		if err != nil || !rec.Deleted || rec.Title != "" {
			t.Fatalf("expected valid deleted tombstone, got rec=%+v err=%v", rec, err)
		}
		badXML := `<OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><GetRecord><record><header status="deleted"><identifier>oai:digital.csic.es:10261/888</identifier></header></record></GetRecord></OAI-PMH>`
		if _, _, _, err := ParseOAIGetRecordContext(context.Background(), []byte(badXML), "oai:digital.csic.es:10261/1399", PrefixOAIDC); err == nil {
			t.Fatal("expected mismatched tombstone ID to fail")
		}
	})

	t.Run("M03 foreign OAI authority in ListRecords does not fabricate local link", func(t *testing.T) {
		xmlData := `<OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><ListRecords><record><header><identifier>oai:other.org:10261/1399</identifier></header><metadata><oai_dc:dc xmlns:oai_dc="http://www.openarchives.org/OAI/2.0/oai_dc/" xmlns:dc="http://purl.org/dc/elements/1.1/"><dc:title>Foreign</dc:title></oai_dc:dc></metadata></record></ListRecords></OAI-PMH>`
		parsed, err := ParseOAIListRecords([]byte(xmlData), PrefixOAIDC)
		if err != nil {
			t.Fatalf("err: %v", err)
		}
		if parsed.Records[0].Handle != "" || parsed.Records[0].URL != "" {
			t.Fatalf("foreign OAI record must not get local handle/URL: %+v", parsed.Records[0])
		}
	})

	t.Run("M04 duplicate totalResults omitted, dual metadata roots rejected, foreign DataCite child ignored", func(t *testing.T) {
		dupTotal := `<feed xmlns="http://www.w3.org/2005/Atom" xmlns:opensearch="http://a9.com/-/spec/opensearch/1.1/"><opensearch:totalResults>10</opensearch:totalResults><opensearch:totalResults>99</opensearch:totalResults></feed>`
		p, err := ParseOpenSearchAtom([]byte(dupTotal))
		if err != nil {
			t.Fatalf("err: %v", err)
		}
		if p.TotalResults != nil || len(p.Warnings) == 0 {
			t.Fatalf("expected duplicate totalResults omitted with warning, got total=%v warns=%v", p.TotalResults, p.Warnings)
		}

		dualMeta := `<OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><GetRecord><record><header><identifier>oai:digital.csic.es:10261/1</identifier></header><metadata><oai_dc:dc xmlns:oai_dc="http://www.openarchives.org/OAI/2.0/oai_dc/" xmlns:dc="http://purl.org/dc/elements/1.1/"><dc:title>A</dc:title></oai_dc:dc><oai_dc:dc xmlns:oai_dc="http://www.openarchives.org/OAI/2.0/oai_dc/" xmlns:dc="http://purl.org/dc/elements/1.1/"><dc:title>B</dc:title></oai_dc:dc></metadata></record></GetRecord></OAI-PMH>`
		if _, _, _, err := ParseOAIGetRecord([]byte(dualMeta), PrefixOAIDC); err == nil {
			t.Fatal("expected dual metadata roots rejected")
		}

		foreignDCChild := `<OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><GetRecord><record><header><identifier>oai:digital.csic.es:10261/1</identifier></header><metadata><resource xmlns="http://datacite.org/schema/kernel-4" xmlns:evil="http://evil.example"><evil:titles><evil:title>Fake</evil:title></evil:titles><titles><evil:title>Fake2</evil:title><title>Real</title></titles></resource></metadata></record></GetRecord></OAI-PMH>`
		rec, _, _, err := ParseOAIGetRecord([]byte(foreignDCChild), PrefixDataCite)
		if err != nil {
			t.Fatalf("err: %v", err)
		}
		if rec.Title != "Real" {
			t.Fatalf("expected foreign DataCite title ignored, got %q", rec.Title)
		}
	})

	t.Run("M06 M07 excessive creators rejected and canceled context aborts XML parse", func(t *testing.T) {
		var sb strings.Builder
		sb.WriteString(`<OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><GetRecord><record><header><identifier>oai:digital.csic.es:10261/1</identifier></header><metadata><oai_dc:dc xmlns:oai_dc="http://www.openarchives.org/OAI/2.0/oai_dc/" xmlns:dc="http://purl.org/dc/elements/1.1/">`)
		for i := 0; i < 600; i++ {
			fmt.Fprintf(&sb, `<dc:creator>Author %d</dc:creator>`, i)
		}
		sb.WriteString(`</oai_dc:dc></metadata></record></GetRecord></OAI-PMH>`)
		data := []byte(sb.String())

		if _, _, _, err := ParseOAIGetRecord(data, PrefixOAIDC); err == nil {
			t.Fatal("expected > 500 creators rejected by per-field budget")
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, _, _, err := ParseOAIGetRecordContext(ctx, data, "", PrefixOAIDC); !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled on pre-canceled parse, got %v", err)
		}
	})

	t.Run("L04 partial ListRecords page distinguishes received, skipped, valid, and returned", func(t *testing.T) {
		xmlData := `<OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><ListRecords><record><header></header></record><record><header><identifier>oai:digital.csic.es:10261/1</identifier></header><metadata><oai_dc:dc xmlns:oai_dc="http://www.openarchives.org/OAI/2.0/oai_dc/" xmlns:dc="http://purl.org/dc/elements/1.1/"><dc:title>Valid</dc:title></oai_dc:dc></metadata></record></ListRecords></OAI-PMH>`
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(xmlData))
		}))
		defer srv.Close()

		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0), WithMinInterval(0))
		res, err := c.Harvest(context.Background(), HarvestOptions{MetadataPrefix: PrefixOAIDC})
		if err != nil {
			t.Fatalf("Harvest: %v", err)
		}
		if res.ReceivedInPage != 2 || res.SkippedMalformed != 1 || res.TotalInPage != 1 || res.Count != 1 {
			t.Fatalf("expected received=2 skipped=1 valid=1 count=1, got %+v", res)
		}
	})
}
