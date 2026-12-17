package csic

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const sampleOpenSearchAtom = `<?xml version="1.0" encoding="UTF-8"?>
<feed xmlns="http://www.w3.org/2005/Atom" xmlns:dc="http://purl.org/dc/elements/1.1/" xmlns:opensearch="http://a9.com/-/spec/opensearch/1.1/">
  <title>DIGITAL.CSIC</title>
  <updated>2026-12-17T19:24:19Z</updated>
  <opensearch:itemsPerPage>6</opensearch:itemsPerPage>
  <opensearch:totalResults>53668</opensearch:totalResults>
  <opensearch:startIndex>1</opensearch:startIndex>
  <entry>
    <title>Field guide to improve crop water productivity</title>
    <link href="http://hdl.handle.net/10261/237761" rel="alternate"/>
    <author><name>Salman, Maher</name></author>
    <author><name>Fereres Castiel, Elías</name></author>
    <id>http://hdl.handle.net/10261/237761</id>
    <updated>2025-06-26T12:53:29Z</updated>
    <published>2021-04-13T07:40:03Z</published>
    <summary type="text">Summary of water productivity.</summary>
    <dc:date>2021-04-13T07:40:03Z</dc:date>
  </entry>
  <entry>
    <title>Water in Spain</title>
    <link href="http://hdl.handle.net/10261/277257" rel="alternate"/>
    <author><name>Fornés Azcoiti, Juan María</name></author>
    <id>http://hdl.handle.net/10261/277257</id>
    <updated>2022-10-11T07:26:36Z</updated>
    <published>2022-08-25T10:02:10Z</published>
    <summary type="text">Water policy shifts.</summary>
    <dc:date>2022-08-25T10:02:10Z</dc:date>
  </entry>
</feed>`

const sampleOAIDCGetRecord = `<?xml version="1.0" encoding="UTF-8"?>
<OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/">
  <responseDate>2026-12-17T19:24:22Z</responseDate>
  <request verb="GetRecord" identifier="oai:digital.csic.es:10261/1399" metadataPrefix="oai_dc">https://digital.csic.es/dspace-oai/request</request>
  <GetRecord>
    <record>
      <header>
        <identifier>oai:digital.csic.es:10261/1399</identifier>
        <datestamp>2021-12-27T15:35:21Z</datestamp>
        <setSpec>com_10261_25</setSpec>
        <setSpec>col_10261_278</setSpec>
      </header>
      <metadata>
        <oai_dc:dc xmlns:oai_dc="http://www.openarchives.org/OAI/2.0/oai_dc/" xmlns:dc="http://purl.org/dc/elements/1.1/">
          <dc:title>An analysis of the Sargasso Sea resource</dc:title>
          <dc:creator>Tress, Michael L.</dc:creator>
          <dc:creator>Valencia, Alfonso</dc:creator>
          <dc:subject>Genomics</dc:subject>
          <dc:description>Environmental sequencing analysis.</dc:description>
          <dc:date>2006-04-19</dc:date>
          <dc:type>info:eu-repo/semantics/article</dc:type>
          <dc:identifier>http://dx.doi.org/10.13039/501100003329</dc:identifier>
          <dc:identifier>http://hdl.handle.net/10261/1399</dc:identifier>
          <dc:identifier>10.1186/1471-2105-7-213</dc:identifier>
          <dc:language>en</dc:language>
          <dc:relation>#PLACEHOLDER_PARENT_METADATA_VALUE#</dc:relation>
          <dc:relation>https://doi.org/10.1186/1471-2105-7-213</dc:relation>
          <dc:rights>info:eu-repo/semantics/openAccess</dc:rights>
          <dc:publisher>BioMed Central</dc:publisher>
        </oai_dc:dc>
      </metadata>
    </record>
  </GetRecord>
</OAI-PMH>`

const sampleDataCiteGetRecord = `<?xml version="1.0" encoding="UTF-8"?>
<OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/">
  <responseDate>2026-12-17T19:24:25Z</responseDate>
  <GetRecord>
    <record>
      <header>
        <identifier>oai:digital.csic.es:10261/1399</identifier>
        <datestamp>2021-12-27T15:35:21Z</datestamp>
        <setSpec>com_10261_25</setSpec>
      </header>
      <metadata>
        <resource xmlns="http://datacite.org/schema/kernel-4">
          <identifier>http://hdl.handle.net/10261/1399</identifier>
          <alternateIdentifiers>
            <alternateIdentifier identifierType="DOI">10.1186/1471-2105-7-213</alternateIdentifier>
            <alternateIdentifier alternateIdentifierType="DCSIC">3</alternateIdentifier>
          </alternateIdentifiers>
          <titles>
            <title xml:lang="en">An analysis of the Sargasso Sea resource</title>
          </titles>
          <publisher>BioMed Central</publisher>
          <publicationYear>2006</publicationYear>
          <resourceType resourceTypeGeneral="JournalArticle">artículo</resourceType>
          <creators>
            <creator><creatorName>Tress, Michael L.</creatorName></creator>
          </creators>
          <dates>
            <date dateType="Issued">2006-04-19</date>
          </dates>
          <descriptions>
            <description descriptionType="Abstract">Sargasso Sea abstract.</description>
          </descriptions>
          <rightsList>
            <rights rightsURI="http://creativecommons.org/licenses/by/2.0/">openAccess</rights>
          </rightsList>
        </resource>
      </metadata>
    </record>
  </GetRecord>
</OAI-PMH>`

const sampleSiteRSS = `<?xml version="1.0" encoding="UTF-8"?>
<rss xmlns:dc="http://purl.org/dc/elements/1.1/" version="2.0">
  <channel>
    <title>DIGITAL.CSIC</title>
    <pubDate>Thu, 17 Dec 2026 13:06:04 GMT</pubDate>
    <dc:date>2026-12-17T13:06:04Z</dc:date>
    <item>
      <title>Criptoanálisis de FAESTv2 por canal lateral</title>
      <link>http://hdl.handle.net/10261/453425</link>
      <description>Título: Criptoanálisis
Autor: Contreras Alcalá, Fernando; Hernández-Álvarez, Luis
Resumen: Estudio de canal lateral.</description>
      <pubDate>Thu, 17 Dec 2026 12:55:31 GMT</pubDate>
      <guid isPermaLink="false">http://hdl.handle.net/10261/453425</guid>
      <dc:date>2026-12-17T12:55:31Z</dc:date>
    </item>
    <item>
      <title>Marine Genomics in Iberia</title>
      <link>http://hdl.handle.net/10261/453426</link>
      <description>Resumen: Marine ecology study.</description>
      <pubDate>Thu, 17 Dec 2026 13:05:12 GMT</pubDate>
      <guid isPermaLink="false">http://hdl.handle.net/10261/453426</guid>
      <dc:date>2026-12-17T13:05:12Z</dc:date>
    </item>
  </channel>
</rss>`

const sampleListSets = `<?xml version="1.0" encoding="UTF-8"?>
<OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/">
  <responseDate>2026-12-17T19:24:37Z</responseDate>
  <ListSets>
    <set><setSpec>com_10261_11</setSpec><setName>Misión Biológica de Galicia (MBG)</setName></set>
    <set><setSpec>col_10261_278</setSpec><setName>Artículos de investigación</setName></set>
    <resumptionToken completeListSize="950" cursor="0">////100</resumptionToken>
  </ListSets>
</OAI-PMH>`

const sampleListRecords = `<?xml version="1.0" encoding="UTF-8"?>
<OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/">
  <responseDate>2026-12-17T19:24:40Z</responseDate>
  <ListRecords>
    <record>
      <header>
        <identifier>oai:digital.csic.es:10261/240964</identifier>
        <datestamp>2025-12-01T10:00:00Z</datestamp>
        <setSpec>com_10261_123</setSpec>
      </header>
      <metadata>
        <oai_dc:dc xmlns:oai_dc="http://www.openarchives.org/OAI/2.0/oai_dc/" xmlns:dc="http://purl.org/dc/elements/1.1/">
          <dc:title>Oceanographic Paper</dc:title>
          <dc:creator>Smith, Jane</dc:creator>
          <dc:identifier>10.1016/j.dsr.2021.103533</dc:identifier>
          <dc:rights>info:eu-repo/semantics/closedAccess</dc:rights>
        </oai_dc:dc>
      </metadata>
    </record>
    <record>
      <header status="deleted">
        <identifier>oai:digital.csic.es:10261/999999</identifier>
        <datestamp>2025-12-01T12:00:00Z</datestamp>
      </header>
    </record>
    <record>
      <header>
        <identifier>oai:digital.csic.es:10261/241063</identifier>
        <datestamp>2025-12-02T10:26:36Z</datestamp>
      </header>
      <metadata>
        <oai_dc:dc xmlns:oai_dc="http://www.openarchives.org/OAI/2.0/oai_dc/" xmlns:dc="http://purl.org/dc/elements/1.1/">
          <dc:title>No Rights Declared Item</dc:title>
        </oai_dc:dc>
      </metadata>
    </record>
    <resumptionToken completeListSize="257" cursor="0">oai_dc/2025-12-01T00:00:00Z/2025-12-02T00:00:00Z//100</resumptionToken>
  </ListRecords>
</OAI-PMH>`

const sampleIdentify = `<?xml version="1.0" encoding="UTF-8"?>
<OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/">
  <responseDate>2026-12-17T19:25:00Z</responseDate>
  <Identify>
    <repositoryName>DIGITAL.CSIC</repositoryName>
    <baseURL>https://digital.csic.es/dspace-oai/request</baseURL>
    <protocolVersion>2.0</protocolVersion>
    <adminEmail>digital.csic@bib.csic.es</adminEmail>
    <earliestDatestamp>2007-01-01T00:00:00Z</earliestDatestamp>
    <deletedRecord>transient</deletedRecord>
    <granularity>YYYY-MM-DDThh:mm:ssZ</granularity>
  </Identify>
</OAI-PMH>`

func TestNormalizeRecordIdentifier(t *testing.T) {
	tests := []struct {
		name       string
		in         string
		wantHandle string
		wantOAI    string
		wantErr    bool
	}{
		{name: "short handle", in: "10261/1399", wantHandle: "10261/1399", wantOAI: "oai:digital.csic.es:10261/1399"},
		{name: "hdl prefix", in: "hdl:10261/1399", wantHandle: "10261/1399", wantOAI: "oai:digital.csic.es:10261/1399"},
		{name: "http handle url", in: "http://hdl.handle.net/10261/1399", wantHandle: "10261/1399", wantOAI: "oai:digital.csic.es:10261/1399"},
		{name: "https handle url", in: "https://hdl.handle.net/10261/1399", wantHandle: "10261/1399", wantOAI: "oai:digital.csic.es:10261/1399"},
		{name: "digital csic handle url", in: "https://digital.csic.es/handle/10261/1399", wantHandle: "10261/1399", wantOAI: "oai:digital.csic.es:10261/1399"},
		{name: "oai id", in: "oai:digital.csic.es:10261/1399", wantHandle: "10261/1399", wantOAI: "oai:digital.csic.es:10261/1399"},
		{name: "empty", in: "   ", wantErr: true},
		{name: "wrong prefix", in: "10262/1399", wantErr: true},
		{name: "leading zero id", in: "10261/01399", wantErr: true},
		{name: "query injection", in: "https://hdl.handle.net/10261/1399?foo=bar", wantErr: true},
		{name: "fragment", in: "10261/1399#top", wantErr: true},
		{name: "path traversal", in: "10261/1399/../1", wantErr: true},
		{name: "unknown host", in: "https://example.com/10261/1399", wantErr: true},
		{name: "control char", in: "10261/1399\x00", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h, oai, err := NormalizeRecordIdentifier(tt.in)
			if tt.wantErr {
				var ve *ValidationError
				if !errors.As(err, &ve) {
					t.Fatalf("expected ValidationError for %q, got %v", tt.in, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error for %q: %v", tt.in, err)
			}
			if h != tt.wantHandle || oai != tt.wantOAI {
				t.Fatalf("got (%q, %q), want (%q, %q)", h, oai, tt.wantHandle, tt.wantOAI)
			}
		})
	}
}

func TestValidateLoopbackBaseURL(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		want    string
		wantErr bool
	}{
		{name: "localhost", raw: "http://localhost:8080/", want: "http://localhost:8080"},
		{name: "mixed case localhost canonicalized", raw: "HTTP://LOCALHOST:9090", want: "http://localhost:9090"},
		{name: "ipv4 loopback", raw: "http://127.0.0.1:18080", want: "http://127.0.0.1:18080"},
		{name: "ipv6 loopback", raw: "http://[::1]:8443", want: "http://[::1]:8443"},
		{name: "blank fails closed", raw: "   ", wantErr: true},
		{name: "remote host rejected", raw: "https://digital.csic.es", wantErr: true},
		{name: "userinfo rejected", raw: "http://user:pass@127.0.0.1:8080", wantErr: true},
		{name: "query rejected", raw: "http://127.0.0.1:8080?a=1", wantErr: true},
		{name: "fragment rejected", raw: "http://127.0.0.1:8080#x", wantErr: true},
		{name: "empty port rejected", raw: "http://localhost:", wantErr: true},
		{name: "unbracketed ipv6 rejected", raw: "http://::1", wantErr: true},
		{name: "zone id rejected", raw: "http://[::1%25lo]:8080", wantErr: true},
		{name: "invalid scheme", raw: "ftp://localhost:21", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ValidateLoopbackBaseURL(tt.raw)
			if tt.wantErr {
				var ve *ValidationError
				if !errors.As(err, &ve) {
					t.Fatalf("expected ValidationError for %q, got %v", tt.raw, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error for %q: %v", tt.raw, err)
			}
			if got != tt.want {
				t.Fatalf("got %q, want %q", got, tt.want)
			}
		})
	}
}

func TestLoopbackMixedCaseLocalhostIgnoresHTTPProxy(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == PathSiteRSS {
			_, _ = w.Write([]byte(sampleSiteRSS))
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	// Replace 127.0.0.1 with mixed-case LOCALHOST and point HTTP_PROXY at a dead blackhole.
	mixedURL := strings.Replace(srv.URL, "127.0.0.1", "LOCALHOST", 1)
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")
	t.Setenv("HTTPS_PROXY", "http://127.0.0.1:1")

	c := NewClient(WithBaseURL(mixedURL), WithRetryDelay(0), WithMinInterval(0))
	res, err := c.Recent(context.Background(), RecentOptions{Limit: 10})
	if err != nil {
		t.Fatalf("expected loopback override to bypass HTTP_PROXY, got error: %v", err)
	}
	if res.Count != 2 {
		t.Fatalf("got %d items, want 2", res.Count)
	}
}

func TestClientSearchOpenSearchAndQuirks(t *testing.T) {
	var seenQuery string
	var seenUA string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenUA = r.Header.Get("User-Agent")
		seenQuery = r.URL.RawQuery
		if r.URL.Path == PathOpenSearch {
			_, _ = w.Write([]byte(sampleOpenSearchAtom))
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0), WithMinInterval(0), WithNowFunc(func() time.Time {
		return time.Date(2026, 12, 17, 20, 0, 0, 0, time.UTC)
	}))

	res, err := c.Search(context.Background(), SearchOptions{Query: "water", Start: 1, Limit: 5})
	if err != nil {
		t.Fatalf("Search error: %v", err)
	}
	if !strings.Contains(seenUA, "digital-csic-cli/0.1") {
		t.Fatalf("unexpected User-Agent: %q", seenUA)
	}
	if !strings.Contains(seenQuery, "rpp=6") || !strings.Contains(seenQuery, "format=atom") || !strings.Contains(seenQuery, "start=0") {
		t.Fatalf("unexpected OpenSearch query: %q", seenQuery)
	}
	if res.Start != 1 || res.WireStart != 0 || res.RequestedLimit != 5 || res.RequestedRPP != 6 || res.UpstreamCount != 2 || res.Returned != 2 {
		t.Fatalf("unexpected counts: start=%d wire_start=%d limit=%d rpp=%d upstream=%d returned=%d", res.Start, res.WireStart, res.RequestedLimit, res.RequestedRPP, res.UpstreamCount, res.Returned)
	}
	if res.TotalResults == nil || *res.TotalResults != 53668 {
		t.Fatalf("unexpected total_results: %v", res.TotalResults)
	}
	if res.Entries[0].Handle != "10261/237761" || res.Entries[0].OAIIdentifier != "oai:digital.csic.es:10261/237761" {
		t.Fatalf("unexpected entry[0]: %+v", res.Entries[0])
	}

	// Verify missing totalResults stays nil (never fabricated as 0).
	noTotalXML := `<?xml version="1.0" encoding="UTF-8"?><feed xmlns="http://www.w3.org/2005/Atom"><entry><title>Item</title><id>http://hdl.handle.net/10261/5</id></entry></feed>`
	parsed, err := ParseOpenSearchAtom([]byte(noTotalXML))
	if err != nil {
		t.Fatalf("ParseOpenSearchAtom: %v", err)
	}
	if parsed.TotalResults != nil {
		t.Fatalf("expected nil TotalResults when absent, got %d", *parsed.TotalResults)
	}
}

func TestClientRecordOAIDCAndDataCite(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != PathOAIPMH {
			http.NotFound(w, r)
			return
		}
		q := r.URL.Query()
		if q.Get("verb") != "GetRecord" {
			http.NotFound(w, r)
			return
		}
		switch q.Get("identifier") {
		case "oai:digital.csic.es:10261/1399":
			if q.Get("metadataPrefix") == PrefixDataCite {
				_, _ = w.Write([]byte(sampleDataCiteGetRecord))
				return
			}
			_, _ = w.Write([]byte(sampleOAIDCGetRecord))
			return
		case "oai:digital.csic.es:10261/404":
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><error code="idDoesNotExist">The given id does not exist</error></OAI-PMH>`))
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0), WithMinInterval(0))

	t.Run("oai_dc separates funder DOI and filters placeholder", func(t *testing.T) {
		res, err := c.Record(context.Background(), RecordOptions{ID: "https://hdl.handle.net/10261/1399", MetadataPrefix: PrefixOAIDC})
		if err != nil {
			t.Fatalf("Record oai_dc error: %v", err)
		}
		rec := res.Record
		if rec.DOI != "10.1186/1471-2105-7-213" {
			t.Fatalf("expected article DOI, got %q", rec.DOI)
		}
		if len(rec.FunderDOIs) != 1 || rec.FunderDOIs[0] != "10.13039/501100003329" {
			t.Fatalf("expected funder DOI separated, got %v", rec.FunderDOIs)
		}
		if rec.OpenAccess == nil || !*rec.OpenAccess || rec.AccessRights != "openAccess" {
			t.Fatalf("expected open_access=true, got %v / %q", rec.OpenAccess, rec.AccessRights)
		}
		for _, rel := range rec.Relations {
			if rel == dspacePlaceholder {
				t.Fatalf("DSpace placeholder should be filtered from relations")
			}
		}
	})

	t.Run("datacite extracts publication_year and rights_uris", func(t *testing.T) {
		res, err := c.Record(context.Background(), RecordOptions{ID: "10261/1399", MetadataPrefix: PrefixDataCite})
		if err != nil {
			t.Fatalf("Record datacite error: %v", err)
		}
		rec := res.Record
		if rec.PublicationYear == nil || *rec.PublicationYear != 2006 {
			t.Fatalf("expected publication_year=2006, got %v", rec.PublicationYear)
		}
		if rec.DOI != "10.1186/1471-2105-7-213" {
			t.Fatalf("expected DOI, got %q", rec.DOI)
		}
		if len(rec.RightsURIs) != 1 || rec.RightsURIs[0] != "http://creativecommons.org/licenses/by/2.0/" {
			t.Fatalf("unexpected rights_uris: %v", rec.RightsURIs)
		}
	})

	t.Run("idDoesNotExist maps to NotFoundError", func(t *testing.T) {
		_, err := c.Record(context.Background(), RecordOptions{ID: "10261/404"})
		var nf *NotFoundError
		if !errors.As(err, &nf) {
			t.Fatalf("expected NotFoundError, got %v", err)
		}
	})
}

func TestClientSetsHarvestAndResumptionTokenEncoding(t *testing.T) {
	var lastRawQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastRawQuery = r.URL.RawQuery
		q := r.URL.Query()
		switch q.Get("verb") {
		case "ListSets":
			if q.Get("resumptionToken") == "bad/tok" {
				_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><error code="badResumptionToken">Expired token</error></OAI-PMH>`))
				return
			}
			_, _ = w.Write([]byte(sampleListSets))
		case "ListRecords":
			if q.Get("from") == "1990-01-01" {
				_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><error code="noRecordsMatch">No records match</error></OAI-PMH>`))
				return
			}
			_, _ = w.Write([]byte(sampleListRecords))
		case "Identify":
			_, _ = w.Write([]byte(sampleIdentify))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0), WithMinInterval(0))

	t.Run("ListSets encodes slash as %2F and filters accent-insensitively", func(t *testing.T) {
		res, err := c.Sets(context.Background(), SetsOptions{ResumptionToken: "////100", Search: "biologica"})
		if err != nil {
			t.Fatalf("Sets error: %v", err)
		}
		if !strings.Contains(lastRawQuery, "resumptionToken=%2F%2F%2F%2F100") {
			t.Fatalf("expected URL-encoded slash %%2F in resumptionToken, got query %q", lastRawQuery)
		}
		if res.TotalInPage != 2 || res.Count != 1 || res.Sets[0].Kind != "community" {
			t.Fatalf("unexpected sets result: %+v", res)
		}
		if res.CompleteListSize == nil || *res.CompleteListSize != 950 {
			t.Fatalf("unexpected complete_list_size: %v", res.CompleteListSize)
		}
	})

	t.Run("badResumptionToken maps to ValidationError", func(t *testing.T) {
		_, err := c.Sets(context.Background(), SetsOptions{ResumptionToken: "bad/tok"})
		var ve *ValidationError
		if !errors.As(err, &ve) {
			t.Fatalf("expected ValidationError for badResumptionToken, got %v", err)
		}
	})

	t.Run("ListRecords preserves closedAccess, deleted, and nil open_access honestly", func(t *testing.T) {
		res, err := c.Harvest(context.Background(), HarvestOptions{
			MetadataPrefix: PrefixOAIDC,
			From:           "2025-12-01",
			Until:          "2025-12-02",
			Limit:          2,
		})
		if err != nil {
			t.Fatalf("Harvest error: %v", err)
		}
		if res.TotalInPage != 3 || res.Count != 2 {
			t.Fatalf("unexpected counts: total=%d count=%d", res.TotalInPage, res.Count)
		}
		if len(res.Warnings) == 0 {
			t.Fatalf("expected warning when slicing page with --limit while next_resumption_token is present")
		}
		if res.Records[0].OpenAccess == nil || *res.Records[0].OpenAccess {
			t.Fatalf("expected closedAccess -> open_access=false, got %v", res.Records[0].OpenAccess)
		}
		if !res.Records[1].Deleted {
			t.Fatalf("expected second record marked deleted=true")
		}

		// Without limit, third record has no dc:rights -> OpenAccess must be nil.
		full, err := c.Harvest(context.Background(), HarvestOptions{From: "2025-12-01", Until: "2025-12-02"})
		if err != nil {
			t.Fatalf("Harvest full error: %v", err)
		}
		if full.Records[2].OpenAccess != nil {
			t.Fatalf("expected nil open_access when rights absent, got %v", *full.Records[2].OpenAccess)
		}
	})

	t.Run("ListRecords rejects resumptionToken combined with other params pre-I/O", func(t *testing.T) {
		_, err := c.Harvest(context.Background(), HarvestOptions{
			ResumptionToken:        "oai_dc///100",
			MetadataPrefix:         PrefixOAIDC,
			MetadataPrefixExplicit: true,
		})
		var ve *ValidationError
		if !errors.As(err, &ve) {
			t.Fatalf("expected ValidationError for non-exclusive resumptionToken, got %v", err)
		}
	})

	t.Run("ListRecords rejects mismatched granularity or inverted dates pre-I/O", func(t *testing.T) {
		_, err := c.Harvest(context.Background(), HarvestOptions{From: "2025-12-01", Until: "2025-12-02T00:00:00Z"})
		var ve *ValidationError
		if !errors.As(err, &ve) {
			t.Fatalf("expected ValidationError for mismatched granularity, got %v", err)
		}
		_, err = c.Harvest(context.Background(), HarvestOptions{From: "2025-12-05", Until: "2025-12-01"})
		if !errors.As(err, &ve) {
			t.Fatalf("expected ValidationError for from > until, got %v", err)
		}
	})

	t.Run("noRecordsMatch maps to NotFoundError", func(t *testing.T) {
		_, err := c.Harvest(context.Background(), HarvestOptions{From: "1990-01-01", Until: "1990-01-02"})
		var nf *NotFoundError
		if !errors.As(err, &nf) {
			t.Fatalf("expected NotFoundError, got %v", err)
		}
	})

	t.Run("Identify parses repository metadata", func(t *testing.T) {
		idRes, err := c.Identify(context.Background())
		if err != nil {
			t.Fatalf("Identify error: %v", err)
		}
		if idRes.RepositoryName != "DIGITAL.CSIC" || idRes.ProtocolVersion != "2.0" {
			t.Fatalf("unexpected identify result: %+v", idRes)
		}
	})
}

func TestClientTransportHardening(t *testing.T) {
	t.Run("403 and 429 fail immediately with zero retries", func(t *testing.T) {
		for _, status := range []int{http.StatusForbidden, http.StatusTooManyRequests} {
			var hits atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				w.Header().Set("Retry-After", "30")
				w.WriteHeader(status)
			}))
			c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0), WithMinInterval(0))
			_, err := c.Recent(context.Background(), RecentOptions{})
			srv.Close()
			if hits.Load() != 1 {
				t.Fatalf("status %d: expected 1 attempt (0 retries), got %d", status, hits.Load())
			}
			var up *UpstreamError
			if !errors.As(err, &up) || !up.Blocked || up.StatusCode != status || up.RetryAfter != "30" {
				t.Fatalf("status %d: unexpected error %#v", status, err)
			}
		}
	})

	t.Run("503 with bounded Retry-After retries once and succeeds", func(t *testing.T) {
		var hits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if hits.Add(1) == 1 {
				w.Header().Set("Retry-After", "0")
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			_, _ = w.Write([]byte(sampleSiteRSS))
		}))
		defer srv.Close()

		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0), WithMinInterval(0))
		res, err := c.Recent(context.Background(), RecentOptions{})
		if err != nil {
			t.Fatalf("expected retry success, got %v", err)
		}
		if hits.Load() != 2 || res.Count != 2 {
			t.Fatalf("expected 2 hits and 2 items, got hits=%d count=%d", hits.Load(), res.Count)
		}
	})

	t.Run("503 with Retry-After > 5s does not retry", func(t *testing.T) {
		var hits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			w.Header().Set("Retry-After", "120")
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		defer srv.Close()

		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0), WithMinInterval(0))
		_, err := c.Recent(context.Background(), RecentOptions{})
		if hits.Load() != 1 {
			t.Fatalf("expected 1 attempt when Retry-After > 5s, got %d", hits.Load())
		}
		var up *UpstreamError
		if !errors.As(err, &up) || up.StatusCode != 503 {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("cross-origin redirect blocked without leaking target URL", func(t *testing.T) {
		secretTarget := "https://evil.example.invalid/secret-token-xyz"
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, secretTarget, http.StatusFound)
		}))
		defer srv.Close()

		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0), WithMinInterval(0))
		_, err := c.Recent(context.Background(), RecentOptions{})
		if err == nil {
			t.Fatal("expected redirect error")
		}
		if strings.Contains(err.Error(), "evil.example") || strings.Contains(err.Error(), "secret-token") {
			t.Fatalf("redirect error leaked target URL: %q", err.Error())
		}
	})

	t.Run("response body cap rejects oversized payload", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write(bytes.Repeat([]byte("a"), maxResponseBytes+10))
		}))
		defer srv.Close()

		c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0), WithMinInterval(0))
		_, err := c.Recent(context.Background(), RecentOptions{})
		var up *UpstreamError
		if !errors.As(err, &up) || !strings.Contains(up.Message, "safety limit") {
			t.Fatalf("expected safety limit UpstreamError, got %v", err)
		}
	})
}

func TestLiveDigitalCSIC(t *testing.T) {
	if os.Getenv("DIGITAL_CSIC_LIVE") != "1" {
		t.Skip("set DIGITAL_CSIC_LIVE=1 to run live integration tests against digital.csic.es")
	}
	if testing.Short() {
		t.Skip("skipping live tests in -short mode")
	}

	c := NewClient()
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	// Client automatically enforces >= 3s per-origin Crawl-delay between consecutive live calls.
	t0 := time.Now()
	t.Log("1/7 Live OpenSearch Atom (exact-title query -> 10261/1399 via wire start=0)...")
	exactRes, err := c.Search(ctx, SearchOptions{
		Query: `"An analysis of the Sargasso Sea resource and the consequences for database composition"`,
		Start: 1,
		Limit: 5,
	})
	if err != nil {
		t.Fatalf("live exact Search failed: %v", err)
	}
	if exactRes.Returned == 0 || exactRes.Entries[0].Handle != "10261/1399" {
		t.Fatalf("expected 10261/1399 on live exact-title search, got returned=%d entries=%+v", exactRes.Returned, exactRes.Entries)
	}
	t.Logf("Exact OpenSearch OK: returned=%d wire_start=%d first=%s", exactRes.Returned, exactRes.WireStart, exactRes.Entries[0].Handle)

	t.Log("2/7 Live OpenSearch Atom (water)...")
	sRes, err := c.Search(ctx, SearchOptions{Query: "water", Start: 1, Limit: 3})
	if err != nil {
		t.Fatalf("live Search failed: %v", err)
	}
	if elapsed := time.Since(t0); elapsed < 2900*time.Millisecond {
		t.Fatalf("expected Client built-in >= 3s pacing between live calls, elapsed=%v", elapsed)
	}
	if sRes.Returned == 0 || sRes.TotalResults == nil || *sRes.TotalResults <= 0 {
		t.Fatalf("unexpected live Search result: returned=%d total=%v", sRes.Returned, sRes.TotalResults)
	}
	t.Logf("OpenSearch OK: returned=%d total_results=%d first=%q (%s)", sRes.Returned, *sRes.TotalResults, sRes.Entries[0].Title, sRes.Entries[0].Handle)

	t.Log("3/7 Live OAI-PMH GetRecord 10261/324156 (oai_dc DOI accuracy)...")
	r324, err := c.Record(ctx, RecordOptions{ID: "10261/324156", MetadataPrefix: PrefixOAIDC})
	if err != nil {
		t.Fatalf("live Record 10261/324156 failed: %v", err)
	}
	if r324.Record.DOI != "10.1371/journal.pone.0203308" {
		t.Fatalf("live 10261/324156 wrong DOI: got %q (all=%v)", r324.Record.DOI, r324.Record.DOIs)
	}
	t.Logf("GetRecord 324156 OK: doi=%s dois=%v", r324.Record.DOI, r324.Record.DOIs)

	t.Log("4/7 Live OAI-PMH GetRecord 10261/1399 (oai_dc)...")
	rDC, err := c.Record(ctx, RecordOptions{ID: "10261/1399", MetadataPrefix: PrefixOAIDC})
	if err != nil {
		t.Fatalf("live Record oai_dc failed: %v", err)
	}
	if rDC.Record.Handle != "10261/1399" || rDC.Record.DOI != "10.1186/1471-2105-7-213" || rDC.Record.OpenAccess == nil || !*rDC.Record.OpenAccess {
		t.Fatalf("unexpected live Record oai_dc: %+v", rDC.Record)
	}
	t.Logf("GetRecord oai_dc OK: title=%q doi=%s open_access=%v", rDC.Record.Title, rDC.Record.DOI, *rDC.Record.OpenAccess)

	t.Log("5/7 Live OAI-PMH GetRecord 10261/1399 (datacite)...")
	rCite, err := c.Record(ctx, RecordOptions{ID: "https://hdl.handle.net/10261/1399", MetadataPrefix: PrefixDataCite})
	if err != nil {
		t.Fatalf("live Record datacite failed: %v", err)
	}
	if rCite.Record.PublicationYear == nil || *rCite.Record.PublicationYear != 2006 || rCite.Record.DOI != "10.1186/1471-2105-7-213" {
		t.Fatalf("unexpected live Record datacite: year=%v doi=%q", rCite.Record.PublicationYear, rCite.Record.DOI)
	}
	t.Logf("GetRecord datacite OK: year=%d doi=%s", *rCite.Record.PublicationYear, rCite.Record.DOI)

	t.Log("6/7 Live Site Recent RSS 2.0...")
	recRes, err := c.Recent(ctx, RecentOptions{Limit: 5})
	if err != nil {
		t.Fatalf("live Recent failed: %v", err)
	}
	if recRes.Count == 0 {
		t.Fatalf("expected non-empty live Recent feed")
	}
	t.Logf("Recent RSS OK: total=%d count=%d first=%q", recRes.TotalInFeed, recRes.Count, recRes.Items[0].Title)

	t.Log("7/7 Live OAI-PMH ListSets...")
	setsRes, err := c.Sets(ctx, SetsOptions{})
	if err != nil {
		t.Fatalf("live Sets failed: %v", err)
	}
	if setsRes.Count == 0 || setsRes.NextResumptionToken == "" {
		t.Fatalf("expected non-empty live Sets page with resumption token, got count=%d tok=%q", setsRes.Count, setsRes.NextResumptionToken)
	}
	t.Logf("ListSets OK: count=%d next_token=%q first=%s", setsRes.Count, setsRes.NextResumptionToken, setsRes.Sets[0].SetSpec)
}
