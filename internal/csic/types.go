package csic

import (
	"bytes"
	"fmt"
	"math"
	"math/big"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	// DefaultBaseURL is the official public Digital.CSIC origin.
	DefaultBaseURL = "https://digital.csic.es"

	// PathOpenSearch is the verified public DSpace OpenSearch Atom endpoint.
	PathOpenSearch = "/open-search/"

	// PathSiteRSS is the verified public site-wide recent items RSS 2.0 feed.
	PathSiteRSS = "/feed/rss_2.0/site"

	// PathOAIPMH is the verified public OAI-PMH 2.0 XML harvester endpoint.
	PathOAIPMH = "/dspace-oai/request"

	// Supported OAI-PMH metadata prefixes.
	PrefixOAIDC    = "oai_dc"
	PrefixDataCite = "datacite"

	// Source labels.
	SourceOpenSearch = "Digital.CSIC — OpenSearch Atom (digital.csic.es/open-search/)"
	SourceSiteRSS    = "Digital.CSIC — Site Recent RSS 2.0 (digital.csic.es/feed/rss_2.0/site)"
	SourceOAIPMH     = "Digital.CSIC — OAI-PMH 2.0 (digital.csic.es/dspace-oai/request)"

	// OpenSearchQuirkNote documents Digital.CSIC's observed OpenSearch pagination behavior honestly.
	OpenSearchQuirkNote = "Logical start=1 maps to wire start=0 so the first hit is not dropped; subsequent start values (>1) are forwarded directly. Digital.CSIC OpenSearch may return short or overlapping pages; start, wire_start, start_index, requested_limit, requested_rpp, upstream_count, and returned are reported separately without auto-crawling."

	// OAIPMHPageNote documents single-page harvesting behavior and per-process crawl pacing.
	OAIPMHPageNote = "Returns a single bounded OAI-PMH page without auto-pagination; pass next_resumption_token in a subsequent call to fetch the next page. Within a single process (CLI/MCP/Client), outbound requests to the same origin are paced to at least 3s apart (robots.txt Crawl-delay: 3)."
)

// ValidMetadataPrefixes lists supported OAI-PMH metadata formats.
var ValidMetadataPrefixes = []string{
	PrefixOAIDC,
	PrefixDataCite,
}

var (
	handlePathRe = regexp.MustCompile(`^10261/([1-9][0-9]{0,11})$`)
	doiStrictRe  = regexp.MustCompile(`^10\.[0-9]{4,9}/[^\s"'<>]+$`)
	setSpecRe    = regexp.MustCompile(`^[A-Za-z0-9\-_\.!~*'()]+(:[A-Za-z0-9\-_\.!~*'()]+)*$`)
)

// SearchResult is the normalized JSON response for OpenSearch queries.
type SearchResult struct {
	Query          string        `json:"query"`
	Start          int           `json:"start"`
	WireStart      int           `json:"wire_start"`
	RequestedLimit int           `json:"requested_limit"`
	RequestedRPP   int           `json:"requested_rpp"`
	RetrievedAt    string        `json:"retrieved_at"`
	FeedUpdated    string        `json:"feed_updated,omitempty"`
	TotalResults   *int          `json:"total_results,omitempty"`
	ItemsPerPage   *int          `json:"items_per_page,omitempty"`
	StartIndex     *int          `json:"start_index,omitempty"`
	UpstreamCount  int           `json:"upstream_count"`
	Returned       int           `json:"returned"`
	Entries        []SearchEntry `json:"entries"`
	Notes          []string      `json:"notes,omitempty"`
	Warnings       []string      `json:"warnings,omitempty"`
	Source         string        `json:"source"`
}

// SearchEntry represents one item from Digital.CSIC OpenSearch Atom.
type SearchEntry struct {
	Handle        string   `json:"handle,omitempty"`
	OAIIdentifier string   `json:"oai_identifier,omitempty"`
	Title         string   `json:"title"`
	Authors       []string `json:"authors,omitempty"`
	URL           string   `json:"url,omitempty"`
	Published     string   `json:"published,omitempty"`
	Updated       string   `json:"updated,omitempty"`
	DCDate        string   `json:"dc_date,omitempty"`
	Summary       string   `json:"summary,omitempty"`
	QualityNotes  []string `json:"quality_notes,omitempty"`
}

// RecordResult is the normalized JSON response for OAI-PMH GetRecord.
type RecordResult struct {
	RetrievedAt    string   `json:"retrieved_at"`
	ResponseDate   string   `json:"response_date,omitempty"`
	MetadataPrefix string   `json:"metadata_prefix"`
	Record         Record   `json:"record"`
	Warnings       []string `json:"warnings,omitempty"`
	Source         string   `json:"source"`
}

// Record represents one normalized OAI-PMH record (oai_dc or datacite).
type Record struct {
	OAIIdentifier   string   `json:"oai_identifier"`
	Handle          string   `json:"handle,omitempty"`
	URL             string   `json:"url,omitempty"`
	Datestamp       string   `json:"datestamp,omitempty"`
	Deleted         bool     `json:"deleted,omitempty"`
	Sets            []string `json:"sets,omitempty"`
	MetadataPrefix  string   `json:"metadata_prefix,omitempty"`
	Title           string   `json:"title,omitempty"`
	Titles          []string `json:"titles,omitempty"`
	Creators        []string `json:"creators,omitempty"`
	Contributors    []string `json:"contributors,omitempty"`
	Publisher       string   `json:"publisher,omitempty"`
	PublicationYear *int     `json:"publication_year,omitempty"`
	Dates           []string `json:"dates,omitempty"`
	ResourceTypes   []string `json:"resource_types,omitempty"`
	Subjects        []string `json:"subjects,omitempty"`
	Languages       []string `json:"languages,omitempty"`
	Descriptions    []string `json:"descriptions,omitempty"`
	DOI             string   `json:"doi,omitempty"`
	DOIs            []string `json:"dois,omitempty"`
	FunderDOIs      []string `json:"funder_dois,omitempty"`
	Identifiers     []string `json:"identifiers,omitempty"`
	Relations       []string `json:"relations,omitempty"`
	Rights          []string `json:"rights,omitempty"`
	RightsURIs      []string `json:"rights_uris,omitempty"`
	AccessRights    string   `json:"access_rights,omitempty"`
	OpenAccess      *bool    `json:"open_access,omitempty"`
	QualityNotes    []string `json:"quality_notes,omitempty"`
}

// RecentResult is the normalized JSON response for the site-wide RSS 2.0 recent items feed.
type RecentResult struct {
	RetrievedAt   string       `json:"retrieved_at"`
	FeedUpdated   string       `json:"feed_updated,omitempty"`
	Search        string       `json:"search,omitempty"`
	TotalInFeed   int          `json:"total_in_feed"`
	TotalMatching int          `json:"total_matching"`
	Count         int          `json:"count"`
	Items         []RecentItem `json:"items"`
	Warnings      []string     `json:"warnings,omitempty"`
	Source        string       `json:"source"`
}

// RecentItem represents one item from Digital.CSIC's site RSS 2.0 feed.
type RecentItem struct {
	Handle        string   `json:"handle,omitempty"`
	OAIIdentifier string   `json:"oai_identifier,omitempty"`
	Title         string   `json:"title"`
	Authors       []string `json:"authors,omitempty"`
	URL           string   `json:"url,omitempty"`
	Published     string   `json:"published,omitempty"`
	DCDate        string   `json:"dc_date,omitempty"`
	Description   string   `json:"description,omitempty"`
	QualityNotes  []string `json:"quality_notes,omitempty"`
}

// SetsResult is the normalized JSON response for OAI-PMH ListSets.
type SetsResult struct {
	RetrievedAt         string   `json:"retrieved_at"`
	ResponseDate        string   `json:"response_date,omitempty"`
	Search              string   `json:"search,omitempty"`
	CompleteListSize    *int     `json:"complete_list_size,omitempty"`
	Cursor              *int     `json:"cursor,omitempty"`
	ReceivedInPage      int      `json:"received_in_page"`
	SkippedInvalid      int      `json:"skipped_invalid,omitempty"`
	TotalInPage         int      `json:"total_in_page"`
	Count               int      `json:"count"`
	Sets                []Set    `json:"sets"`
	NextResumptionToken string   `json:"next_resumption_token,omitempty"`
	Notes               []string `json:"notes,omitempty"`
	Warnings            []string `json:"warnings,omitempty"`
	Source              string   `json:"source"`
}

// Set represents one CSIC community or collection returned by OAI-PMH ListSets.
type Set struct {
	SetSpec string `json:"set_spec"`
	SetName string `json:"set_name"`
	Kind    string `json:"kind,omitempty"`
}

// HarvestResult is the normalized JSON response for OAI-PMH ListRecords (single bounded page).
type HarvestResult struct {
	RetrievedAt         string   `json:"retrieved_at"`
	ResponseDate        string   `json:"response_date,omitempty"`
	MetadataPrefix      string   `json:"metadata_prefix,omitempty"`
	Set                 string   `json:"set,omitempty"`
	From                string   `json:"from,omitempty"`
	Until               string   `json:"until,omitempty"`
	CompleteListSize    *int     `json:"complete_list_size,omitempty"`
	Cursor              *int     `json:"cursor,omitempty"`
	ReceivedInPage      int      `json:"received_in_page"`
	SkippedMalformed    int      `json:"skipped_malformed,omitempty"`
	TotalInPage         int      `json:"total_in_page"`
	Count               int      `json:"count"`
	Records             []Record `json:"records"`
	NextResumptionToken string   `json:"next_resumption_token,omitempty"`
	Notes               []string `json:"notes,omitempty"`
	Warnings            []string `json:"warnings,omitempty"`
	Source              string   `json:"source"`
}

// IdentifyResult is the normalized response for OAI-PMH Identify.
type IdentifyResult struct {
	RetrievedAt       string   `json:"retrieved_at"`
	ResponseDate      string   `json:"response_date,omitempty"`
	RepositoryName    string   `json:"repository_name"`
	BaseURL           string   `json:"base_url,omitempty"`
	ProtocolVersion   string   `json:"protocol_version,omitempty"`
	EarliestDatestamp string   `json:"earliest_datestamp,omitempty"`
	DeletedRecord     string   `json:"deleted_record,omitempty"`
	Granularity       string   `json:"granularity,omitempty"`
	AdminEmails       []string `json:"admin_emails,omitempty"`
	Source            string   `json:"source"`
}

// SearchOptions configures an OpenSearch Atom query.
type SearchOptions struct {
	Query string
	Start int
	Limit int
}

// RecordOptions configures an OAI-PMH GetRecord query.
type RecordOptions struct {
	ID             string
	MetadataPrefix string
}

// RecentOptions configures filtering over the site-wide RSS 2.0 feed.
type RecentOptions struct {
	Search string
	Limit  int
}

// SetsOptions configures an OAI-PMH ListSets query.
type SetsOptions struct {
	ResumptionToken string
	Search          string
}

// HarvestOptions configures a single-page OAI-PMH ListRecords query.
type HarvestOptions struct {
	MetadataPrefix         string
	MetadataPrefixExplicit bool
	Set                    string
	From                   string
	Until                  string
	ResumptionToken        string
	Limit                  int
}

// ValidationError signals invalid caller arguments (CLI exit 2, MCP -32602).
type ValidationError struct {
	Message string
}

func (e *ValidationError) Error() string { return e.Message }

// NotFoundError signals OAI-PMH idDoesNotExist or noRecordsMatch (CLI exit 3, MCP not_found).
type NotFoundError struct {
	Message string
}

func (e *NotFoundError) Error() string { return e.Message }

// UpstreamError signals network, HTTP, rate-limit, redirect, or malformed upstream failures (CLI exit 1).
type UpstreamError struct {
	StatusCode int
	Blocked    bool
	RetryAfter string
	Message    string
}

func (e *UpstreamError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	if e.Blocked {
		return fmt.Sprintf("upstream rate-limited or blocked request (HTTP %d)", e.StatusCode)
	}
	return fmt.Sprintf("upstream error (HTTP %d)", e.StatusCode)
}

// HasControlChars reports whether s contains ASCII or C1 control characters.
func HasControlChars(s string) bool {
	for _, r := range s {
		if r < 0x20 || r == 0x7f || (r >= 0x80 && r <= 0x9f) {
			return true
		}
	}
	return false
}

// ValidateSearchOptions validates OpenSearch query options pre-I/O.
func ValidateSearchOptions(opts SearchOptions) (SearchOptions, error) {
	if !utf8.ValidString(opts.Query) {
		return opts, &ValidationError{Message: "query must be valid UTF-8"}
	}
	if utf8.RuneCountInString(opts.Query) > 500 {
		return opts, &ValidationError{Message: "query must not exceed 500 characters"}
	}
	if HasControlChars(opts.Query) {
		return opts, &ValidationError{Message: "query must not contain control characters"}
	}
	q := strings.TrimSpace(opts.Query)
	if q == "" {
		return opts, &ValidationError{Message: "query must not be empty"}
	}
	opts.Query = q

	if opts.Start == 0 {
		opts.Start = 1
	}
	if opts.Start < 1 || opts.Start > 100000 {
		return opts, &ValidationError{Message: "start must be an integer between 1 and 100000 (logical 1-based offset; start=1 maps to wire start=0)"}
	}

	if opts.Limit == 0 {
		opts.Limit = 10
	}
	if opts.Limit < 1 || opts.Limit > 100 {
		return opts, &ValidationError{Message: "limit must be an integer between 1 and 100"}
	}
	return opts, nil
}

// NormalizeRecordIdentifier validates and canonicalizes a Digital.CSIC record identifier
// from short handle ("10261/1399"), hdl prefix ("hdl:10261/1399"), handle URL
// ("http(s)://hdl.handle.net/10261/1399"), repository URL ("https://digital.csic.es/handle/10261/1399"),
// or OAI-PMH identifier ("oai:digital.csic.es:10261/1399").
// Error messages never echo raw URLs or potential credentials/tokens.
func NormalizeRecordIdentifier(raw string) (string, string, error) {
	if !utf8.ValidString(raw) {
		return "", "", &ValidationError{Message: "record identifier must be valid UTF-8"}
	}
	if utf8.RuneCountInString(raw) > 256 || HasControlChars(raw) {
		return "", "", &ValidationError{Message: "record identifier exceeds 256 characters or contains control characters"}
	}
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", "", &ValidationError{Message: "record identifier must not be empty"}
	}
	if strings.ContainsAny(s, " \t\r\n?#\\") {
		return "", "", &ValidationError{Message: "invalid record identifier: must not contain whitespace, query, fragment, or backslash"}
	}

	var candidate string
	lower := strings.ToLower(s)
	switch {
	case strings.HasPrefix(lower, "oai:digital.csic.es:"):
		candidate = s[len("oai:digital.csic.es:"):]
	case strings.HasPrefix(lower, "hdl:"):
		candidate = s[len("hdl:"):]
	case strings.HasPrefix(lower, "http://") || strings.HasPrefix(lower, "https://"):
		u, err := url.Parse(s)
		if err != nil || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
			return "", "", &ValidationError{Message: "invalid Digital.CSIC record URL: credentials, query parameters, and fragments are not permitted"}
		}
		host := strings.ToLower(u.Hostname())
		if u.Port() != "" {
			return "", "", &ValidationError{Message: "invalid Digital.CSIC record URL: unexpected port"}
		}
		p := strings.TrimPrefix(u.Path, "/")
		switch host {
		case "hdl.handle.net":
			candidate = p
		case "digital.csic.es":
			if !strings.HasPrefix(p, "handle/") {
				return "", "", &ValidationError{Message: "invalid Digital.CSIC record URL: expected /handle/10261/<id>"}
			}
			candidate = strings.TrimPrefix(p, "handle/")
		default:
			return "", "", &ValidationError{Message: "unsupported record URL host (expected hdl.handle.net or digital.csic.es)"}
		}
	default:
		candidate = s
	}

	if !handlePathRe.MatchString(candidate) {
		return "", "", &ValidationError{Message: "invalid Digital.CSIC identifier: expected handle 10261/<id>, handle URL, repository URL, or oai:digital.csic.es:10261/<id>"}
	}
	return candidate, "oai:digital.csic.es:" + candidate, nil
}

// ValidateMetadataPrefix validates the OAI-PMH metadataPrefix ("oai_dc" or "datacite").
func ValidateMetadataPrefix(raw string) (string, error) {
	if !utf8.ValidString(raw) {
		return "", &ValidationError{Message: "metadata format must be valid UTF-8"}
	}
	if HasControlChars(raw) {
		return "", &ValidationError{Message: "metadata format must not contain control characters"}
	}
	p := strings.TrimSpace(raw)
	if p == "" {
		return PrefixOAIDC, nil
	}
	switch p {
	case PrefixOAIDC, PrefixDataCite:
		return p, nil
	default:
		return "", &ValidationError{Message: fmt.Sprintf("invalid metadata format: supported formats are %s", strings.Join(ValidMetadataPrefixes, ", "))}
	}
}

// ValidateRecordOptions validates OAI-PMH GetRecord options pre-I/O.
func ValidateRecordOptions(opts RecordOptions) (RecordOptions, string, string, error) {
	handle, oaiID, err := NormalizeRecordIdentifier(opts.ID)
	if err != nil {
		return opts, "", "", err
	}
	prefix, err := ValidateMetadataPrefix(opts.MetadataPrefix)
	if err != nil {
		return opts, "", "", err
	}
	opts.ID = oaiID
	opts.MetadataPrefix = prefix
	return opts, handle, oaiID, nil
}

// ValidateRecentOptions validates site RSS filtering options pre-I/O.
func ValidateRecentOptions(opts RecentOptions) (RecentOptions, error) {
	if opts.Limit < 0 || opts.Limit > 500 {
		return opts, &ValidationError{Message: "limit must be an integer between 0 and 500"}
	}
	if opts.Search != "" {
		if !utf8.ValidString(opts.Search) {
			return opts, &ValidationError{Message: "search must be valid UTF-8"}
		}
		if utf8.RuneCountInString(opts.Search) > 256 || HasControlChars(opts.Search) {
			return opts, &ValidationError{Message: "search contains control characters or exceeds 256 characters"}
		}
		s := strings.TrimSpace(opts.Search)
		if s == "" {
			return opts, &ValidationError{Message: "search must not be blank"}
		}
		opts.Search = s
	}
	return opts, nil
}

// ValidateSetSpec validates an OAI-PMH 2.0 setSpec value against the OAI-PMH XSD setSpecType grammar pre-I/O.
func ValidateSetSpec(raw string) (string, error) {
	if !utf8.ValidString(raw) {
		return "", &ValidationError{Message: "set must be valid UTF-8"}
	}
	if utf8.RuneCountInString(raw) > 128 {
		return "", &ValidationError{Message: "set must not exceed 128 characters"}
	}
	if HasControlChars(raw) {
		return "", &ValidationError{Message: "set must not contain control characters"}
	}
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", &ValidationError{Message: "set must not be empty"}
	}
	if !setSpecRe.MatchString(s) {
		return "", &ValidationError{Message: "invalid setSpec: must consist of non-empty OAI-PMH segments ([A-Za-z0-9-_.!~*'()]) separated by single colons"}
	}
	return s, nil
}

// ValidateResumptionToken validates an opaque OAI-PMH resumptionToken pre-I/O without mutating its value.
func ValidateResumptionToken(raw string) (string, error) {
	if !utf8.ValidString(raw) {
		return "", &ValidationError{Message: "resumption_token must be valid UTF-8"}
	}
	if strings.TrimSpace(raw) == "" {
		return "", &ValidationError{Message: "resumption_token must not be empty"}
	}
	if utf8.RuneCountInString(raw) > 512 || len(raw) > 1024 {
		return "", &ValidationError{Message: "resumption_token must not exceed 512 characters"}
	}
	if HasControlChars(raw) {
		return "", &ValidationError{Message: "resumption_token must not contain control characters"}
	}
	return raw, nil
}

// ValidateSetsOptions validates OAI-PMH ListSets options pre-I/O.
func ValidateSetsOptions(opts SetsOptions) (SetsOptions, error) {
	if opts.ResumptionToken != "" {
		tok, err := ValidateResumptionToken(opts.ResumptionToken)
		if err != nil {
			return opts, err
		}
		opts.ResumptionToken = tok
	}
	if opts.Search != "" {
		if !utf8.ValidString(opts.Search) {
			return opts, &ValidationError{Message: "search must be valid UTF-8"}
		}
		if utf8.RuneCountInString(opts.Search) > 256 || HasControlChars(opts.Search) {
			return opts, &ValidationError{Message: "search contains control characters or exceeds 256 characters"}
		}
		s := strings.TrimSpace(opts.Search)
		if s == "" {
			return opts, &ValidationError{Message: "search must not be blank"}
		}
		opts.Search = s
	}
	return opts, nil
}

// ValidateOAIDate validates strict OAI-PMH date (YYYY-MM-DD) or UTC timestamp (YYYY-MM-DDTHH:MM:SSZ).
func ValidateOAIDate(raw, field string) (string, time.Time, bool, error) {
	if !utf8.ValidString(raw) {
		return "", time.Time{}, false, &ValidationError{Message: fmt.Sprintf("%s must be valid UTF-8", field)}
	}
	if utf8.RuneCountInString(raw) > 20 || HasControlChars(raw) {
		return "", time.Time{}, false, &ValidationError{Message: fmt.Sprintf("invalid %s: expected YYYY-MM-DD or YYYY-MM-DDTHH:MM:SSZ", field)}
	}
	s := strings.TrimSpace(raw)
	if len(s) == 10 {
		t, err := time.Parse("2006-01-02", s)
		if err != nil || t.Format("2006-01-02") != s {
			return "", time.Time{}, false, &ValidationError{Message: fmt.Sprintf("invalid %s: expected valid YYYY-MM-DD or YYYY-MM-DDTHH:MM:SSZ", field)}
		}
		return s, t.UTC(), false, nil
	}
	if len(s) == 20 && strings.HasSuffix(s, "Z") {
		t, err := time.Parse("2006-01-02T15:04:05Z", s)
		if err != nil || t.UTC().Format("2006-01-02T15:04:05Z") != s {
			return "", time.Time{}, false, &ValidationError{Message: fmt.Sprintf("invalid %s: expected valid YYYY-MM-DD or YYYY-MM-DDTHH:MM:SSZ", field)}
		}
		return s, t.UTC(), true, nil
	}
	return "", time.Time{}, false, &ValidationError{Message: fmt.Sprintf("invalid %s: expected YYYY-MM-DD or YYYY-MM-DDTHH:MM:SSZ", field)}
}

// ValidateHarvestOptions validates OAI-PMH ListRecords options pre-I/O, enforcing OAI-PMH 2.0
// exclusivity of resumptionToken and matching date granularities.
func ValidateHarvestOptions(opts HarvestOptions) (HarvestOptions, error) {
	if opts.Limit < 0 || opts.Limit > 100 {
		return opts, &ValidationError{Message: "limit must be an integer between 0 and 100"}
	}
	if opts.ResumptionToken != "" {
		if opts.MetadataPrefixExplicit || strings.TrimSpace(opts.Set) != "" || strings.TrimSpace(opts.From) != "" || strings.TrimSpace(opts.Until) != "" {
			return opts, &ValidationError{Message: "resumption_token is exclusive in OAI-PMH 2.0 and cannot be combined with format, set, from, or until"}
		}
		tok, err := ValidateResumptionToken(opts.ResumptionToken)
		if err != nil {
			return opts, err
		}
		opts.ResumptionToken = tok
		opts.MetadataPrefix = ""
		return opts, nil
	}

	prefix, err := ValidateMetadataPrefix(opts.MetadataPrefix)
	if err != nil {
		return opts, err
	}
	opts.MetadataPrefix = prefix

	if opts.Set != "" {
		spec, err := ValidateSetSpec(opts.Set)
		if err != nil {
			return opts, err
		}
		opts.Set = spec
	}

	var fromTime, untilTime time.Time
	var fromDT, untilDT bool
	if opts.From != "" {
		norm, t, isDT, err := ValidateOAIDate(opts.From, "from")
		if err != nil {
			return opts, err
		}
		opts.From = norm
		fromTime = t
		fromDT = isDT
	}
	if opts.Until != "" {
		norm, t, isDT, err := ValidateOAIDate(opts.Until, "until")
		if err != nil {
			return opts, err
		}
		opts.Until = norm
		untilTime = t
		untilDT = isDT
	}
	if opts.From != "" && opts.Until != "" {
		if fromDT != untilDT {
			return opts, &ValidationError{Message: "from and until must use the same OAI-PMH granularity (both YYYY-MM-DD or both YYYY-MM-DDTHH:MM:SSZ)"}
		}
		if fromTime.After(untilTime) {
			return opts, &ValidationError{Message: fmt.Sprintf("from (%s) must not be after until (%s)", opts.From, opts.Until)}
		}
	}
	return opts, nil
}

// ExtractHandle extracts a canonical Digital.CSIC handle ("10261/<id>") ONLY from recognized
// Digital.CSIC identifier forms (bare handle, hdl:, oai:digital.csic.es:, hdl.handle.net URL,
// or digital.csic.es/handle/ URL). It never manufactures handles from arbitrary substrings or
// foreign OAI authorities.
func ExtractHandle(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" || len(s) > 256 || HasControlChars(s) {
		return ""
	}
	if strings.ContainsAny(s, " \t\r\n?#\\") {
		return ""
	}
	lower := strings.ToLower(s)
	var candidate string
	switch {
	case strings.HasPrefix(lower, "oai:"):
		if !strings.HasPrefix(lower, "oai:digital.csic.es:") {
			return ""
		}
		candidate = s[len("oai:digital.csic.es:"):]
	case strings.HasPrefix(lower, "hdl:"):
		candidate = s[len("hdl:"):]
	case strings.HasPrefix(lower, "http://") || strings.HasPrefix(lower, "https://"):
		u, err := url.Parse(s)
		if err != nil || u.User != nil || u.Port() != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
			return ""
		}
		host := strings.ToLower(u.Hostname())
		p := strings.TrimPrefix(u.Path, "/")
		switch host {
		case "hdl.handle.net":
			candidate = p
		case "digital.csic.es":
			if !strings.HasPrefix(p, "handle/") {
				return ""
			}
			candidate = strings.TrimPrefix(p, "handle/")
		default:
			return ""
		}
	default:
		candidate = s
	}
	if !handlePathRe.MatchString(candidate) {
		return ""
	}
	return candidate
}

// isForeignOAIIdentifier reports whether raw is an OAI identifier belonging to an authority
// other than digital.csic.es.
func isForeignOAIIdentifier(raw string) bool {
	s := strings.ToLower(strings.TrimSpace(raw))
	return strings.HasPrefix(s, "oai:") && !strings.HasPrefix(s, "oai:digital.csic.es:")
}

// ExtractDOI extracts a normalized DOI ("10.xxxx/...") ONLY from canonical standalone DOI forms:
// bare DOI, doi:/urn:doi:/info:doi/ prefixes, or canonical http(s)://(dx.)?doi.org/<doi> URLs.
// Citations, unrelated publisher/printer URLs with query strings, and empty suffixes are rejected.
// Balanced parentheses/brackets/braces are preserved, and Crossref Funder Registry DOIs (10.13039/...)
// are flagged separately.
func ExtractDOI(raw string) (string, bool) {
	s := strings.TrimSpace(raw)
	if s == "" || HasControlChars(s) {
		return "", false
	}
	// Reject multiline or multi-word prose/citations; allow optional single space right after "doi:".
	lower := strings.ToLower(s)
	var candidate string
	switch {
	case strings.HasPrefix(lower, "doi:"):
		candidate = strings.TrimSpace(s[len("doi:"):])
	case strings.HasPrefix(lower, "urn:doi:"):
		candidate = strings.TrimSpace(s[len("urn:doi:"):])
	case strings.HasPrefix(lower, "info:doi/"):
		candidate = strings.TrimSpace(s[len("info:doi/"):])
	case strings.HasPrefix(lower, "http://") || strings.HasPrefix(lower, "https://"):
		if strings.ContainsAny(s, " \t\r\n") {
			return "", false
		}
		u, err := url.Parse(s)
		if err != nil || u.User != nil || u.Port() != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
			return "", false
		}
		host := strings.ToLower(u.Hostname())
		if host != "doi.org" && host != "dx.doi.org" {
			return "", false
		}
		candidate = strings.TrimPrefix(u.Path, "/")
	default:
		candidate = s
	}

	if candidate == "" || strings.ContainsAny(candidate, " \t\r\n?#") {
		return "", false
	}
	doi := trimUnmatchedDOITrailingPunct(candidate)
	if !doiStrictRe.MatchString(doi) {
		return "", false
	}
	slash := strings.IndexByte(doi, '/')
	if slash < 0 || slash+1 >= len(doi) {
		return "", false
	}
	suffix := doi[slash+1:]
	if !hasAlnum(suffix) {
		return "", false
	}
	isFunder := strings.HasPrefix(strings.ToLower(doi), "10.13039/")
	return doi, isFunder
}

func trimUnmatchedDOITrailingPunct(s string) string {
	for len(s) > 0 {
		last := s[len(s)-1]
		switch last {
		case '.', ',', ';':
			s = s[:len(s)-1]
		case ')':
			if strings.Count(s, ")") > strings.Count(s, "(") {
				s = s[:len(s)-1]
				continue
			}
			return s
		case ']':
			if strings.Count(s, "]") > strings.Count(s, "[") {
				s = s[:len(s)-1]
				continue
			}
			return s
		case '}':
			if strings.Count(s, "}") > strings.Count(s, "{") {
				s = s[:len(s)-1]
				continue
			}
			return s
		default:
			return s
		}
	}
	return s
}

func hasAlnum(s string) bool {
	for _, r := range s {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			return true
		}
	}
	return false
}

// FoldLatinSearch normalizes common Spanish/Latin precomposed and decomposed diacritics
// (including NFD combining marks U+0300..U+036F) to ASCII lowercase for accent-insensitive filtering.
func FoldLatinSearch(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range strings.ToLower(s) {
		if r >= 0x0300 && r <= 0x036f {
			continue
		}
		switch r {
		case 'á', 'à', 'ä', 'â', 'ã', 'å':
			b.WriteByte('a')
		case 'é', 'è', 'ë', 'ê':
			b.WriteByte('e')
		case 'í', 'ì', 'ï', 'î':
			b.WriteByte('i')
		case 'ó', 'ò', 'ö', 'ô', 'õ':
			b.WriteByte('o')
		case 'ú', 'ù', 'ü', 'û':
			b.WriteByte('u')
		case 'ñ':
			b.WriteByte('n')
		case 'ç':
			b.WriteByte('c')
		case 'ý', 'ÿ':
			b.WriteByte('y')
		default:
			if unicode.IsSpace(r) {
				b.WriteByte(' ')
			} else {
				b.WriteRune(r)
			}
		}
	}
	return strings.TrimSpace(b.String())
}

// ParseStrictBase10Int parses a strict base-10 integer (rejecting octal leading zeros,
// hex prefixes, underscores, and leading '+'). Error messages do not echo raw input.
func ParseStrictBase10Int(raw string) (int, error) {
	if !utf8.ValidString(raw) {
		return 0, fmt.Errorf("invalid base-10 integer")
	}
	s := strings.TrimSpace(raw)
	if len(s) == 0 || len(s) > 20 {
		return 0, fmt.Errorf("invalid base-10 integer")
	}
	i := 0
	if s[0] == '-' {
		i = 1
		if i >= len(s) {
			return 0, fmt.Errorf("invalid base-10 integer")
		}
	}
	if s[i] == '0' && len(s) > i+1 {
		return 0, fmt.Errorf("leading zeros are not allowed in integer")
	}
	for j := i; j < len(s); j++ {
		if s[j] < '0' || s[j] > '9' {
			return 0, fmt.Errorf("invalid base-10 integer")
		}
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil || v < math.MinInt || v > math.MaxInt {
		return 0, fmt.Errorf("integer out of range")
	}
	return int(v), nil
}

// ParseExactJSONInt64 validates strict RFC 8259 JSON number grammar and parses an exact
// int64 without float64 precision loss, underflow-to-zero, or overflow wrap.
func ParseExactJSONInt64(trimmed []byte) (int64, error) {
	if len(trimmed) == 0 || len(trimmed) > 64 {
		return 0, fmt.Errorf("invalid integer token")
	}
	if !isStrictJSONNumber(trimmed) {
		return 0, fmt.Errorf("expected valid JSON number")
	}
	if !bytes.ContainsAny(trimmed, ".eE") {
		v, err := strconv.ParseInt(string(trimmed), 10, 64)
		if err != nil {
			return 0, fmt.Errorf("integer out of range")
		}
		return v, nil
	}
	s := string(trimmed)
	if idx := strings.IndexAny(s, "eE"); idx >= 0 {
		exp, err := strconv.Atoi(s[idx+1:])
		if err != nil || exp > 30 || exp < -30 {
			return 0, fmt.Errorf("integer exponent out of supported range")
		}
	}
	rat, ok := new(big.Rat).SetString(s)
	if !ok {
		return 0, fmt.Errorf("invalid numeric token")
	}
	if !rat.IsInt() {
		return 0, fmt.Errorf("number is not an integer")
	}
	num := rat.Num()
	if !num.IsInt64() {
		return 0, fmt.Errorf("integer out of range")
	}
	return num.Int64(), nil
}

func isStrictJSONNumber(b []byte) bool {
	i := 0
	n := len(b)
	if i < n && b[i] == '-' {
		i++
	}
	if i >= n {
		return false
	}
	if b[i] == '0' {
		i++
	} else if b[i] >= '1' && b[i] <= '9' {
		for i < n && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	} else {
		return false
	}
	if i < n && b[i] == '.' {
		i++
		if i >= n || b[i] < '0' || b[i] > '9' {
			return false
		}
		for i < n && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	}
	if i < n && (b[i] == 'e' || b[i] == 'E') {
		i++
		if i < n && (b[i] == '+' || b[i] == '-') {
			i++
		}
		if i >= n || b[i] < '0' || b[i] > '9' {
			return false
		}
		for i < n && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	}
	return i == n
}
