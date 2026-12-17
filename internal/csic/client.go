package csic

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	defaultHTTPTimeout = 25 * time.Second
	defaultRetryDelay  = 500 * time.Millisecond
	maxRetryAfterSecs  = 5
	maxRetryAfterDelay = time.Duration(maxRetryAfterSecs) * time.Second
	maxRedirects       = 4
	maxResponseBytes   = 16 << 20 // 16 MiB bounded body cap
	userAgent          = "digital-csic-cli/0.1 (+https://github.com/AbrahamCete/digital-csic-cli)"
)

type nonRetryableError struct {
	err error
}

func (e *nonRetryableError) Error() string { return e.err.Error() }
func (e *nonRetryableError) Unwrap() error { return e.err }

// ClientOption configures a Client.
type ClientOption func(*Client)

// WithBaseURL overrides the upstream origin (loopback-only when coming from DIGITAL_CSIC_BASE_URL).
func WithBaseURL(raw string) ClientOption {
	return func(c *Client) {
		trimmed := strings.TrimRight(strings.TrimSpace(raw), "/")
		if canonical, err := ValidateLoopbackBaseURL(trimmed); err == nil {
			c.baseURL = canonical
			c.loopbackOnly = true
			return
		}
		c.baseURL = trimmed
	}
}

// WithHTTPClient injects a custom *http.Client (tests/custom transport).
func WithHTTPClient(hc *http.Client) ClientOption {
	return func(c *Client) {
		if hc != nil {
			c.httpClient = hc
		}
	}
}

// WithRetryDelay overrides transient retry backoff (0 disables sleep in tests).
func WithRetryDelay(d time.Duration) ClientOption {
	return func(c *Client) {
		if d >= 0 {
			c.retryDelay = d
		}
	}
}

// WithNowFunc overrides the current clock for deterministic tests.
func WithNowFunc(fn func() time.Time) ClientOption {
	return func(c *Client) {
		if fn != nil {
			c.nowFunc = fn
		}
	}
}

func equalFoldASCII(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		ca, cb := a[i], b[i]
		if ca >= 'A' && ca <= 'Z' {
			ca += 'a' - 'A'
		}
		if cb >= 'A' && cb <= 'Z' {
			cb += 'a' - 'A'
		}
		if ca != cb {
			return false
		}
	}
	return true
}

// ValidateLoopbackBaseURL strictly validates and canonicalizes a DIGITAL_CSIC_BASE_URL override
// for local testing only. Rejects empty/whitespace, non-loopback hosts, Unicode lookalikes,
// unbracketed IPv6 authorities, userinfo, queries, fragments, IPv6 zone IDs, and empty ports,
// and lowercases scheme and host so mixed-case LOCALHOST never bypasses proxy/dialer policy.
func ValidateLoopbackBaseURL(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", &ValidationError{Message: "DIGITAL_CSIC_BASE_URL must not be empty"}
	}
	if strings.Contains(trimmed, "#") {
		return "", &ValidationError{Message: "DIGITAL_CSIC_BASE_URL must not contain a fragment"}
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return "", &ValidationError{Message: "DIGITAL_CSIC_BASE_URL is not a valid URL"}
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", &ValidationError{Message: "DIGITAL_CSIC_BASE_URL must use http or https"}
	}
	if u.User != nil {
		return "", &ValidationError{Message: "DIGITAL_CSIC_BASE_URL must not include credentials"}
	}
	if u.RawQuery != "" || u.ForceQuery {
		return "", &ValidationError{Message: "DIGITAL_CSIC_BASE_URL must not include query parameters"}
	}
	if u.Fragment != "" {
		return "", &ValidationError{Message: "DIGITAL_CSIC_BASE_URL must not include a fragment"}
	}
	if u.Host == "" {
		return "", &ValidationError{Message: "DIGITAL_CSIC_BASE_URL must include a loopback host"}
	}
	if strings.HasSuffix(u.Host, ":") {
		return "", &ValidationError{Message: "DIGITAL_CSIC_BASE_URL must not contain an empty port"}
	}
	if strings.Count(u.Host, ":") > 1 && !strings.HasPrefix(u.Host, "[") {
		return "", &ValidationError{Message: "DIGITAL_CSIC_BASE_URL IPv6 addresses must be enclosed in brackets"}
	}
	host := u.Hostname()
	port := u.Port()
	if port != "" {
		p, err := ParseStrictBase10Int(port)
		if err != nil || p < 1 || p > 65535 {
			return "", &ValidationError{Message: "DIGITAL_CSIC_BASE_URL has an invalid port"}
		}
	}
	if !isLoopbackHost(host) {
		return "", &ValidationError{Message: "DIGITAL_CSIC_BASE_URL is restricted to loopback hosts (localhost, 127.0.0.1, ::1)"}
	}
	u.Scheme = scheme
	canonHost := strings.ToLower(host)
	if port != "" {
		u.Host = net.JoinHostPort(canonHost, port)
	} else if strings.Contains(canonHost, ":") {
		u.Host = "[" + canonHost + "]"
	} else {
		u.Host = canonHost
	}
	return strings.TrimRight(u.String(), "/"), nil
}

func isLoopbackHost(host string) bool {
	if equalFoldASCII(host, "localhost") {
		return true
	}
	if strings.Contains(host, "%") {
		return false
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// Client is a hardened read-only HTTP GET client for Digital.CSIC public XML protocols.
type Client struct {
	baseURL      string
	loopbackOnly bool
	httpClient   *http.Client
	retryDelay   time.Duration
	nowFunc      func() time.Time
}

// NewClient constructs a hardened read-only Digital.CSIC client.
func NewClient(opts ...ClientOption) *Client {
	c := &Client{
		baseURL:    DefaultBaseURL,
		retryDelay: defaultRetryDelay,
		nowFunc:    time.Now,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	if c.httpClient == nil {
		tr := http.DefaultTransport.(*http.Transport).Clone()
		if c.loopbackOnly {
			tr.Proxy = nil
			tr.DialContext = makeLoopbackDialContext()
		}
		c.httpClient = &http.Client{
			Transport:     tr,
			CheckRedirect: makeRedirectChecker(c.baseURL),
		}
	} else {
		cloned := *c.httpClient
		cloned.CheckRedirect = makeRedirectChecker(c.baseURL)
		if c.loopbackOnly {
			if tr, ok := cloned.Transport.(*http.Transport); ok && tr != nil {
				trCopy := tr.Clone()
				trCopy.Proxy = nil
				trCopy.DialContext = makeLoopbackDialContext()
				cloned.Transport = trCopy
			}
		}
		c.httpClient = &cloned
	}
	return c
}

func makeLoopbackDialContext() func(ctx context.Context, network, addr string) (net.Conn, error) {
	dialer := &net.Dialer{
		Timeout:   15 * time.Second,
		KeepAlive: 30 * time.Second,
	}
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, &nonRetryableError{err: &UpstreamError{Message: "loopback override blocked invalid dial address"}}
		}
		if !isLoopbackHost(host) {
			return nil, &nonRetryableError{err: &UpstreamError{Message: "loopback override blocked non-loopback dial target"}}
		}
		if ip := net.ParseIP(host); ip != nil {
			if !ip.IsLoopback() {
				return nil, &nonRetryableError{err: &UpstreamError{Message: "loopback override blocked non-loopback IP"}}
			}
			return dialer.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
		}
		ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
		if err != nil || len(ips) == 0 {
			return nil, &UpstreamError{Message: "failed to resolve loopback host"}
		}
		var firstErr error
		for _, ipAddr := range ips {
			if !ipAddr.IP.IsLoopback() {
				return nil, &nonRetryableError{err: &UpstreamError{Message: "loopback host resolved to non-loopback IP (blocked)"}}
			}
			conn, derr := dialer.DialContext(ctx, network, net.JoinHostPort(ipAddr.IP.String(), port))
			if derr == nil {
				return conn, nil
			}
			if firstErr == nil {
				firstErr = derr
			}
		}
		if firstErr != nil {
			return nil, firstErr
		}
		return nil, &nonRetryableError{err: &UpstreamError{Message: "no loopback address available"}}
	}
}

func canonicalPort(u *url.URL) string {
	if p := u.Port(); p != "" {
		return p
	}
	if equalFoldASCII(u.Scheme, "https") {
		return "443"
	}
	return "80"
}

// makeRedirectChecker enforces strict 3-tuple RFC 6454 origin parity (scheme, host, port)
// without leaking raw redirect destination URLs in error messages.
func makeRedirectChecker(baseRaw string) func(req *http.Request, via []*http.Request) error {
	baseU, _ := url.Parse(baseRaw)
	return func(req *http.Request, via []*http.Request) error {
		if len(via) > maxRedirects {
			return &nonRetryableError{err: &UpstreamError{Message: "upstream exceeded redirect limit"}}
		}
		orig := baseU
		if orig == nil && len(via) > 0 {
			orig = via[0].URL
		}
		if orig == nil || req.URL == nil {
			return &nonRetryableError{err: &UpstreamError{Message: "upstream redirect target could not be verified"}}
		}
		if !equalFoldASCII(orig.Scheme, req.URL.Scheme) {
			return &nonRetryableError{err: &UpstreamError{Message: "upstream attempted cross-scheme redirect (blocked)"}}
		}
		if !equalFoldASCII(orig.Hostname(), req.URL.Hostname()) || canonicalPort(orig) != canonicalPort(req.URL) {
			return &nonRetryableError{err: &UpstreamError{Message: "upstream attempted cross-origin redirect (blocked)"}}
		}
		if req.URL.User != nil {
			return &nonRetryableError{err: &UpstreamError{Message: "upstream redirect contained credentials (blocked)"}}
		}
		return nil
	}
}

// Search queries Digital.CSIC's OpenSearch Atom endpoint (single HTTP GET, no auto-pagination).
// Compensates for Digital.CSIC's verified rpp-1 quirk by requesting rpp = limit + 1 (capped at 100)
// while trimming to limit if upstream returns more and reporting all counts transparently.
func (c *Client) Search(ctx context.Context, opts SearchOptions) (*SearchResult, error) {
	opts, err := ValidateSearchOptions(opts)
	if err != nil {
		return nil, err
	}

	reqRPP := opts.Limit + 1
	if reqRPP > 100 {
		reqRPP = 100
	}

	q := url.Values{}
	q.Set("query", opts.Query)
	q.Set("start", strconv.Itoa(opts.Start))
	q.Set("rpp", strconv.Itoa(reqRPP))
	q.Set("format", "atom")

	endpoint := c.baseURL + PathOpenSearch + "?" + q.Encode()
	body, err := c.getBytes(ctx, endpoint, "application/atom+xml, application/xml, text/xml", "digital_csic_opensearch")
	if err != nil {
		return nil, err
	}
	fetchedAt := c.nowFunc().UTC()

	parsed, err := ParseOpenSearchAtom(body)
	if err != nil {
		return nil, err
	}

	entries := parsed.Entries
	if len(entries) > opts.Limit {
		entries = entries[:opts.Limit]
	}

	warnings := append([]string(nil), parsed.Warnings...)
	if opts.Limit == 100 && len(entries) == 99 && parsed.TotalResults != nil && *parsed.TotalResults >= opts.Start+99 {
		warnings = append(warnings, "Digital.CSIC OpenSearch returns at most rpp-1 entries (99 when rpp=100); request a second page with --start to retrieve subsequent items")
	}

	return &SearchResult{
		Query:          opts.Query,
		Start:          opts.Start,
		RequestedLimit: opts.Limit,
		RequestedRPP:   reqRPP,
		RetrievedAt:    fetchedAt.Format(time.RFC3339),
		FeedUpdated:    parsed.FeedUpdated,
		TotalResults:   parsed.TotalResults,
		ItemsPerPage:   parsed.ItemsPerPage,
		StartIndex:     parsed.StartIndex,
		Returned:       len(entries),
		Entries:        entries,
		Notes:          []string{OpenSearchQuirkNote},
		Warnings:       warnings,
		Source:         SourceOpenSearch,
	}, nil
}

// Record retrieves one Digital.CSIC record via OAI-PMH GetRecord (oai_dc or datacite).
func (c *Client) Record(ctx context.Context, opts RecordOptions) (*RecordResult, error) {
	opts, _, oaiID, err := ValidateRecordOptions(opts)
	if err != nil {
		return nil, err
	}

	q := url.Values{}
	q.Set("verb", "GetRecord")
	q.Set("identifier", oaiID)
	q.Set("metadataPrefix", opts.MetadataPrefix)

	endpoint := c.baseURL + PathOAIPMH + "?" + q.Encode()
	body, err := c.getBytes(ctx, endpoint, "application/xml, text/xml", "digital_csic_oai_get_record")
	if err != nil {
		return nil, err
	}
	fetchedAt := c.nowFunc().UTC()

	rec, respDate, warns, err := ParseOAIGetRecord(body, opts.MetadataPrefix)
	if err != nil {
		return nil, err
	}
	return &RecordResult{
		RetrievedAt:    fetchedAt.Format(time.RFC3339),
		ResponseDate:   respDate,
		MetadataPrefix: opts.MetadataPrefix,
		Record:         rec,
		Warnings:       warns,
		Source:         SourceOAIPMH,
	}, nil
}

// Recent fetches Digital.CSIC's site-wide recent items RSS 2.0 feed and applies optional filters.
func (c *Client) Recent(ctx context.Context, opts RecentOptions) (*RecentResult, error) {
	opts, err := ValidateRecentOptions(opts)
	if err != nil {
		return nil, err
	}

	endpoint := c.baseURL + PathSiteRSS
	body, err := c.getBytes(ctx, endpoint, "application/rss+xml, application/xml, text/xml", "digital_csic_site_rss")
	if err != nil {
		return nil, err
	}
	fetchedAt := c.nowFunc().UTC()

	parsed, err := ParseSiteRSS(body)
	if err != nil {
		return nil, err
	}

	matched := make([]RecentItem, 0, len(parsed.Items))
	foldedSearch := FoldLatinSearch(opts.Search)
	for _, item := range parsed.Items {
		if foldedSearch != "" && !recentItemMatches(item, foldedSearch) {
			continue
		}
		matched = append(matched, item)
	}
	totalMatching := len(matched)
	if opts.Limit > 0 && len(matched) > opts.Limit {
		matched = matched[:opts.Limit]
	}

	return &RecentResult{
		RetrievedAt:   fetchedAt.Format(time.RFC3339),
		FeedUpdated:   parsed.FeedUpdated,
		Search:        opts.Search,
		TotalInFeed:   len(parsed.Items),
		TotalMatching: totalMatching,
		Count:         len(matched),
		Items:         matched,
		Warnings:      parsed.Warnings,
		Source:        SourceSiteRSS,
	}, nil
}

func recentItemMatches(item RecentItem, foldedQuery string) bool {
	if strings.Contains(FoldLatinSearch(item.Title), foldedQuery) {
		return true
	}
	if strings.Contains(FoldLatinSearch(item.Handle), foldedQuery) {
		return true
	}
	if strings.Contains(FoldLatinSearch(item.Description), foldedQuery) {
		return true
	}
	for _, a := range item.Authors {
		if strings.Contains(FoldLatinSearch(a), foldedQuery) {
			return true
		}
	}
	return false
}

// Sets retrieves a single page of CSIC communities/collections via OAI-PMH ListSets.
// Properly URL-encodes resumptionToken (including '/' as '%2F') and never auto-paginates.
func (c *Client) Sets(ctx context.Context, opts SetsOptions) (*SetsResult, error) {
	opts, err := ValidateSetsOptions(opts)
	if err != nil {
		return nil, err
	}

	q := url.Values{}
	q.Set("verb", "ListSets")
	if opts.ResumptionToken != "" {
		q.Set("resumptionToken", opts.ResumptionToken)
	}

	endpoint := c.baseURL + PathOAIPMH + "?" + q.Encode()
	body, err := c.getBytes(ctx, endpoint, "application/xml, text/xml", "digital_csic_oai_list_sets")
	if err != nil {
		return nil, err
	}
	fetchedAt := c.nowFunc().UTC()

	parsed, err := ParseOAIListSets(body)
	if err != nil {
		return nil, err
	}

	filtered := make([]Set, 0, len(parsed.Sets))
	foldedSearch := FoldLatinSearch(opts.Search)
	for _, s := range parsed.Sets {
		if foldedSearch != "" {
			if !strings.Contains(FoldLatinSearch(s.SetName), foldedSearch) && !strings.Contains(FoldLatinSearch(s.SetSpec), foldedSearch) {
				continue
			}
		}
		filtered = append(filtered, s)
	}

	notes := []string{OAIPMHPageNote}
	if opts.Search != "" && parsed.NextResumptionToken != "" {
		notes = append(notes, "The --search filter applies only to the current OAI-PMH page; use next_resumption_token to inspect subsequent pages.")
	}

	return &SetsResult{
		RetrievedAt:         fetchedAt.Format(time.RFC3339),
		ResponseDate:        parsed.ResponseDate,
		Search:              opts.Search,
		CompleteListSize:    parsed.CompleteListSize,
		Cursor:              parsed.Cursor,
		TotalInPage:         len(parsed.Sets),
		Count:               len(filtered),
		Sets:                filtered,
		NextResumptionToken: parsed.NextResumptionToken,
		Notes:               notes,
		Warnings:            parsed.Warnings,
		Source:              SourceOAIPMH,
	}, nil
}

// Harvest retrieves a single bounded page of records via OAI-PMH ListRecords.
// Never auto-paginates so robots.txt Crawl-delay: 3 is always respected.
func (c *Client) Harvest(ctx context.Context, opts HarvestOptions) (*HarvestResult, error) {
	opts, err := ValidateHarvestOptions(opts)
	if err != nil {
		return nil, err
	}

	q := url.Values{}
	q.Set("verb", "ListRecords")
	if opts.ResumptionToken != "" {
		q.Set("resumptionToken", opts.ResumptionToken)
	} else {
		q.Set("metadataPrefix", opts.MetadataPrefix)
		if opts.Set != "" {
			q.Set("set", opts.Set)
		}
		if opts.From != "" {
			q.Set("from", opts.From)
		}
		if opts.Until != "" {
			q.Set("until", opts.Until)
		}
	}

	endpoint := c.baseURL + PathOAIPMH + "?" + q.Encode()
	body, err := c.getBytes(ctx, endpoint, "application/xml, text/xml", "digital_csic_oai_list_records")
	if err != nil {
		return nil, err
	}
	fetchedAt := c.nowFunc().UTC()

	parsed, err := ParseOAIListRecords(body, opts.MetadataPrefix)
	if err != nil {
		return nil, err
	}

	records := parsed.Records
	warnings := append([]string(nil), parsed.Warnings...)
	if opts.Limit > 0 && len(records) > opts.Limit {
		records = records[:opts.Limit]
		if parsed.NextResumptionToken != "" {
			warnings = append(warnings, fmt.Sprintf("sliced page from %d to %d record(s) via --limit; next_resumption_token still advances past the full upstream OAI-PMH page", len(parsed.Records), opts.Limit))
		}
	}

	return &HarvestResult{
		RetrievedAt:         fetchedAt.Format(time.RFC3339),
		ResponseDate:        parsed.ResponseDate,
		MetadataPrefix:      opts.MetadataPrefix,
		Set:                 opts.Set,
		From:                opts.From,
		Until:               opts.Until,
		CompleteListSize:    parsed.CompleteListSize,
		Cursor:              parsed.Cursor,
		TotalInPage:         len(parsed.Records),
		Count:               len(records),
		Records:             records,
		NextResumptionToken: parsed.NextResumptionToken,
		Notes:               []string{OAIPMHPageNote},
		Warnings:            warnings,
		Source:              SourceOAIPMH,
	}, nil
}

// Identify retrieves repository metadata from OAI-PMH verb=Identify.
func (c *Client) Identify(ctx context.Context) (*IdentifyResult, error) {
	endpoint := c.baseURL + PathOAIPMH + "?verb=Identify"
	body, err := c.getBytes(ctx, endpoint, "application/xml, text/xml", "digital_csic_oai_identify")
	if err != nil {
		return nil, err
	}
	fetchedAt := c.nowFunc().UTC()

	res, err := ParseOAIIdentify(body)
	if err != nil {
		return nil, err
	}
	res.RetrievedAt = fetchedAt.Format(time.RFC3339)
	return &res, nil
}

func (c *Client) getBytes(ctx context.Context, endpoint, accept, routeLabel string) ([]byte, error) {
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, defaultHTTPTimeout)
		defer cancel()
	}

	var lastErr error
	for attempt := 0; attempt < 2; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		body, retryWait, err := c.doSingleGET(ctx, endpoint, accept, routeLabel)
		if err == nil {
			return body, nil
		}
		lastErr = err

		var nr *nonRetryableError
		if errors.As(err, &nr) {
			return nil, nr.err
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if attempt == 0 {
			wait := retryWait
			if wait < 0 {
				return nil, err
			}
			if wait == 0 {
				wait = c.retryDelay
			}
			if wait > 0 {
				if dl, ok := ctx.Deadline(); ok && time.Until(dl) <= wait {
					return nil, err
				}
				timer := time.NewTimer(wait)
				select {
				case <-timer.C:
				case <-ctx.Done():
					timer.Stop()
					return nil, ctx.Err()
				}
			}
		}
	}
	return nil, lastErr
}

func (c *Client) doSingleGET(ctx context.Context, endpoint, accept, routeLabel string) ([]byte, time.Duration, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, -1, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("failed to build request for %s", routeLabel)}}
	}
	req.Header.Set("Accept", accept)
	req.Header.Set("User-Agent", userAgent)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, -1, ctx.Err()
		}
		var nr *nonRetryableError
		if errors.As(err, &nr) {
			return nil, -1, nr
		}
		if isMalformedRedirectError(err) {
			return nil, -1, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("upstream returned malformed redirect target on %s", routeLabel)}}
		}
		var netErr net.Error
		if errors.As(err, &netErr) && netErr.Timeout() {
			return nil, 0, context.DeadlineExceeded
		}
		return nil, 0, &UpstreamError{Message: fmt.Sprintf("network error fetching %s", routeLabel)}
	}
	defer resp.Body.Close()

	// Classify 403/429 immediately at headers without reading body or retrying.
	if resp.StatusCode == http.StatusForbidden || resp.StatusCode == http.StatusTooManyRequests {
		ra := normalizeRetryAfterHeader(resp.Header.Get("Retry-After"))
		return nil, -1, &nonRetryableError{err: &UpstreamError{
			StatusCode: resp.StatusCode,
			Blocked:    true,
			RetryAfter: ra,
			Message:    fmt.Sprintf("Digital.CSIC blocked or rate-limited %s (HTTP %d)", routeLabel, resp.StatusCode),
		}}
	}

	if resp.StatusCode == http.StatusServiceUnavailable {
		rawRA := strings.TrimSpace(resp.Header.Get("Retry-After"))
		normRA := normalizeRetryAfterHeader(rawRA)
		wait, ok := parseBoundedRetryAfter(rawRA, c.nowFunc())
		if !ok {
			return nil, -1, &nonRetryableError{err: &UpstreamError{
				StatusCode: resp.StatusCode,
				RetryAfter: normRA,
				Message:    fmt.Sprintf("Digital.CSIC service unavailable on %s (HTTP 503)", routeLabel),
			}}
		}
		return nil, wait, &UpstreamError{
			StatusCode: resp.StatusCode,
			RetryAfter: normRA,
			Message:    fmt.Sprintf("Digital.CSIC service unavailable on %s (HTTP 503)", routeLabel),
		}
	}

	if resp.StatusCode == http.StatusInternalServerError || resp.StatusCode == http.StatusBadGateway || resp.StatusCode == http.StatusGatewayTimeout {
		return nil, 0, &UpstreamError{
			StatusCode: resp.StatusCode,
			Message:    fmt.Sprintf("Digital.CSIC upstream server error on %s (HTTP %d)", routeLabel, resp.StatusCode),
		}
	}

	if resp.StatusCode != http.StatusOK {
		return nil, -1, &nonRetryableError{err: &UpstreamError{
			StatusCode: resp.StatusCode,
			Message:    fmt.Sprintf("Digital.CSIC returned unexpected HTTP %d on %s", resp.StatusCode, routeLabel),
		}}
	}

	limited := io.LimitReader(resp.Body, maxResponseBytes+1)
	body, err := io.ReadAll(limited)
	if err != nil {
		if ctx.Err() != nil {
			return nil, -1, ctx.Err()
		}
		return nil, 0, &UpstreamError{Message: fmt.Sprintf("interrupted response reading %s", routeLabel)}
	}
	if len(body) > maxResponseBytes {
		return nil, -1, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("Digital.CSIC response for %s exceeded %d-byte safety limit", routeLabel, maxResponseBytes)}}
	}
	if !utf8.Valid(body) {
		return nil, -1, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("Digital.CSIC response for %s contained invalid UTF-8", routeLabel)}}
	}
	return body, 0, nil
}

func isMalformedRedirectError(err error) bool {
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		msg := strings.ToLower(urlErr.Err.Error())
		if strings.Contains(msg, "location") || strings.Contains(msg, "invalid url escape") || strings.Contains(msg, "missing protocol scheme") || strings.Contains(msg, "invalid port") {
			return true
		}
	}
	return false
}

func normalizeRetryAfterHeader(raw string) string {
	val := strings.TrimSpace(raw)
	if val == "" || len(val) > 64 {
		return ""
	}
	allDigits := true
	for i := 0; i < len(val); i++ {
		if val[i] < '0' || val[i] > '9' {
			allDigits = false
			break
		}
	}
	if allDigits {
		if len(val) > 10 {
			return ""
		}
		secs, err := strconv.ParseUint(val, 10, 64)
		if err != nil {
			return ""
		}
		return strconv.FormatUint(secs, 10)
	}
	if t, err := http.ParseTime(val); err == nil {
		return t.UTC().Format(http.TimeFormat)
	}
	return ""
}

func parseBoundedRetryAfter(val string, now time.Time) (time.Duration, bool) {
	if val == "" {
		return 0, true
	}
	if len(val) > 64 {
		return -1, false
	}
	allDigits := true
	for i := 0; i < len(val); i++ {
		if val[i] < '0' || val[i] > '9' {
			allDigits = false
			break
		}
	}
	if allDigits {
		secs, err := strconv.ParseUint(val, 10, 64)
		if err != nil || secs > maxRetryAfterSecs {
			return -1, false
		}
		return time.Duration(secs) * time.Second, true
	}
	if t, err := http.ParseTime(val); err == nil {
		d := t.Sub(now)
		if d < 0 {
			return 0, true
		}
		if d > maxRetryAfterDelay {
			return -1, false
		}
		return d, true
	}
	return -1, false
}
