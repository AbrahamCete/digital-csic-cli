package csic

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	nsAtom       = "http://www.w3.org/2005/Atom"
	nsOpenSearch = "http://a9.com/-/spec/opensearch/1.1/"
	nsDC         = "http://purl.org/dc/elements/1.1/"
	nsOAI        = "http://www.openarchives.org/OAI/2.0/"
	nsOAIDC      = "http://www.openarchives.org/OAI/2.0/oai_dc/"
	nsDataCite4  = "http://datacite.org/schema/kernel-4"
	nsDataCite3  = "http://datacite.org/schema/kernel-3"
)

const dspacePlaceholder = "#PLACEHOLDER_PARENT_METADATA_VALUE#"

const (
	maxXMLDepth          = 64
	maxXMLElements       = 25000
	maxOpenSearchEntries = 200
	maxRSSItems          = 500
	maxSetsPerPage       = 1000
	maxRecordsPerPage    = 100
	maxValuesPerField    = 500
	maxWarnings          = 32
)

func newSafeXMLDecoder(data []byte) *xml.Decoder {
	dec := xml.NewDecoder(bytes.NewReader(data))
	// Strict XML parsing with no custom or external entity expansion.
	dec.Strict = true
	dec.Entity = map[string]string{}
	return dec
}

type xmlReader struct {
	ctx      context.Context
	dec      *xml.Decoder
	depth    int
	elements int
	tokens   int
}

func newXMLReader(ctx context.Context, data []byte) *xmlReader {
	if ctx == nil {
		ctx = context.Background()
	}
	return &xmlReader{
		ctx: ctx,
		dec: newSafeXMLDecoder(data),
	}
}

func (r *xmlReader) nextToken() (xml.Token, error) {
	r.tokens++
	if r.tokens&63 == 0 {
		if err := r.ctx.Err(); err != nil {
			return nil, err
		}
	}
	tok, err := r.dec.Token()
	if err != nil {
		return nil, err
	}
	switch tok.(type) {
	case xml.StartElement:
		r.depth++
		if r.depth > maxXMLDepth {
			return nil, &UpstreamError{Message: fmt.Sprintf("XML nesting depth exceeded %d-level safety limit", maxXMLDepth)}
		}
		r.elements++
		if r.elements > maxXMLElements {
			return nil, &UpstreamError{Message: fmt.Sprintf("XML element count exceeded %d-element safety limit", maxXMLElements)}
		}
	case xml.EndElement:
		r.depth--
	}
	return tok, nil
}

func isXMLWhitespaceBytes(b []byte) bool {
	for _, c := range b {
		if c != ' ' && c != '\t' && c != '\r' && c != '\n' {
			return false
		}
	}
	return true
}

func (r *xmlReader) readRootStart(kind string) (xml.StartElement, error) {
	for {
		tok, err := r.nextToken()
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return xml.StartElement{}, err
			}
			var up *UpstreamError
			if errors.As(err, &up) {
				return xml.StartElement{}, up
			}
			return xml.StartElement{}, &UpstreamError{Message: fmt.Sprintf("malformed %s XML from Digital.CSIC", kind)}
		}
		switch t := tok.(type) {
		case xml.StartElement:
			return t, nil
		case xml.CharData:
			if !isXMLWhitespaceBytes(t) {
				return xml.StartElement{}, &UpstreamError{Message: fmt.Sprintf("malformed %s XML: unexpected content before root element", kind)}
			}
		case xml.Comment, xml.ProcInst, xml.Directive:
			// Permitted in XML prolog (including <?xml ...?> and <?xml-stylesheet ...?>).
		default:
			return xml.StartElement{}, &UpstreamError{Message: fmt.Sprintf("malformed %s XML from Digital.CSIC", kind)}
		}
	}
}

func (r *xmlReader) verifyTrailingEOF(kind string) error {
	for {
		tok, err := r.nextToken()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return err
			}
			var up *UpstreamError
			if errors.As(err, &up) {
				return up
			}
			return &UpstreamError{Message: fmt.Sprintf("malformed %s XML: invalid trailing data after root element", kind)}
		}
		switch t := tok.(type) {
		case xml.CharData:
			if !isXMLWhitespaceBytes(t) {
				return &UpstreamError{Message: fmt.Sprintf("malformed %s XML: unexpected trailing text after root element", kind)}
			}
		case xml.Comment, xml.ProcInst:
			// Permitted in XML Misc after root element.
		default:
			return &UpstreamError{Message: fmt.Sprintf("malformed %s XML: unexpected content after root element", kind)}
		}
	}
}

func (r *xmlReader) skipElement(kind string) error {
	targetDepth := r.depth - 1
	for r.depth > targetDepth {
		if _, err := r.nextToken(); err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return err
			}
			var up *UpstreamError
			if errors.As(err, &up) {
				return up
			}
			return &UpstreamError{Message: fmt.Sprintf("malformed %s XML from Digital.CSIC", kind)}
		}
	}
	return nil
}

func (r *xmlReader) readElementText(kind string) (string, error) {
	targetDepth := r.depth - 1
	var sb strings.Builder
	for r.depth > targetDepth {
		tok, err := r.nextToken()
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return "", err
			}
			var up *UpstreamError
			if errors.As(err, &up) {
				return "", up
			}
			return "", &UpstreamError{Message: fmt.Sprintf("malformed %s XML from Digital.CSIC", kind)}
		}
		if cd, ok := tok.(xml.CharData); ok {
			sb.Write(cd)
		}
	}
	return sb.String(), nil
}

func getAttr(attrs []xml.Attr, local string) (string, bool) {
	for _, a := range attrs {
		if a.Name.Space == "" && a.Name.Local == local {
			return a.Value, true
		}
	}
	return "", false
}

// orderedSet provides O(1) order-preserving deduplication with a hard per-field budget.
type orderedSet struct {
	items []string
	seen  map[string]struct{}
	limit int
}

func newOrderedSet(limit int) orderedSet {
	return orderedSet{limit: limit}
}

func (s *orderedSet) add(val string) error {
	if val == "" {
		return nil
	}
	if s.seen == nil {
		s.seen = make(map[string]struct{})
	}
	if _, ok := s.seen[val]; ok {
		return nil
	}
	if s.limit > 0 && len(s.items) >= s.limit {
		return &UpstreamError{Message: fmt.Sprintf("XML metadata field exceeded %d-value safety limit", s.limit)}
	}
	s.seen[val] = struct{}{}
	s.items = append(s.items, val)
	return nil
}

type ciOrderedSet struct {
	items []string
	seen  map[string]struct{}
	limit int
}

func newCIOrderedSet(limit int) ciOrderedSet {
	return ciOrderedSet{limit: limit}
}

func (s *ciOrderedSet) add(val string) error {
	if val == "" {
		return nil
	}
	key := strings.ToLower(val)
	if s.seen == nil {
		s.seen = make(map[string]struct{})
	}
	if _, ok := s.seen[key]; ok {
		return nil
	}
	if s.limit > 0 && len(s.items) >= s.limit {
		return &UpstreamError{Message: fmt.Sprintf("XML metadata field exceeded %d-value safety limit", s.limit)}
	}
	s.seen[key] = struct{}{}
	s.items = append(s.items, val)
	return nil
}

type warningCollector struct {
	items    []string
	seen     map[string]struct{}
	overflow int
}

func (w *warningCollector) add(msg string) {
	if msg == "" {
		return
	}
	if w.seen == nil {
		w.seen = make(map[string]struct{})
	}
	if _, ok := w.seen[msg]; ok {
		return
	}
	if len(w.items) >= maxWarnings {
		w.overflow++
		return
	}
	w.seen[msg] = struct{}{}
	w.items = append(w.items, msg)
}

func (w *warningCollector) slice() []string {
	if w.overflow > 0 {
		return append(w.items, fmt.Sprintf("suppressed %d additional warning(s)", w.overflow))
	}
	return w.items
}

// --- OpenSearch Atom XML ---

type parsedOpenSearch struct {
	FeedUpdated  string
	TotalResults *int
	ItemsPerPage *int
	StartIndex   *int
	Entries      []SearchEntry
	Warnings     []string
}

// ParseOpenSearchAtom parses Digital.CSIC's OpenSearch Atom XML response honestly.
func ParseOpenSearchAtom(data []byte) (parsedOpenSearch, error) {
	return ParseOpenSearchAtomContext(context.Background(), data)
}

// ParseOpenSearchAtomContext parses OpenSearch Atom XML with cancellation, strict namespaces,
// full-document verification, and resource budgets.
func ParseOpenSearchAtomContext(ctx context.Context, data []byte) (parsedOpenSearch, error) {
	if len(bytes.TrimSpace(data)) == 0 {
		return parsedOpenSearch{}, &UpstreamError{Message: "empty OpenSearch Atom response from Digital.CSIC"}
	}
	r := newXMLReader(ctx, data)
	root, err := r.readRootStart("OpenSearch Atom")
	if err != nil {
		return parsedOpenSearch{}, err
	}
	if root.Name.Space != nsAtom || root.Name.Local != "feed" {
		return parsedOpenSearch{}, &UpstreamError{Message: "unexpected root XML element or namespace in OpenSearch Atom response"}
	}

	var (
		out                parsedOpenSearch
		warns              warningCollector
		seenTotalResults   int
		seenItemsPerPage   int
		seenStartIndex     int
		totalEntriesSeen   int
		skippedEmpty       int
		invalidURLCount    int
		conflictHandleNote int
	)

	feedDepth := r.depth
	for r.depth >= feedDepth {
		tok, err := r.nextToken()
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return parsedOpenSearch{}, err
			}
			var up *UpstreamError
			if errors.As(err, &up) {
				return parsedOpenSearch{}, up
			}
			return parsedOpenSearch{}, &UpstreamError{Message: "malformed OpenSearch Atom XML from Digital.CSIC"}
		}
		se, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}
		switch {
		case se.Name.Space == nsAtom && se.Name.Local == "updated":
			txt, err := r.readElementText("OpenSearch Atom")
			if err != nil {
				return parsedOpenSearch{}, err
			}
			if out.FeedUpdated == "" {
				out.FeedUpdated = normalizeOptionalTimestamp(txt)
			}
		case se.Name.Space == nsOpenSearch && se.Name.Local == "totalResults":
			txt, err := r.readElementText("OpenSearch Atom")
			if err != nil {
				return parsedOpenSearch{}, err
			}
			seenTotalResults++
			if seenTotalResults > 1 {
				out.TotalResults = nil
				warns.add("omitted duplicate opensearch:totalResults element")
			} else if tr, warn := parseOptionalNonNegInt(txt, "opensearch:totalResults"); warn != "" {
				warns.add(warn)
			} else {
				out.TotalResults = tr
			}
		case se.Name.Space == nsOpenSearch && se.Name.Local == "itemsPerPage":
			txt, err := r.readElementText("OpenSearch Atom")
			if err != nil {
				return parsedOpenSearch{}, err
			}
			seenItemsPerPage++
			if seenItemsPerPage > 1 {
				out.ItemsPerPage = nil
				warns.add("omitted duplicate opensearch:itemsPerPage element")
			} else if ipp, warn := parseOptionalNonNegInt(txt, "opensearch:itemsPerPage"); warn != "" {
				warns.add(warn)
			} else {
				out.ItemsPerPage = ipp
			}
		case se.Name.Space == nsOpenSearch && se.Name.Local == "startIndex":
			txt, err := r.readElementText("OpenSearch Atom")
			if err != nil {
				return parsedOpenSearch{}, err
			}
			seenStartIndex++
			if seenStartIndex > 1 {
				out.StartIndex = nil
				warns.add("omitted duplicate opensearch:startIndex element")
			} else if si, warn := parseOptionalNonNegInt(txt, "opensearch:startIndex"); warn != "" {
				warns.add(warn)
			} else {
				out.StartIndex = si
			}
		case se.Name.Space == nsAtom && se.Name.Local == "entry":
			totalEntriesSeen++
			if totalEntriesSeen > maxOpenSearchEntries {
				return parsedOpenSearch{}, &UpstreamError{Message: fmt.Sprintf("OpenSearch Atom response exceeded %d-entry page limit", maxOpenSearchEntries)}
			}
			entry, empty, hadInvalidURL, hadHandleConflict, err := parseAtomEntry(r)
			if err != nil {
				return parsedOpenSearch{}, err
			}
			if empty {
				skippedEmpty++
				continue
			}
			if hadInvalidURL {
				invalidURLCount++
			}
			if hadHandleConflict {
				conflictHandleNote++
			}
			out.Entries = append(out.Entries, entry)
		default:
			if err := r.skipElement("OpenSearch Atom"); err != nil {
				return parsedOpenSearch{}, err
			}
		}
	}

	if err := r.verifyTrailingEOF("OpenSearch Atom"); err != nil {
		return parsedOpenSearch{}, err
	}
	if skippedEmpty > 0 {
		warns.add(fmt.Sprintf("skipped %d empty OpenSearch Atom entry(s)", skippedEmpty))
	}
	if invalidURLCount > 0 {
		warns.add(fmt.Sprintf("omitted invalid or unsafe URL on %d OpenSearch Atom entry(s)", invalidURLCount))
	}
	if conflictHandleNote > 0 {
		warns.add(fmt.Sprintf("omitted conflicting handle on %d OpenSearch Atom entry(s)", conflictHandleNote))
	}
	out.Warnings = warns.slice()
	return out, nil
}

func parseAtomEntry(r *xmlReader) (SearchEntry, bool, bool, bool, error) {
	var (
		entry        SearchEntry
		rawID        string
		altLink      string
		fallbackLink string
		authors      = newOrderedSet(maxValuesPerField)
	)
	entryDepth := r.depth
	for r.depth >= entryDepth {
		tok, err := r.nextToken()
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return SearchEntry{}, false, false, false, err
			}
			var up *UpstreamError
			if errors.As(err, &up) {
				return SearchEntry{}, false, false, false, up
			}
			return SearchEntry{}, false, false, false, &UpstreamError{Message: "malformed OpenSearch Atom entry"}
		}
		se, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}
		switch {
		case se.Name.Space == nsAtom && se.Name.Local == "title":
			txt, err := r.readElementText("OpenSearch Atom")
			if err != nil {
				return SearchEntry{}, false, false, false, err
			}
			if entry.Title == "" {
				entry.Title = cleanMultiline(txt)
			}
		case se.Name.Space == nsAtom && se.Name.Local == "id":
			txt, err := r.readElementText("OpenSearch Atom")
			if err != nil {
				return SearchEntry{}, false, false, false, err
			}
			if rawID == "" {
				rawID = strings.TrimSpace(txt)
			}
		case se.Name.Space == nsAtom && se.Name.Local == "link":
			href, _ := getAttr(se.Attr, "href")
			rel, _ := getAttr(se.Attr, "rel")
			href = strings.TrimSpace(href)
			if href != "" {
				if altLink == "" && (rel == "" || strings.EqualFold(rel, "alternate")) {
					altLink = href
				} else if fallbackLink == "" {
					fallbackLink = href
				}
			}
			if err := r.skipElement("OpenSearch Atom"); err != nil {
				return SearchEntry{}, false, false, false, err
			}
		case se.Name.Space == nsAtom && se.Name.Local == "author":
			authorDepth := r.depth
			for r.depth >= authorDepth {
				atok, err := r.nextToken()
				if err != nil {
					if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
						return SearchEntry{}, false, false, false, err
					}
					var up *UpstreamError
					if errors.As(err, &up) {
						return SearchEntry{}, false, false, false, up
					}
					return SearchEntry{}, false, false, false, &UpstreamError{Message: "malformed OpenSearch Atom author"}
				}
				ase, ok := atok.(xml.StartElement)
				if !ok {
					continue
				}
				if ase.Name.Space == nsAtom && ase.Name.Local == "name" {
					txt, err := r.readElementText("OpenSearch Atom")
					if err != nil {
						return SearchEntry{}, false, false, false, err
					}
					if name := cleanSingleLine(txt); name != "" {
						if err := authors.add(name); err != nil {
							return SearchEntry{}, false, false, false, err
						}
					}
				} else if err := r.skipElement("OpenSearch Atom"); err != nil {
					return SearchEntry{}, false, false, false, err
				}
			}
		case se.Name.Space == nsAtom && se.Name.Local == "published":
			txt, err := r.readElementText("OpenSearch Atom")
			if err != nil {
				return SearchEntry{}, false, false, false, err
			}
			if entry.Published == "" {
				entry.Published = normalizeOptionalTimestamp(txt)
			}
		case se.Name.Space == nsAtom && se.Name.Local == "updated":
			txt, err := r.readElementText("OpenSearch Atom")
			if err != nil {
				return SearchEntry{}, false, false, false, err
			}
			if entry.Updated == "" {
				entry.Updated = normalizeOptionalTimestamp(txt)
			}
		case se.Name.Space == nsDC && se.Name.Local == "date":
			txt, err := r.readElementText("OpenSearch Atom")
			if err != nil {
				return SearchEntry{}, false, false, false, err
			}
			if entry.DCDate == "" {
				entry.DCDate = normalizeOptionalTimestamp(txt)
			}
		case se.Name.Space == nsAtom && se.Name.Local == "summary":
			txt, err := r.readElementText("OpenSearch Atom")
			if err != nil {
				return SearchEntry{}, false, false, false, err
			}
			if entry.Summary == "" {
				entry.Summary = cleanMultiline(txt)
			}
		default:
			if err := r.skipElement("OpenSearch Atom"); err != nil {
				return SearchEntry{}, false, false, false, err
			}
		}
	}

	entry.Authors = authors.items
	linkURL := altLink
	if linkURL == "" {
		linkURL = fallbackLink
	}
	candidateURL := linkURL
	if candidateURL == "" {
		candidateURL = rawID
	}
	hadInvalidURL := false
	if candidateURL != "" {
		if validURL, ok := validateHTTPURL(candidateURL); ok {
			entry.URL = validURL
		} else {
			entry.QualityNotes = append(entry.QualityNotes, "invalid_url_omitted")
			hadInvalidURL = true
		}
	}

	hID := ExtractHandle(rawID)
	hLink := ExtractHandle(linkURL)
	hadHandleConflict := false
	switch {
	case hID != "" && hLink != "" && hID != hLink:
		entry.QualityNotes = append(entry.QualityNotes, "conflicting_item_handle")
		hadHandleConflict = true
	case hLink != "":
		entry.Handle = hLink
		entry.OAIIdentifier = "oai:digital.csic.es:" + hLink
	case hID != "":
		entry.Handle = hID
		entry.OAIIdentifier = "oai:digital.csic.es:" + hID
	}

	if entry.Title == "" && entry.Handle == "" && entry.URL == "" {
		return SearchEntry{}, true, false, false, nil
	}
	return entry, false, hadInvalidURL, hadHandleConflict, nil
}

// --- Site Recent RSS 2.0 XML ---

type parsedRSS struct {
	FeedUpdated string
	Items       []RecentItem
	Warnings    []string
}

// ParseSiteRSS parses Digital.CSIC's site-wide recent items RSS 2.0 XML feed.
func ParseSiteRSS(data []byte) (parsedRSS, error) {
	return ParseSiteRSSContext(context.Background(), data)
}

// ParseSiteRSSContext parses RSS 2.0 with cancellation, strict root/channel checks,
// full-document verification, and resource budgets.
func ParseSiteRSSContext(ctx context.Context, data []byte) (parsedRSS, error) {
	if len(bytes.TrimSpace(data)) == 0 {
		return parsedRSS{}, &UpstreamError{Message: "empty RSS 2.0 response from Digital.CSIC"}
	}
	r := newXMLReader(ctx, data)
	root, err := r.readRootStart("RSS 2.0")
	if err != nil {
		return parsedRSS{}, err
	}
	if root.Name.Space != "" || root.Name.Local != "rss" {
		return parsedRSS{}, &UpstreamError{Message: "unexpected root XML element or namespace in RSS 2.0 response"}
	}
	ver, _ := getAttr(root.Attr, "version")
	if strings.TrimSpace(ver) != "2.0" {
		return parsedRSS{}, &UpstreamError{Message: "unexpected RSS version attribute (expected 2.0)"}
	}

	var (
		out           parsedRSS
		warns         warningCollector
		channelCount  int
		pubDate       string
		dcDate        string
		totalItems    int
		skippedEmpty  int
		invalidURLCnt int
		conflictCnt   int
	)

	rootDepth := r.depth
	for r.depth >= rootDepth {
		tok, err := r.nextToken()
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return parsedRSS{}, err
			}
			var up *UpstreamError
			if errors.As(err, &up) {
				return parsedRSS{}, up
			}
			return parsedRSS{}, &UpstreamError{Message: "malformed RSS 2.0 XML from Digital.CSIC"}
		}
		se, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}
		if se.Name.Space == "" && se.Name.Local == "channel" {
			channelCount++
			if channelCount > 1 {
				return parsedRSS{}, &UpstreamError{Message: "malformed RSS 2.0 XML: multiple <channel> elements"}
			}
			chanDepth := r.depth
			for r.depth >= chanDepth {
				ctok, err := r.nextToken()
				if err != nil {
					if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
						return parsedRSS{}, err
					}
					var up *UpstreamError
					if errors.As(err, &up) {
						return parsedRSS{}, up
					}
					return parsedRSS{}, &UpstreamError{Message: "malformed RSS 2.0 channel XML"}
				}
				cse, ok := ctok.(xml.StartElement)
				if !ok {
					continue
				}
				switch {
				case cse.Name.Space == "" && cse.Name.Local == "pubDate":
					txt, err := r.readElementText("RSS 2.0")
					if err != nil {
						return parsedRSS{}, err
					}
					if pubDate == "" {
						pubDate = normalizeOptionalTimestamp(txt)
					}
				case cse.Name.Space == nsDC && cse.Name.Local == "date":
					txt, err := r.readElementText("RSS 2.0")
					if err != nil {
						return parsedRSS{}, err
					}
					if dcDate == "" {
						dcDate = normalizeOptionalTimestamp(txt)
					}
				case cse.Name.Space == "" && cse.Name.Local == "item":
					totalItems++
					if totalItems > maxRSSItems {
						return parsedRSS{}, &UpstreamError{Message: fmt.Sprintf("RSS 2.0 feed exceeded %d-item safety limit", maxRSSItems)}
					}
					item, empty, badURL, conflict, err := parseRSSItem(r)
					if err != nil {
						return parsedRSS{}, err
					}
					if empty {
						skippedEmpty++
						continue
					}
					if badURL {
						invalidURLCnt++
					}
					if conflict {
						conflictCnt++
					}
					out.Items = append(out.Items, item)
				default:
					if err := r.skipElement("RSS 2.0"); err != nil {
						return parsedRSS{}, err
					}
				}
			}
		} else {
			if err := r.skipElement("RSS 2.0"); err != nil {
				return parsedRSS{}, err
			}
		}
	}

	if err := r.verifyTrailingEOF("RSS 2.0"); err != nil {
		return parsedRSS{}, err
	}
	if channelCount != 1 {
		return parsedRSS{}, &UpstreamError{Message: "malformed RSS 2.0 XML: missing <channel> element"}
	}
	if dcDate != "" {
		out.FeedUpdated = dcDate
	} else {
		out.FeedUpdated = pubDate
	}
	if skippedEmpty > 0 {
		warns.add(fmt.Sprintf("skipped %d empty RSS item(s)", skippedEmpty))
	}
	if invalidURLCnt > 0 {
		warns.add(fmt.Sprintf("omitted invalid or unsafe URL on %d RSS item(s)", invalidURLCnt))
	}
	if conflictCnt > 0 {
		warns.add(fmt.Sprintf("omitted conflicting handle on %d RSS item(s)", conflictCnt))
	}
	out.Warnings = warns.slice()
	return out, nil
}

func parseRSSItem(r *xmlReader) (RecentItem, bool, bool, bool, error) {
	var (
		item    RecentItem
		rawLink string
		rawGUID string
		rawDesc string
	)
	itemDepth := r.depth
	for r.depth >= itemDepth {
		tok, err := r.nextToken()
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return RecentItem{}, false, false, false, err
			}
			var up *UpstreamError
			if errors.As(err, &up) {
				return RecentItem{}, false, false, false, up
			}
			return RecentItem{}, false, false, false, &UpstreamError{Message: "malformed RSS 2.0 item"}
		}
		se, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}
		switch {
		case se.Name.Space == "" && se.Name.Local == "title":
			txt, err := r.readElementText("RSS 2.0")
			if err != nil {
				return RecentItem{}, false, false, false, err
			}
			if item.Title == "" {
				item.Title = cleanSingleLine(txt)
			}
		case se.Name.Space == "" && se.Name.Local == "link":
			txt, err := r.readElementText("RSS 2.0")
			if err != nil {
				return RecentItem{}, false, false, false, err
			}
			if rawLink == "" {
				rawLink = strings.TrimSpace(txt)
			}
		case se.Name.Space == "" && se.Name.Local == "description":
			txt, err := r.readElementText("RSS 2.0")
			if err != nil {
				return RecentItem{}, false, false, false, err
			}
			if rawDesc == "" {
				rawDesc = txt
				item.Description = cleanMultiline(txt)
			}
		case se.Name.Space == "" && se.Name.Local == "pubDate":
			txt, err := r.readElementText("RSS 2.0")
			if err != nil {
				return RecentItem{}, false, false, false, err
			}
			if item.Published == "" {
				item.Published = normalizeOptionalTimestamp(txt)
			}
		case se.Name.Space == nsDC && se.Name.Local == "date":
			txt, err := r.readElementText("RSS 2.0")
			if err != nil {
				return RecentItem{}, false, false, false, err
			}
			if item.DCDate == "" {
				item.DCDate = normalizeOptionalTimestamp(txt)
			}
		case se.Name.Space == "" && se.Name.Local == "guid":
			txt, err := r.readElementText("RSS 2.0")
			if err != nil {
				return RecentItem{}, false, false, false, err
			}
			if rawGUID == "" {
				rawGUID = strings.TrimSpace(txt)
			}
		default:
			if err := r.skipElement("RSS 2.0"); err != nil {
				return RecentItem{}, false, false, false, err
			}
		}
	}

	hadBadURL := false
	if rawLink != "" {
		if validURL, ok := validateHTTPURL(rawLink); ok {
			item.URL = validURL
		} else {
			item.QualityNotes = append(item.QualityNotes, "invalid_url_omitted")
			hadBadURL = true
		}
	}

	hGUID := ExtractHandle(rawGUID)
	hLink := ExtractHandle(rawLink)
	hadConflict := false
	switch {
	case hGUID != "" && hLink != "" && hGUID != hLink:
		item.QualityNotes = append(item.QualityNotes, "conflicting_item_handle")
		hadConflict = true
	case hLink != "":
		item.Handle = hLink
		item.OAIIdentifier = "oai:digital.csic.es:" + hLink
	case hGUID != "":
		item.Handle = hGUID
		item.OAIIdentifier = "oai:digital.csic.es:" + hGUID
	}

	item.Authors = extractRSSAuthors(rawDesc)
	if item.Title == "" && item.Handle == "" && item.URL == "" {
		return RecentItem{}, true, false, false, nil
	}
	return item, false, hadBadURL, hadConflict, nil
}

func extractRSSAuthors(desc string) []string {
	for _, line := range strings.Split(strings.ReplaceAll(desc, "\r\n", "\n"), "\n") {
		trimmed := strings.TrimSpace(line)
		var rest string
		switch {
		case strings.HasPrefix(trimmed, "Autor:"):
			rest = strings.TrimSpace(strings.TrimPrefix(trimmed, "Autor:"))
		case strings.HasPrefix(trimmed, "Author:"):
			rest = strings.TrimSpace(strings.TrimPrefix(trimmed, "Author:"))
		default:
			continue
		}
		if rest == "" {
			return nil
		}
		authors := newOrderedSet(maxValuesPerField)
		for _, part := range strings.Split(rest, ";") {
			if name := cleanSingleLine(part); name != "" {
				if err := authors.add(name); err != nil {
					break
				}
			}
		}
		return authors.items
	}
	return nil
}

// --- OAI-PMH 2.0 XML ---

type oaiErrorInfo struct {
	Code string
}

// mapOAIError maps recognized OAI-PMH 2.0 error codes to stable error classes using fixed,
// bounded English diagnostics so untrusted remote messages cannot disclose URLs/tokens or
// flood stderr.
func mapOAIError(e oaiErrorInfo) error {
	code := strings.TrimSpace(e.Code)
	switch code {
	case "idDoesNotExist":
		return &NotFoundError{Message: "OAI-PMH idDoesNotExist: the requested record identifier does not exist"}
	case "noRecordsMatch":
		return &NotFoundError{Message: "OAI-PMH noRecordsMatch: no records match the requested criteria"}
	case "badArgument":
		return &ValidationError{Message: "OAI-PMH badArgument: repository rejected request arguments"}
	case "badResumptionToken":
		return &ValidationError{Message: "OAI-PMH badResumptionToken: resumption token is invalid or expired"}
	case "cannotDisseminateFormat":
		return &ValidationError{Message: "OAI-PMH cannotDisseminateFormat: metadata format is not supported for this record"}
	case "badVerb":
		return &ValidationError{Message: "OAI-PMH badVerb: illegal OAI-PMH verb"}
	case "noSetHierarchy":
		return &UpstreamError{Message: "OAI-PMH noSetHierarchy: repository does not support sets"}
	default:
		safeCode := sanitizeOAICode(code)
		if safeCode == "" {
			safeCode = "error"
		}
		return &UpstreamError{Message: fmt.Sprintf("OAI-PMH %s: repository returned an error", safeCode)}
	}
}

func sanitizeOAICode(code string) string {
	if len(code) == 0 || len(code) > 40 {
		return ""
	}
	for i := 0; i < len(code); i++ {
		c := code[i]
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-') {
			return ""
		}
	}
	return code
}

func parseOAIEnvelopeStart(r *xmlReader) error {
	root, err := r.readRootStart("OAI-PMH")
	if err != nil {
		return err
	}
	if root.Name.Space != nsOAI || root.Name.Local != "OAI-PMH" {
		return &UpstreamError{Message: "unexpected root XML element or namespace in OAI-PMH response"}
	}
	return nil
}

// ParseOAIIdentify parses an OAI-PMH Identify response.
func ParseOAIIdentify(data []byte) (IdentifyResult, error) {
	return ParseOAIIdentifyContext(context.Background(), data)
}

// ParseOAIIdentifyContext parses an OAI-PMH Identify response with cancellation and strict validation.
func ParseOAIIdentifyContext(ctx context.Context, data []byte) (IdentifyResult, error) {
	if len(bytes.TrimSpace(data)) == 0 {
		return IdentifyResult{}, &UpstreamError{Message: "empty OAI-PMH response from Digital.CSIC"}
	}
	r := newXMLReader(ctx, data)
	if err := parseOAIEnvelopeStart(r); err != nil {
		return IdentifyResult{}, err
	}

	var (
		res          IdentifyResult
		oaiErr       *oaiErrorInfo
		seenIdentify bool
		seenVerb     int
		seenRespDate int
		seenRequest  int
	)
	res.Source = SourceOAIPMH

	envDepth := r.depth
	for r.depth >= envDepth {
		tok, err := r.nextToken()
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return IdentifyResult{}, err
			}
			var up *UpstreamError
			if errors.As(err, &up) {
				return IdentifyResult{}, up
			}
			return IdentifyResult{}, &UpstreamError{Message: "malformed OAI-PMH XML from Digital.CSIC"}
		}
		se, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}
		if se.Name.Space != nsOAI {
			if err := r.skipElement("OAI-PMH"); err != nil {
				return IdentifyResult{}, err
			}
			continue
		}
		switch se.Name.Local {
		case "responseDate":
			txt, err := r.readElementText("OAI-PMH")
			if err != nil {
				return IdentifyResult{}, err
			}
			seenRespDate++
			if seenRespDate > 1 {
				return IdentifyResult{}, &UpstreamError{Message: "malformed OAI-PMH XML: duplicate <responseDate>"}
			}
			res.ResponseDate = normalizeOptionalTimestamp(txt)
		case "request":
			seenRequest++
			if seenRequest > 1 {
				return IdentifyResult{}, &UpstreamError{Message: "malformed OAI-PMH XML: duplicate <request>"}
			}
			if err := r.skipElement("OAI-PMH"); err != nil {
				return IdentifyResult{}, err
			}
		case "error":
			code, _ := getAttr(se.Attr, "code")
			if _, err := r.readElementText("OAI-PMH"); err != nil {
				return IdentifyResult{}, err
			}
			if oaiErr == nil {
				oaiErr = &oaiErrorInfo{Code: code}
			}
		case "Identify":
			seenVerb++
			seenIdentify = true
			if seenVerb > 1 {
				return IdentifyResult{}, &UpstreamError{Message: "malformed OAI-PMH XML: multiple verb payloads"}
			}
			if err := parseIdentifyBody(r, &res); err != nil {
				return IdentifyResult{}, err
			}
		case "GetRecord", "ListSets", "ListRecords", "ListIdentifiers", "ListMetadataFormats":
			seenVerb++
			if err := r.skipElement("OAI-PMH"); err != nil {
				return IdentifyResult{}, err
			}
		default:
			if err := r.skipElement("OAI-PMH"); err != nil {
				return IdentifyResult{}, err
			}
		}
	}

	if err := r.verifyTrailingEOF("OAI-PMH"); err != nil {
		return IdentifyResult{}, err
	}
	if oaiErr != nil {
		if seenVerb > 0 {
			return IdentifyResult{}, &UpstreamError{Message: "malformed OAI-PMH XML: contains both <error> and verb payload"}
		}
		return IdentifyResult{}, mapOAIError(*oaiErr)
	}
	if !seenIdentify || seenVerb != 1 {
		return IdentifyResult{}, &UpstreamError{Message: "OAI-PMH response missing <Identify> element"}
	}
	return res, nil
}

func parseIdentifyBody(r *xmlReader, res *IdentifyResult) error {
	emails := newOrderedSet(maxValuesPerField)
	bodyDepth := r.depth
	for r.depth >= bodyDepth {
		tok, err := r.nextToken()
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return err
			}
			var up *UpstreamError
			if errors.As(err, &up) {
				return up
			}
			return &UpstreamError{Message: "malformed OAI-PMH Identify XML"}
		}
		se, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}
		if se.Name.Space != nsOAI {
			if err := r.skipElement("OAI-PMH"); err != nil {
				return err
			}
			continue
		}
		switch se.Name.Local {
		case "repositoryName":
			txt, err := r.readElementText("OAI-PMH")
			if err != nil {
				return err
			}
			res.RepositoryName = cleanSingleLine(txt)
		case "baseURL":
			txt, err := r.readElementText("OAI-PMH")
			if err != nil {
				return err
			}
			if u, ok := validateHTTPURL(txt); ok {
				res.BaseURL = u
			}
		case "protocolVersion":
			txt, err := r.readElementText("OAI-PMH")
			if err != nil {
				return err
			}
			res.ProtocolVersion = cleanSingleLine(txt)
		case "earliestDatestamp":
			txt, err := r.readElementText("OAI-PMH")
			if err != nil {
				return err
			}
			res.EarliestDatestamp = cleanSingleLine(txt)
		case "deletedRecord":
			txt, err := r.readElementText("OAI-PMH")
			if err != nil {
				return err
			}
			res.DeletedRecord = cleanSingleLine(txt)
		case "granularity":
			txt, err := r.readElementText("OAI-PMH")
			if err != nil {
				return err
			}
			res.Granularity = cleanSingleLine(txt)
		case "adminEmail":
			txt, err := r.readElementText("OAI-PMH")
			if err != nil {
				return err
			}
			if err := emails.add(cleanSingleLine(txt)); err != nil {
				return err
			}
		default:
			if err := r.skipElement("OAI-PMH"); err != nil {
				return err
			}
		}
	}
	res.AdminEmails = emails.items
	return nil
}

// ParseOAIGetRecord parses an OAI-PMH GetRecord response (oai_dc or datacite).
func ParseOAIGetRecord(data []byte, prefix string) (Record, string, []string, error) {
	return ParseOAIGetRecordContext(context.Background(), data, "", prefix)
}

// ParseOAIGetRecordContext parses an OAI-PMH GetRecord response, requiring exactly one record
// matching expectedOAIID (when non-empty) and matching expectedPrefix (when non-empty).
func ParseOAIGetRecordContext(ctx context.Context, data []byte, expectedOAIID, expectedPrefix string) (Record, string, []string, error) {
	if len(bytes.TrimSpace(data)) == 0 {
		return Record{}, "", nil, &UpstreamError{Message: "empty OAI-PMH response from Digital.CSIC"}
	}
	r := newXMLReader(ctx, data)
	if err := parseOAIEnvelopeStart(r); err != nil {
		return Record{}, "", nil, err
	}

	var (
		respDate      string
		oaiErr        *oaiErrorInfo
		seenGetRecord bool
		seenVerb      int
		seenRespDate  int
		seenRequest   int
		recordCount   int
		gotRecord     Record
		gotWarns      []string
	)

	envDepth := r.depth
	for r.depth >= envDepth {
		tok, err := r.nextToken()
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return Record{}, "", nil, err
			}
			var up *UpstreamError
			if errors.As(err, &up) {
				return Record{}, "", nil, up
			}
			return Record{}, "", nil, &UpstreamError{Message: "malformed OAI-PMH XML from Digital.CSIC"}
		}
		se, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}
		if se.Name.Space != nsOAI {
			if err := r.skipElement("OAI-PMH"); err != nil {
				return Record{}, "", nil, err
			}
			continue
		}
		switch se.Name.Local {
		case "responseDate":
			txt, err := r.readElementText("OAI-PMH")
			if err != nil {
				return Record{}, "", nil, err
			}
			seenRespDate++
			if seenRespDate > 1 {
				return Record{}, "", nil, &UpstreamError{Message: "malformed OAI-PMH XML: duplicate <responseDate>"}
			}
			respDate = normalizeOptionalTimestamp(txt)
		case "request":
			seenRequest++
			if seenRequest > 1 {
				return Record{}, "", nil, &UpstreamError{Message: "malformed OAI-PMH XML: duplicate <request>"}
			}
			if err := r.skipElement("OAI-PMH"); err != nil {
				return Record{}, "", nil, err
			}
		case "error":
			code, _ := getAttr(se.Attr, "code")
			if _, err := r.readElementText("OAI-PMH"); err != nil {
				return Record{}, "", nil, err
			}
			if oaiErr == nil {
				oaiErr = &oaiErrorInfo{Code: code}
			}
		case "GetRecord":
			seenVerb++
			seenGetRecord = true
			if seenVerb > 1 {
				return Record{}, "", nil, &UpstreamError{Message: "malformed OAI-PMH XML: multiple verb payloads"}
			}
			grDepth := r.depth
			for r.depth >= grDepth {
				gtok, err := r.nextToken()
				if err != nil {
					if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
						return Record{}, "", nil, err
					}
					var up *UpstreamError
					if errors.As(err, &up) {
						return Record{}, "", nil, up
					}
					return Record{}, "", nil, &UpstreamError{Message: "malformed OAI-PMH GetRecord XML"}
				}
				gse, ok := gtok.(xml.StartElement)
				if !ok {
					continue
				}
				if gse.Name.Space == nsOAI && gse.Name.Local == "record" {
					recordCount++
					if recordCount > 1 {
						return Record{}, "", nil, &UpstreamError{Message: "malformed OAI-PMH GetRecord XML: multiple <record> elements"}
					}
					rec, warns, err := parseOAIRecordElement(r, expectedPrefix)
					if err != nil {
						return Record{}, "", nil, err
					}
					gotRecord = rec
					gotWarns = warns
				} else {
					if err := r.skipElement("OAI-PMH"); err != nil {
						return Record{}, "", nil, err
					}
				}
			}
		case "Identify", "ListSets", "ListRecords", "ListIdentifiers", "ListMetadataFormats":
			seenVerb++
			if err := r.skipElement("OAI-PMH"); err != nil {
				return Record{}, "", nil, err
			}
		default:
			if err := r.skipElement("OAI-PMH"); err != nil {
				return Record{}, "", nil, err
			}
		}
	}

	if err := r.verifyTrailingEOF("OAI-PMH"); err != nil {
		return Record{}, "", nil, err
	}
	if oaiErr != nil {
		if seenVerb > 0 {
			return Record{}, "", nil, &UpstreamError{Message: "malformed OAI-PMH XML: contains both <error> and verb payload"}
		}
		return Record{}, "", nil, mapOAIError(*oaiErr)
	}
	if !seenGetRecord || seenVerb != 1 || recordCount != 1 {
		return Record{}, "", nil, &UpstreamError{Message: "OAI-PMH GetRecord response missing valid <record> element"}
	}
	if expectedOAIID != "" && gotRecord.OAIIdentifier != expectedOAIID {
		return Record{}, "", nil, &UpstreamError{Message: "OAI-PMH GetRecord response identifier does not match requested record"}
	}
	if isForeignOAIIdentifier(gotRecord.OAIIdentifier) {
		return Record{}, "", nil, &UpstreamError{Message: "OAI-PMH GetRecord returned record from foreign OAI authority"}
	}
	return gotRecord, respDate, gotWarns, nil
}

type parsedSets struct {
	ResponseDate        string
	CompleteListSize    *int
	Cursor              *int
	ReceivedInPage      int
	SkippedInvalid      int
	Sets                []Set
	NextResumptionToken string
	Warnings            []string
}

// ParseOAIListSets parses a single page of OAI-PMH ListSets.
func ParseOAIListSets(data []byte) (parsedSets, error) {
	return ParseOAIListSetsContext(context.Background(), data)
}

// ParseOAIListSetsContext parses a single page of OAI-PMH ListSets with cancellation,
// strict namespace validation, unusable-set accounting, and token round-trip safety.
func ParseOAIListSetsContext(ctx context.Context, data []byte) (parsedSets, error) {
	if len(bytes.TrimSpace(data)) == 0 {
		return parsedSets{}, &UpstreamError{Message: "empty OAI-PMH response from Digital.CSIC"}
	}
	r := newXMLReader(ctx, data)
	if err := parseOAIEnvelopeStart(r); err != nil {
		return parsedSets{}, err
	}

	var (
		out          parsedSets
		warns        warningCollector
		oaiErr       *oaiErrorInfo
		seenListSets bool
		seenVerb     int
		seenRespDate int
		seenRequest  int
		seenResTok   int
	)

	envDepth := r.depth
	for r.depth >= envDepth {
		tok, err := r.nextToken()
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return parsedSets{}, err
			}
			var up *UpstreamError
			if errors.As(err, &up) {
				return parsedSets{}, up
			}
			return parsedSets{}, &UpstreamError{Message: "malformed OAI-PMH XML from Digital.CSIC"}
		}
		se, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}
		if se.Name.Space != nsOAI {
			if err := r.skipElement("OAI-PMH"); err != nil {
				return parsedSets{}, err
			}
			continue
		}
		switch se.Name.Local {
		case "responseDate":
			txt, err := r.readElementText("OAI-PMH")
			if err != nil {
				return parsedSets{}, err
			}
			seenRespDate++
			if seenRespDate > 1 {
				return parsedSets{}, &UpstreamError{Message: "malformed OAI-PMH XML: duplicate <responseDate>"}
			}
			out.ResponseDate = normalizeOptionalTimestamp(txt)
		case "request":
			seenRequest++
			if seenRequest > 1 {
				return parsedSets{}, &UpstreamError{Message: "malformed OAI-PMH XML: duplicate <request>"}
			}
			if err := r.skipElement("OAI-PMH"); err != nil {
				return parsedSets{}, err
			}
		case "error":
			code, _ := getAttr(se.Attr, "code")
			if _, err := r.readElementText("OAI-PMH"); err != nil {
				return parsedSets{}, err
			}
			if oaiErr == nil {
				oaiErr = &oaiErrorInfo{Code: code}
			}
		case "ListSets":
			seenVerb++
			seenListSets = true
			if seenVerb > 1 {
				return parsedSets{}, &UpstreamError{Message: "malformed OAI-PMH XML: multiple verb payloads"}
			}
			lsDepth := r.depth
			for r.depth >= lsDepth {
				ltok, err := r.nextToken()
				if err != nil {
					if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
						return parsedSets{}, err
					}
					var up *UpstreamError
					if errors.As(err, &up) {
						return parsedSets{}, up
					}
					return parsedSets{}, &UpstreamError{Message: "malformed OAI-PMH ListSets XML"}
				}
				lse, ok := ltok.(xml.StartElement)
				if !ok {
					continue
				}
				if lse.Name.Space != nsOAI {
					if err := r.skipElement("OAI-PMH"); err != nil {
						return parsedSets{}, err
					}
					continue
				}
				switch lse.Name.Local {
				case "set":
					out.ReceivedInPage++
					if out.ReceivedInPage > maxSetsPerPage {
						return parsedSets{}, &UpstreamError{Message: fmt.Sprintf("OAI-PMH ListSets page exceeded %d-set limit", maxSetsPerPage)}
					}
					setItem, valid, err := parseOAISetElement(r)
					if err != nil {
						return parsedSets{}, err
					}
					if !valid {
						out.SkippedInvalid++
						continue
					}
					out.Sets = append(out.Sets, setItem)
				case "resumptionToken":
					seenResTok++
					if seenResTok > 1 {
						return parsedSets{}, &UpstreamError{Message: "malformed OAI-PMH ListSets XML: duplicate <resumptionToken>"}
					}
					clsRaw, _ := getAttr(lse.Attr, "completeListSize")
					curRaw, _ := getAttr(lse.Attr, "cursor")
					val, err := r.readElementText("OAI-PMH")
					if err != nil {
						return parsedSets{}, err
					}
					if strings.TrimSpace(val) != "" {
						if validTok, verr := ValidateResumptionToken(val); verr == nil {
							out.NextResumptionToken = validTok
						} else {
							warns.add("omitted unsupported upstream resumptionToken (contains control characters or exceeds length limit)")
						}
					}
					if cls, warn := parseOptionalNonNegInt(clsRaw, "resumptionToken/@completeListSize"); warn != "" {
						warns.add(warn)
					} else {
						out.CompleteListSize = cls
					}
					if cur, warn := parseOptionalNonNegInt(curRaw, "resumptionToken/@cursor"); warn != "" {
						warns.add(warn)
					} else {
						out.Cursor = cur
					}
				default:
					if err := r.skipElement("OAI-PMH"); err != nil {
						return parsedSets{}, err
					}
				}
			}
		case "Identify", "GetRecord", "ListRecords", "ListIdentifiers", "ListMetadataFormats":
			seenVerb++
			if err := r.skipElement("OAI-PMH"); err != nil {
				return parsedSets{}, err
			}
		default:
			if err := r.skipElement("OAI-PMH"); err != nil {
				return parsedSets{}, err
			}
		}
	}

	if err := r.verifyTrailingEOF("OAI-PMH"); err != nil {
		return parsedSets{}, err
	}
	if oaiErr != nil {
		if seenVerb > 0 {
			return parsedSets{}, &UpstreamError{Message: "malformed OAI-PMH XML: contains both <error> and verb payload"}
		}
		return parsedSets{}, mapOAIError(*oaiErr)
	}
	if !seenListSets || seenVerb != 1 {
		return parsedSets{}, &UpstreamError{Message: "OAI-PMH response missing <ListSets> element"}
	}
	if out.SkippedInvalid > 0 {
		if len(out.Sets) == 0 {
			return parsedSets{}, &UpstreamError{Message: fmt.Sprintf("all %d set(s) in OAI-PMH ListSets page were invalid or incomplete", out.SkippedInvalid)}
		}
		warns.add(fmt.Sprintf("skipped %d invalid or incomplete set(s) in OAI-PMH ListSets page", out.SkippedInvalid))
	}
	out.Warnings = warns.slice()
	return out, nil
}

func parseOAISetElement(r *xmlReader) (Set, bool, error) {
	var spec, name string
	setDepth := r.depth
	for r.depth >= setDepth {
		tok, err := r.nextToken()
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return Set{}, false, err
			}
			var up *UpstreamError
			if errors.As(err, &up) {
				return Set{}, false, up
			}
			return Set{}, false, &UpstreamError{Message: "malformed OAI-PMH <set> element"}
		}
		se, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}
		if se.Name.Space != nsOAI {
			if err := r.skipElement("OAI-PMH"); err != nil {
				return Set{}, false, err
			}
			continue
		}
		switch se.Name.Local {
		case "setSpec":
			txt, err := r.readElementText("OAI-PMH")
			if err != nil {
				return Set{}, false, err
			}
			if spec == "" {
				spec = cleanSingleLine(txt)
			}
		case "setName":
			txt, err := r.readElementText("OAI-PMH")
			if err != nil {
				return Set{}, false, err
			}
			if name == "" {
				name = cleanSingleLine(txt)
			}
		default:
			if err := r.skipElement("OAI-PMH"); err != nil {
				return Set{}, false, err
			}
		}
	}
	// Per OAI-PMH XSD, both <setSpec> (valid grammar) and <setName> are required.
	if spec == "" || name == "" {
		return Set{}, false, nil
	}
	if _, err := ValidateSetSpec(spec); err != nil {
		return Set{}, false, nil
	}
	kind := ""
	switch {
	case strings.HasPrefix(spec, "com_"):
		kind = "community"
	case strings.HasPrefix(spec, "col_"):
		kind = "collection"
	}
	return Set{SetSpec: spec, SetName: name, Kind: kind}, true, nil
}

type parsedHarvest struct {
	ResponseDate        string
	InferredPrefix      string
	CompleteListSize    *int
	Cursor              *int
	ReceivedInPage      int
	SkippedMalformed    int
	Records             []Record
	NextResumptionToken string
	Warnings            []string
}

// ParseOAIListRecords parses a single page of OAI-PMH ListRecords.
func ParseOAIListRecords(data []byte, prefix string) (parsedHarvest, error) {
	return ParseOAIListRecordsContext(context.Background(), data, prefix)
}

// ParseOAIListRecordsContext parses a single bounded OAI-PMH ListRecords page (max 100 records)
// with cancellation, strict namespaces, schema validation/inference, and received/skipped counts.
func ParseOAIListRecordsContext(ctx context.Context, data []byte, expectedPrefix string) (parsedHarvest, error) {
	if len(bytes.TrimSpace(data)) == 0 {
		return parsedHarvest{}, &UpstreamError{Message: "empty OAI-PMH response from Digital.CSIC"}
	}
	r := newXMLReader(ctx, data)
	if err := parseOAIEnvelopeStart(r); err != nil {
		return parsedHarvest{}, err
	}

	var (
		out             parsedHarvest
		warns           warningCollector
		oaiErr          *oaiErrorInfo
		seenListRecords bool
		seenVerb        int
		seenRespDate    int
		seenRequest     int
		seenResTok      int
		inferredSet     = map[string]bool{}
	)

	envDepth := r.depth
	for r.depth >= envDepth {
		tok, err := r.nextToken()
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return parsedHarvest{}, err
			}
			var up *UpstreamError
			if errors.As(err, &up) {
				return parsedHarvest{}, up
			}
			return parsedHarvest{}, &UpstreamError{Message: "malformed OAI-PMH XML from Digital.CSIC"}
		}
		se, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}
		if se.Name.Space != nsOAI {
			if err := r.skipElement("OAI-PMH"); err != nil {
				return parsedHarvest{}, err
			}
			continue
		}
		switch se.Name.Local {
		case "responseDate":
			txt, err := r.readElementText("OAI-PMH")
			if err != nil {
				return parsedHarvest{}, err
			}
			seenRespDate++
			if seenRespDate > 1 {
				return parsedHarvest{}, &UpstreamError{Message: "malformed OAI-PMH XML: duplicate <responseDate>"}
			}
			out.ResponseDate = normalizeOptionalTimestamp(txt)
		case "request":
			seenRequest++
			if seenRequest > 1 {
				return parsedHarvest{}, &UpstreamError{Message: "malformed OAI-PMH XML: duplicate <request>"}
			}
			if err := r.skipElement("OAI-PMH"); err != nil {
				return parsedHarvest{}, err
			}
		case "error":
			code, _ := getAttr(se.Attr, "code")
			if _, err := r.readElementText("OAI-PMH"); err != nil {
				return parsedHarvest{}, err
			}
			if oaiErr == nil {
				oaiErr = &oaiErrorInfo{Code: code}
			}
		case "ListRecords":
			seenVerb++
			seenListRecords = true
			if seenVerb > 1 {
				return parsedHarvest{}, &UpstreamError{Message: "malformed OAI-PMH XML: multiple verb payloads"}
			}
			lrDepth := r.depth
			for r.depth >= lrDepth {
				ltok, err := r.nextToken()
				if err != nil {
					if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
						return parsedHarvest{}, err
					}
					var up *UpstreamError
					if errors.As(err, &up) {
						return parsedHarvest{}, up
					}
					return parsedHarvest{}, &UpstreamError{Message: "malformed OAI-PMH ListRecords XML"}
				}
				lse, ok := ltok.(xml.StartElement)
				if !ok {
					continue
				}
				if lse.Name.Space != nsOAI {
					if err := r.skipElement("OAI-PMH"); err != nil {
						return parsedHarvest{}, err
					}
					continue
				}
				switch lse.Name.Local {
				case "record":
					out.ReceivedInPage++
					if out.ReceivedInPage > maxRecordsPerPage {
						return parsedHarvest{}, &UpstreamError{Message: fmt.Sprintf("OAI-PMH ListRecords page exceeded %d-record limit", maxRecordsPerPage)}
					}
					rec, rWarns, rErr := parseOAIRecordElement(r, expectedPrefix)
					if rErr != nil {
						if errors.Is(rErr, context.Canceled) || errors.Is(rErr, context.DeadlineExceeded) {
							return parsedHarvest{}, rErr
						}
						// If it's a hard structural XML/budget error, fail the whole page;
						// if it's a single record header/schema defect, skip the malformed record and count it.
						var recDefect *recordDefectError
						if errors.As(rErr, &recDefect) {
							out.SkippedMalformed++
							continue
						}
						return parsedHarvest{}, rErr
					}
					if rec.MetadataPrefix != "" {
						inferredSet[rec.MetadataPrefix] = true
					}
					out.Records = append(out.Records, rec)
					for _, w := range rWarns {
						warns.add(w)
					}
				case "resumptionToken":
					seenResTok++
					if seenResTok > 1 {
						return parsedHarvest{}, &UpstreamError{Message: "malformed OAI-PMH ListRecords XML: duplicate <resumptionToken>"}
					}
					clsRaw, _ := getAttr(lse.Attr, "completeListSize")
					curRaw, _ := getAttr(lse.Attr, "cursor")
					val, err := r.readElementText("OAI-PMH")
					if err != nil {
						return parsedHarvest{}, err
					}
					if strings.TrimSpace(val) != "" {
						if validTok, verr := ValidateResumptionToken(val); verr == nil {
							out.NextResumptionToken = validTok
						} else {
							warns.add("omitted unsupported upstream resumptionToken (contains control characters or exceeds length limit)")
						}
					}
					if cls, warn := parseOptionalNonNegInt(clsRaw, "resumptionToken/@completeListSize"); warn != "" {
						warns.add(warn)
					} else {
						out.CompleteListSize = cls
					}
					if cur, warn := parseOptionalNonNegInt(curRaw, "resumptionToken/@cursor"); warn != "" {
						warns.add(warn)
					} else {
						out.Cursor = cur
					}
				default:
					if err := r.skipElement("OAI-PMH"); err != nil {
						return parsedHarvest{}, err
					}
				}
			}
		case "Identify", "GetRecord", "ListSets", "ListIdentifiers", "ListMetadataFormats":
			seenVerb++
			if err := r.skipElement("OAI-PMH"); err != nil {
				return parsedHarvest{}, err
			}
		default:
			if err := r.skipElement("OAI-PMH"); err != nil {
				return parsedHarvest{}, err
			}
		}
	}

	if err := r.verifyTrailingEOF("OAI-PMH"); err != nil {
		return parsedHarvest{}, err
	}
	if oaiErr != nil {
		if seenVerb > 0 {
			return parsedHarvest{}, &UpstreamError{Message: "malformed OAI-PMH XML: contains both <error> and verb payload"}
		}
		return parsedHarvest{}, mapOAIError(*oaiErr)
	}
	if !seenListRecords || seenVerb != 1 {
		return parsedHarvest{}, &UpstreamError{Message: "OAI-PMH response missing <ListRecords> element"}
	}
	if out.SkippedMalformed > 0 {
		if len(out.Records) == 0 {
			return parsedHarvest{}, &UpstreamError{Message: fmt.Sprintf("all %d record(s) in OAI-PMH ListRecords page were malformed", out.SkippedMalformed)}
		}
		warns.add(fmt.Sprintf("skipped %d malformed record(s) out of %d received in OAI-PMH ListRecords page", out.SkippedMalformed, out.ReceivedInPage))
	}
	if len(inferredSet) == 1 {
		for k := range inferredSet {
			out.InferredPrefix = k
		}
	}
	out.Warnings = warns.slice()
	return out, nil
}

type recordDefectError struct {
	msg string
}

func (e *recordDefectError) Error() string { return e.msg }

func parseOAIRecordElement(r *xmlReader, expectedPrefix string) (Record, []string, error) {
	var (
		rec          Record
		warns        []string
		seenHeader   bool
		seenMetadata bool
		headerStatus string
		oaiID        string
		datestamp    string
		sets         = newOrderedSet(maxValuesPerField)
		defectErr    error
	)

	recDepth := r.depth
	for r.depth >= recDepth {
		tok, err := r.nextToken()
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return Record{}, nil, err
			}
			var up *UpstreamError
			if errors.As(err, &up) {
				return Record{}, nil, up
			}
			return Record{}, nil, &UpstreamError{Message: "malformed OAI-PMH <record> XML"}
		}
		se, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}
		if se.Name.Space != nsOAI {
			if err := r.skipElement("OAI-PMH"); err != nil {
				return Record{}, nil, err
			}
			continue
		}
		switch se.Name.Local {
		case "header":
			if seenHeader {
				if err := r.skipElement("OAI-PMH"); err != nil {
					return Record{}, nil, err
				}
				defectErr = &recordDefectError{msg: "OAI-PMH record contains duplicate <header>"}
				continue
			}
			seenHeader = true
			headerStatus, _ = getAttr(se.Attr, "status")
			hdrDepth := r.depth
			for r.depth >= hdrDepth {
				htok, err := r.nextToken()
				if err != nil {
					if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
						return Record{}, nil, err
					}
					var up *UpstreamError
					if errors.As(err, &up) {
						return Record{}, nil, up
					}
					return Record{}, nil, &UpstreamError{Message: "malformed OAI-PMH <header> XML"}
				}
				hse, ok := htok.(xml.StartElement)
				if !ok {
					continue
				}
				if hse.Name.Space != nsOAI {
					if err := r.skipElement("OAI-PMH"); err != nil {
						return Record{}, nil, err
					}
					continue
				}
				switch hse.Name.Local {
				case "identifier":
					txt, err := r.readElementText("OAI-PMH")
					if err != nil {
						return Record{}, nil, err
					}
					if oaiID == "" {
						oaiID = cleanSingleLine(txt)
					}
				case "datestamp":
					txt, err := r.readElementText("OAI-PMH")
					if err != nil {
						return Record{}, nil, err
					}
					if datestamp == "" {
						datestamp = normalizeOptionalTimestamp(txt)
					}
				case "setSpec":
					txt, err := r.readElementText("OAI-PMH")
					if err != nil {
						return Record{}, nil, err
					}
					if spec := cleanSingleLine(txt); spec != "" {
						if err := sets.add(spec); err != nil {
							return Record{}, nil, err
						}
					}
				default:
					if err := r.skipElement("OAI-PMH"); err != nil {
						return Record{}, nil, err
					}
				}
			}
		case "metadata":
			if seenMetadata {
				return Record{}, nil, &UpstreamError{Message: "OAI-PMH record contains duplicate <metadata> element"}
			}
			seenMetadata = true
			if strings.EqualFold(strings.TrimSpace(headerStatus), "deleted") || defectErr != nil {
				if err := r.skipElement("OAI-PMH"); err != nil {
					return Record{}, nil, err
				}
				continue
			}
			mWarns, mErr := parseOAIMetadataElement(r, expectedPrefix, &rec)
			if mErr != nil {
				return Record{}, nil, mErr
			}
			warns = append(warns, mWarns...)
		default:
			if err := r.skipElement("OAI-PMH"); err != nil {
				return Record{}, nil, err
			}
		}
	}

	if defectErr != nil {
		return Record{}, nil, defectErr
	}
	if !seenHeader || oaiID == "" {
		return Record{}, nil, &recordDefectError{msg: "OAI-PMH record header missing <identifier>"}
	}

	rec.OAIIdentifier = oaiID
	rec.Datestamp = datestamp
	rec.Deleted = strings.EqualFold(strings.TrimSpace(headerStatus), "deleted")
	rec.Sets = sets.items
	if rec.MetadataPrefix == "" && expectedPrefix != "" {
		rec.MetadataPrefix = expectedPrefix
	}

	foreignAuthority := isForeignOAIIdentifier(oaiID)
	if foreignAuthority {
		rec.QualityNotes = append(rec.QualityNotes, "foreign_oai_authority")
	} else if handle := ExtractHandle(oaiID); handle != "" {
		rec.Handle = handle
		rec.URL = DefaultBaseURL + "/handle/" + handle
	}

	if rec.Deleted {
		return rec, nil, nil
	}

	if !seenMetadata {
		rec.QualityNotes = append(rec.QualityNotes, "missing_metadata_payload")
		return rec, warns, nil
	}

	deriveAccessRights(&rec)
	if len(rec.DOIs) > 0 && rec.DOI == "" {
		rec.DOI = rec.DOIs[0]
	}

	if rec.Handle == "" && !foreignAuthority {
		var found string
		conflict := false
		for _, id := range rec.Identifiers {
			if h := ExtractHandle(id); h != "" {
				if found == "" {
					found = h
				} else if found != h {
					conflict = true
					break
				}
			}
		}
		if conflict {
			rec.QualityNotes = append(rec.QualityNotes, "conflicting_identifier_handles")
		} else if found != "" {
			rec.Handle = found
			rec.URL = DefaultBaseURL + "/handle/" + found
		}
	}
	return rec, warns, nil
}

func parseOAIMetadataElement(r *xmlReader, expectedPrefix string, rec *Record) ([]string, error) {
	var (
		warns    []string
		seenRoot bool
	)
	metaDepth := r.depth
	for r.depth >= metaDepth {
		tok, err := r.nextToken()
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return nil, err
			}
			var up *UpstreamError
			if errors.As(err, &up) {
				return nil, up
			}
			return nil, &UpstreamError{Message: "malformed OAI-PMH <metadata> XML"}
		}
		se, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}
		if seenRoot {
			return nil, &UpstreamError{Message: "OAI-PMH <metadata> must contain at most one root element"}
		}
		seenRoot = true

		switch {
		case se.Name.Space == nsOAIDC && se.Name.Local == "dc":
			if expectedPrefix != "" && expectedPrefix != PrefixOAIDC {
				return nil, &UpstreamError{Message: fmt.Sprintf("OAI-PMH metadata schema mismatch: requested %s but received %s", expectedPrefix, PrefixOAIDC)}
			}
			rec.MetadataPrefix = PrefixOAIDC
			if err := parseOAIDCMetadataStream(r, rec); err != nil {
				return nil, err
			}
		case (se.Name.Space == nsDataCite4 || se.Name.Space == nsDataCite3) && se.Name.Local == "resource":
			if expectedPrefix != "" && expectedPrefix != PrefixDataCite {
				return nil, &UpstreamError{Message: fmt.Sprintf("OAI-PMH metadata schema mismatch: requested %s but received %s", expectedPrefix, PrefixDataCite)}
			}
			rec.MetadataPrefix = PrefixDataCite
			if err := parseDataCiteMetadataStream(r, se.Name.Space, rec); err != nil {
				return nil, err
			}
		default:
			if expectedPrefix != "" {
				return nil, &UpstreamError{Message: fmt.Sprintf("OAI-PMH metadata schema mismatch: requested %s but received unrecognized schema", expectedPrefix)}
			}
			if err := r.skipElement("OAI-PMH"); err != nil {
				return nil, err
			}
			warns = append(warns, "unrecognized OAI-PMH metadata schema")
			rec.QualityNotes = append(rec.QualityNotes, "unrecognized_metadata_schema")
		}
	}
	if !seenRoot {
		rec.QualityNotes = append(rec.QualityNotes, "missing_metadata_payload")
	}
	return warns, nil
}

func parseOAIDCMetadataStream(r *xmlReader, rec *Record) error {
	titles := newOrderedSet(maxValuesPerField)
	creators := newOrderedSet(maxValuesPerField)
	contributors := newOrderedSet(maxValuesPerField)
	subjects := newOrderedSet(maxValuesPerField)
	descriptions := newOrderedSet(maxValuesPerField)
	dates := newOrderedSet(maxValuesPerField)
	resourceTypes := newOrderedSet(maxValuesPerField)
	languages := newOrderedSet(maxValuesPerField)
	relations := newOrderedSet(maxValuesPerField)
	rights := newOrderedSet(maxValuesPerField)
	identifiers := newOrderedSet(maxValuesPerField)
	dois := newCIOrderedSet(maxValuesPerField)
	funderDOIs := newCIOrderedSet(maxValuesPerField)

	dcDepth := r.depth
	for r.depth >= dcDepth {
		tok, err := r.nextToken()
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return err
			}
			var up *UpstreamError
			if errors.As(err, &up) {
				return up
			}
			return &UpstreamError{Message: "malformed oai_dc metadata XML"}
		}
		se, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}
		if se.Name.Space != nsDC {
			if err := r.skipElement("oai_dc"); err != nil {
				return err
			}
			continue
		}
		raw, err := r.readElementText("oai_dc")
		if err != nil {
			return err
		}
		valMulti := cleanMultiline(raw)
		if valMulti == "" || valMulti == dspacePlaceholder {
			continue
		}
		valSingle := cleanSingleLine(raw)
		if valSingle == "" || valSingle == dspacePlaceholder {
			continue
		}
		switch se.Name.Local {
		case "title":
			if err := titles.add(valSingle); err != nil {
				return err
			}
		case "creator":
			if err := creators.add(valSingle); err != nil {
				return err
			}
		case "contributor":
			if err := contributors.add(valSingle); err != nil {
				return err
			}
		case "subject":
			if err := subjects.add(valSingle); err != nil {
				return err
			}
		case "description":
			if err := descriptions.add(valMulti); err != nil {
				return err
			}
		case "publisher":
			if rec.Publisher == "" {
				rec.Publisher = valSingle
			}
		case "date":
			if err := dates.add(valSingle); err != nil {
				return err
			}
		case "type":
			if err := resourceTypes.add(valSingle); err != nil {
				return err
			}
		case "language":
			if err := languages.add(valSingle); err != nil {
				return err
			}
		case "relation":
			if err := relations.add(valSingle); err != nil {
				return err
			}
		case "rights":
			if err := rights.add(valSingle); err != nil {
				return err
			}
		case "identifier":
			if err := identifiers.add(valSingle); err != nil {
				return err
			}
			// Extract DOI strictly from raw text (preserving newlines so line-wrapped citations are rejected!).
			if doi, isFunder := ExtractDOI(raw); doi != "" {
				if isFunder {
					if err := funderDOIs.add(doi); err != nil {
						return err
					}
				} else {
					if err := dois.add(doi); err != nil {
						return err
					}
				}
			}
		}
	}

	if len(titles.items) > 0 {
		rec.Title = titles.items[0]
		if len(titles.items) > 1 {
			rec.Titles = titles.items
		}
	}
	rec.Creators = creators.items
	rec.Contributors = contributors.items
	rec.Subjects = subjects.items
	rec.Descriptions = descriptions.items
	rec.Dates = dates.items
	rec.ResourceTypes = resourceTypes.items
	rec.Languages = languages.items
	rec.Relations = relations.items
	rec.Rights = rights.items
	rec.Identifiers = identifiers.items
	rec.DOIs = dois.items
	rec.FunderDOIs = funderDOIs.items
	return nil
}

func parseDataCiteMetadataStream(r *xmlReader, rootNS string, rec *Record) error {
	titles := newOrderedSet(maxValuesPerField)
	creators := newOrderedSet(maxValuesPerField)
	contributors := newOrderedSet(maxValuesPerField)
	subjects := newOrderedSet(maxValuesPerField)
	descriptions := newOrderedSet(maxValuesPerField)
	dates := newOrderedSet(maxValuesPerField)
	resourceTypes := newOrderedSet(maxValuesPerField)
	languages := newOrderedSet(maxValuesPerField)
	rights := newOrderedSet(maxValuesPerField)
	rightsURIs := newOrderedSet(maxValuesPerField)
	identifiers := newOrderedSet(maxValuesPerField)
	explicitDOIs := newCIOrderedSet(maxValuesPerField)
	inferredDOIs := newCIOrderedSet(maxValuesPerField)
	funderDOIs := newCIOrderedSet(maxValuesPerField)

	resDepth := r.depth
	for r.depth >= resDepth {
		tok, err := r.nextToken()
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return err
			}
			var up *UpstreamError
			if errors.As(err, &up) {
				return up
			}
			return &UpstreamError{Message: "malformed datacite metadata XML"}
		}
		se, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}
		if se.Name.Space != rootNS {
			if err := r.skipElement("datacite"); err != nil {
				return err
			}
			continue
		}
		switch se.Name.Local {
		case "identifier":
			idType, _ := getAttr(se.Attr, "identifierType")
			raw, err := r.readElementText("datacite")
			if err != nil {
				return err
			}
			v := cleanSingleLine(raw)
			if v == "" || v == dspacePlaceholder {
				continue
			}
			if err := identifiers.add(v); err != nil {
				return err
			}
			if doi, isFunder := ExtractDOI(raw); doi != "" {
				if isFunder {
					if err := funderDOIs.add(doi); err != nil {
						return err
					}
				} else if strings.EqualFold(strings.TrimSpace(idType), "DOI") {
					if err := explicitDOIs.add(doi); err != nil {
						return err
					}
				} else {
					if err := inferredDOIs.add(doi); err != nil {
						return err
					}
				}
			}
		case "alternateIdentifiers":
			d := r.depth
			for r.depth >= d {
				ctok, err := r.nextToken()
				if err != nil {
					return normalizeXMLStreamErr(err, "datacite")
				}
				cse, ok := ctok.(xml.StartElement)
				if !ok {
					continue
				}
				if cse.Name.Space == rootNS && cse.Name.Local == "alternateIdentifier" {
					idType, _ := getAttr(cse.Attr, "identifierType")
					if idType == "" {
						idType, _ = getAttr(cse.Attr, "alternateIdentifierType")
					}
					raw, err := r.readElementText("datacite")
					if err != nil {
						return err
					}
					v := cleanSingleLine(raw)
					if v == "" || v == dspacePlaceholder {
						continue
					}
					if err := identifiers.add(v); err != nil {
						return err
					}
					if doi, isFunder := ExtractDOI(raw); doi != "" {
						if isFunder {
							if err := funderDOIs.add(doi); err != nil {
								return err
							}
						} else if strings.EqualFold(strings.TrimSpace(idType), "DOI") {
							if err := explicitDOIs.add(doi); err != nil {
								return err
							}
						} else {
							if err := inferredDOIs.add(doi); err != nil {
								return err
							}
						}
					}
				} else if err := r.skipElement("datacite"); err != nil {
					return err
				}
			}
		case "titles":
			d := r.depth
			for r.depth >= d {
				ctok, err := r.nextToken()
				if err != nil {
					return normalizeXMLStreamErr(err, "datacite")
				}
				cse, ok := ctok.(xml.StartElement)
				if !ok {
					continue
				}
				if cse.Name.Space == rootNS && cse.Name.Local == "title" {
					raw, err := r.readElementText("datacite")
					if err != nil {
						return err
					}
					if v := cleanSingleLine(raw); v != "" && v != dspacePlaceholder {
						if err := titles.add(v); err != nil {
							return err
						}
					}
				} else if err := r.skipElement("datacite"); err != nil {
					return err
				}
			}
		case "creators":
			d := r.depth
			for r.depth >= d {
				ctok, err := r.nextToken()
				if err != nil {
					return normalizeXMLStreamErr(err, "datacite")
				}
				cse, ok := ctok.(xml.StartElement)
				if !ok {
					continue
				}
				if cse.Name.Space == rootNS && cse.Name.Local == "creator" {
					name, err := parseDataCitePerson(r, rootNS, "creatorName")
					if err != nil {
						return err
					}
					if name != "" && name != dspacePlaceholder {
						if err := creators.add(name); err != nil {
							return err
						}
					}
				} else if err := r.skipElement("datacite"); err != nil {
					return err
				}
			}
		case "contributors":
			d := r.depth
			for r.depth >= d {
				ctok, err := r.nextToken()
				if err != nil {
					return normalizeXMLStreamErr(err, "datacite")
				}
				cse, ok := ctok.(xml.StartElement)
				if !ok {
					continue
				}
				if cse.Name.Space == rootNS && cse.Name.Local == "contributor" {
					name, err := parseDataCitePerson(r, rootNS, "contributorName")
					if err != nil {
						return err
					}
					if name != "" && name != dspacePlaceholder {
						if err := contributors.add(name); err != nil {
							return err
						}
					}
				} else if err := r.skipElement("datacite"); err != nil {
					return err
				}
			}
		case "publisher":
			raw, err := r.readElementText("datacite")
			if err != nil {
				return err
			}
			if v := cleanSingleLine(raw); v != "" && v != dspacePlaceholder && rec.Publisher == "" {
				rec.Publisher = v
			}
		case "publicationYear":
			raw, err := r.readElementText("datacite")
			if err != nil {
				return err
			}
			yrRaw := strings.TrimSpace(raw)
			if yrRaw != "" && yrRaw != dspacePlaceholder && rec.PublicationYear == nil {
				if yr, err := ParseStrictBase10Int(yrRaw); err == nil && yr >= 1000 && yr <= 9999 {
					rec.PublicationYear = &yr
				} else {
					rec.QualityNotes = append(rec.QualityNotes, "invalid_publication_year_omitted")
				}
			}
		case "resourceType":
			gen, _ := getAttr(se.Attr, "resourceTypeGeneral")
			raw, err := r.readElementText("datacite")
			if err != nil {
				return err
			}
			if rt := cleanSingleLine(gen); rt != "" && rt != dspacePlaceholder {
				if err := resourceTypes.add(rt); err != nil {
					return err
				}
			}
			if rt := cleanSingleLine(raw); rt != "" && rt != dspacePlaceholder {
				if err := resourceTypes.add(rt); err != nil {
					return err
				}
			}
		case "subjects":
			d := r.depth
			for r.depth >= d {
				ctok, err := r.nextToken()
				if err != nil {
					return normalizeXMLStreamErr(err, "datacite")
				}
				cse, ok := ctok.(xml.StartElement)
				if !ok {
					continue
				}
				if cse.Name.Space == rootNS && cse.Name.Local == "subject" {
					raw, err := r.readElementText("datacite")
					if err != nil {
						return err
					}
					if v := cleanSingleLine(raw); v != "" && v != dspacePlaceholder {
						if err := subjects.add(v); err != nil {
							return err
						}
					}
				} else if err := r.skipElement("datacite"); err != nil {
					return err
				}
			}
		case "dates":
			d := r.depth
			for r.depth >= d {
				ctok, err := r.nextToken()
				if err != nil {
					return normalizeXMLStreamErr(err, "datacite")
				}
				cse, ok := ctok.(xml.StartElement)
				if !ok {
					continue
				}
				if cse.Name.Space == rootNS && cse.Name.Local == "date" {
					raw, err := r.readElementText("datacite")
					if err != nil {
						return err
					}
					if v := cleanSingleLine(raw); v != "" && v != dspacePlaceholder {
						if err := dates.add(v); err != nil {
							return err
						}
					}
				} else if err := r.skipElement("datacite"); err != nil {
					return err
				}
			}
		case "language":
			raw, err := r.readElementText("datacite")
			if err != nil {
				return err
			}
			if v := cleanSingleLine(raw); v != "" && v != dspacePlaceholder {
				if err := languages.add(v); err != nil {
					return err
				}
			}
		case "descriptions":
			d := r.depth
			for r.depth >= d {
				ctok, err := r.nextToken()
				if err != nil {
					return normalizeXMLStreamErr(err, "datacite")
				}
				cse, ok := ctok.(xml.StartElement)
				if !ok {
					continue
				}
				if cse.Name.Space == rootNS && cse.Name.Local == "description" {
					raw, err := r.readElementText("datacite")
					if err != nil {
						return err
					}
					if v := cleanMultiline(raw); v != "" && v != dspacePlaceholder {
						if err := descriptions.add(v); err != nil {
							return err
						}
					}
				} else if err := r.skipElement("datacite"); err != nil {
					return err
				}
			}
		case "rightsList":
			d := r.depth
			for r.depth >= d {
				ctok, err := r.nextToken()
				if err != nil {
					return normalizeXMLStreamErr(err, "datacite")
				}
				cse, ok := ctok.(xml.StartElement)
				if !ok {
					continue
				}
				if cse.Name.Space == rootNS && cse.Name.Local == "rights" {
					uriRaw, _ := getAttr(cse.Attr, "rightsURI")
					raw, err := r.readElementText("datacite")
					if err != nil {
						return err
					}
					if v := cleanSingleLine(raw); v != "" && v != dspacePlaceholder {
						if err := rights.add(v); err != nil {
							return err
						}
					}
					if uri := strings.TrimSpace(uriRaw); uri != "" && uri != dspacePlaceholder {
						if validURI, ok := validateRightsURI(uri); ok {
							if err := rightsURIs.add(validURI); err != nil {
								return err
							}
						}
					}
				} else if err := r.skipElement("datacite"); err != nil {
					return err
				}
			}
		case "fundingReferences":
			d := r.depth
			for r.depth >= d {
				ctok, err := r.nextToken()
				if err != nil {
					return normalizeXMLStreamErr(err, "datacite")
				}
				cse, ok := ctok.(xml.StartElement)
				if !ok {
					continue
				}
				if cse.Name.Space == rootNS && cse.Name.Local == "fundingReference" {
					fDepth := r.depth
					for r.depth >= fDepth {
						ftok, err := r.nextToken()
						if err != nil {
							return normalizeXMLStreamErr(err, "datacite")
						}
						fse, ok := ftok.(xml.StartElement)
						if !ok {
							continue
						}
						if fse.Name.Space == rootNS && fse.Name.Local == "funderIdentifier" {
							raw, err := r.readElementText("datacite")
							if err != nil {
								return err
							}
							if doi, _ := ExtractDOI(raw); doi != "" {
								if err := funderDOIs.add(doi); err != nil {
									return err
								}
							}
						} else if err := r.skipElement("datacite"); err != nil {
							return err
						}
					}
				} else if err := r.skipElement("datacite"); err != nil {
					return err
				}
			}
		default:
			if err := r.skipElement("datacite"); err != nil {
				return err
			}
		}
	}

	// Merge explicit typed DOIs ahead of inferred DOIs.
	mergedDOIs := newCIOrderedSet(maxValuesPerField)
	for _, d := range explicitDOIs.items {
		if err := mergedDOIs.add(d); err != nil {
			return err
		}
	}
	for _, d := range inferredDOIs.items {
		if err := mergedDOIs.add(d); err != nil {
			return err
		}
	}

	if len(titles.items) > 0 {
		rec.Title = titles.items[0]
		if len(titles.items) > 1 {
			rec.Titles = titles.items
		}
	}
	rec.Creators = creators.items
	rec.Contributors = contributors.items
	rec.Subjects = subjects.items
	rec.Descriptions = descriptions.items
	rec.Dates = dates.items
	rec.ResourceTypes = resourceTypes.items
	rec.Languages = languages.items
	rec.Rights = rights.items
	rec.RightsURIs = rightsURIs.items
	rec.Identifiers = identifiers.items
	rec.DOIs = mergedDOIs.items
	rec.FunderDOIs = funderDOIs.items
	return nil
}

func parseDataCitePerson(r *xmlReader, rootNS, primaryElem string) (string, error) {
	var primary, fallback string
	d := r.depth
	for r.depth >= d {
		tok, err := r.nextToken()
		if err != nil {
			return "", normalizeXMLStreamErr(err, "datacite")
		}
		se, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}
		if se.Name.Space == rootNS && se.Name.Local == primaryElem {
			raw, err := r.readElementText("datacite")
			if err != nil {
				return "", err
			}
			if primary == "" {
				primary = cleanSingleLine(raw)
			}
		} else if se.Name.Space == rootNS && (se.Name.Local == "creatorName" || se.Name.Local == "contributorName") {
			raw, err := r.readElementText("datacite")
			if err != nil {
				return "", err
			}
			if fallback == "" {
				fallback = cleanSingleLine(raw)
			}
		} else if err := r.skipElement("datacite"); err != nil {
			return "", err
		}
	}
	if primary != "" {
		return primary, nil
	}
	return fallback, nil
}

func normalizeXMLStreamErr(err error, kind string) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	var up *UpstreamError
	if errors.As(err, &up) {
		return up
	}
	return &UpstreamError{Message: fmt.Sprintf("malformed %s metadata XML", kind)}
}

// deriveAccessRights derives AccessRights and *bool OpenAccess ONLY when exact, unambiguous
// standard access vocabulary labels or recognized COAR / info:eu-repo URIs appear in Rights
// or RightsURIs. Free-text negated/future prose, unrelated hostnames, and license-only URIs
// never produce an access classification; conflicting evidence omits the derived fields.
func deriveAccessRights(rec *Record) {
	seen := make(map[string]bool)
	var ordered []string
	recordStatus := func(status string) {
		if status == "" {
			return
		}
		if !seen[status] {
			seen[status] = true
			ordered = append(ordered, status)
		}
	}
	for _, r := range rec.Rights {
		recordStatus(classifyAccessToken(r))
	}
	for _, uri := range rec.RightsURIs {
		recordStatus(classifyAccessToken(uri))
	}
	if len(ordered) == 0 {
		return
	}
	if len(ordered) > 1 {
		rec.QualityNotes = append(rec.QualityNotes, fmt.Sprintf("conflicting_access_rights: %s", strings.Join(ordered, ", ")))
		return
	}
	rec.AccessRights = ordered[0]
	oa := ordered[0] == "openAccess"
	rec.OpenAccess = &oa
}

func classifyAccessToken(raw string) string {
	s := strings.ToLower(cleanSingleLine(raw))
	if s == "" {
		return ""
	}
	// Exact controlled vocabulary labels and info:eu-repo URIs.
	switch s {
	case "openaccess", "open access", "info:eu-repo/semantics/openaccess":
		return "openAccess"
	case "closedaccess", "closed access", "info:eu-repo/semantics/closedaccess":
		return "closedAccess"
	case "embargoedaccess", "embargoed access", "info:eu-repo/semantics/embargoedaccess":
		return "embargoedAccess"
	case "restrictedaccess", "restricted access", "info:eu-repo/semantics/restrictedaccess":
		return "restrictedAccess"
	}

	// Exact recognized COAR Access Rights vocabulary URIs only.
	if strings.HasPrefix(s, "http://") || strings.HasPrefix(s, "https://") {
		u, err := url.Parse(strings.TrimSpace(raw))
		if err != nil || u == nil || u.User != nil || u.Port() != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
			return ""
		}
		host := strings.ToLower(u.Hostname())
		p := strings.TrimRight(strings.ToLower(u.Path), "/")
		var code string
		switch host {
		case "purl.org":
			if strings.HasPrefix(p, "/coar/access_right/") {
				code = strings.TrimPrefix(p, "/coar/access_right/")
			}
		case "vocabularies.coar-repositories.org":
			if strings.HasPrefix(p, "/access_rights/") {
				code = strings.TrimPrefix(p, "/access_rights/")
			}
		default:
			return ""
		}
		switch code {
		case "c_abf2":
			return "openAccess"
		case "c_14cb":
			return "closedAccess"
		case "c_f1cf":
			return "embargoedAccess"
		case "c_16ec":
			return "restrictedAccess"
		}
	}
	return ""
}

func parseOptionalNonNegInt(raw, field string) (*int, string) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil, ""
	}
	v, err := strconv.Atoi(s)
	if err != nil || v < 0 {
		return nil, fmt.Sprintf("omitted unparseable %s value", field)
	}
	return &v, ""
}

// rfc5322NamedOffsets maps standard RFC 5322 (Section 4.3) and unambiguous European named zones
// to fixed UTC offsets independently of the host machine's local time zone.
var rfc5322NamedOffsets = map[string]int{
	"UTC":  0,
	"GMT":  0,
	"UT":   0,
	"Z":    0,
	"EST":  -5 * 3600,
	"EDT":  -4 * 3600,
	"CST":  -6 * 3600,
	"CDT":  -5 * 3600,
	"MST":  -7 * 3600,
	"MDT":  -6 * 3600,
	"PST":  -8 * 3600,
	"PDT":  -7 * 3600,
	"CET":  +1 * 3600,
	"CEST": +2 * 3600,
}

func normalizeOptionalTimestamp(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	// RFC 3339 / Atom timestamps: preserve fractional seconds if present.
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		if t.Nanosecond() != 0 {
			return t.UTC().Format(time.RFC3339Nano)
		}
		return t.UTC().Format(time.RFC3339)
	}
	// Numeric-offset RFC 1123 / RFC 5322 mail dates (independent of host TZ).
	for _, layout := range []string{
		time.RFC1123Z,
		"Mon, 2 Jan 2006 15:04:05 -0700",
		"02 Jan 2006 15:04:05 -0700",
		"2 Jan 2006 15:04:05 -0700",
	} {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC().Format(time.RFC3339)
		}
	}
	// Named-abbreviation RFC 5322 / RSS 2.0 mail dates: resolve strictly via fixed offset table
	// rather than host local TZ; preserve original on unrecognized abbreviations.
	if idx := strings.LastIndexByte(s, ' '); idx > 0 && idx+1 < len(s) {
		tzName := strings.TrimSpace(s[idx+1:])
		if offset, ok := rfc5322NamedOffsets[tzName]; ok {
			datePart := strings.TrimSpace(s[:idx])
			loc := time.FixedZone(tzName, offset)
			for _, layout := range []string{
				"Mon, 02 Jan 2006 15:04:05",
				"Mon, 2 Jan 2006 15:04:05",
				"02 Jan 2006 15:04:05",
				"2 Jan 2006 15:04:05",
			} {
				if t, err := time.ParseInLocation(layout, datePart, loc); err == nil {
					return t.UTC().Format(time.RFC3339)
				}
			}
		}
	}
	return cleanSingleLine(s)
}

func validateHTTPURL(raw string) (string, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || !utf8.ValidString(trimmed) || HasControlChars(trimmed) {
		return "", false
	}
	u, err := url.Parse(trimmed)
	if err != nil || u == nil {
		return "", false
	}
	scheme := strings.ToLower(u.Scheme)
	if (scheme != "http" && scheme != "https") || u.Host == "" || u.User != nil {
		return "", false
	}
	return u.String(), true
}

func validateRightsURI(raw string) (string, bool) {
	if u, ok := validateHTTPURL(raw); ok {
		return u, true
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || !utf8.ValidString(trimmed) || HasControlChars(trimmed) || strings.ContainsAny(trimmed, " \t\r\n") {
		return "", false
	}
	lower := strings.ToLower(trimmed)
	if strings.HasPrefix(lower, "info:") || strings.HasPrefix(lower, "urn:") {
		return trimmed, true
	}
	return "", false
}

func cleanSingleLine(s string) string {
	fields := strings.Fields(s)
	return strings.Join(fields, " ")
}

func cleanMultiline(s string) string {
	normalized := strings.ReplaceAll(s, "\r\n", "\n")
	normalized = strings.ReplaceAll(normalized, "\r", "\n")
	lines := strings.Split(normalized, "\n")
	var out []string
	blankRun := false
	for _, line := range lines {
		t := strings.TrimSpace(line)
		if t == "" {
			if len(out) > 0 && !blankRun {
				out = append(out, "")
				blankRun = true
			}
			continue
		}
		out = append(out, t)
		blankRun = false
	}
	return strings.TrimSpace(strings.Join(out, "\n"))
}
