package csic

import (
	"bytes"
	"encoding/xml"
	"fmt"
	"io"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	nsOpenSearch = "http://a9.com/-/spec/opensearch/1.1/"
	nsDC         = "http://purl.org/dc/elements/1.1/"
	nsOAIDC      = "http://www.openarchives.org/OAI/2.0/oai_dc/"
	nsDataCite4  = "http://datacite.org/schema/kernel-4"
	nsDataCite3  = "http://datacite.org/schema/kernel-3"
)

const dspacePlaceholder = "#PLACEHOLDER_PARENT_METADATA_VALUE#"

func newSafeXMLDecoder(data []byte) *xml.Decoder {
	dec := xml.NewDecoder(bytes.NewReader(data))
	// Strict XML parsing with no custom entity expansion.
	dec.Strict = true
	dec.Entity = map[string]string{}
	return dec
}

// --- OpenSearch Atom XML ---

type atomFeedXML struct {
	XMLName      xml.Name       `xml:"feed"`
	Title        string         `xml:"title"`
	Updated      string         `xml:"updated"`
	TotalResults string         `xml:"http://a9.com/-/spec/opensearch/1.1/ totalResults"`
	ItemsPerPage string         `xml:"http://a9.com/-/spec/opensearch/1.1/ itemsPerPage"`
	StartIndex   string         `xml:"http://a9.com/-/spec/opensearch/1.1/ startIndex"`
	Entries      []atomEntryXML `xml:"entry"`
}

type atomEntryXML struct {
	Title     string          `xml:"title"`
	ID        string          `xml:"id"`
	Links     []atomLinkXML   `xml:"link"`
	Authors   []atomAuthorXML `xml:"author"`
	Published string          `xml:"published"`
	Updated   string          `xml:"updated"`
	DCDate    string          `xml:"http://purl.org/dc/elements/1.1/ date"`
	Summary   string          `xml:"summary"`
}

type atomLinkXML struct {
	Href string `xml:"href,attr"`
	Rel  string `xml:"rel,attr"`
}

type atomAuthorXML struct {
	Name string `xml:"name"`
}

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
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return parsedOpenSearch{}, &UpstreamError{Message: "empty OpenSearch Atom response from Digital.CSIC"}
	}
	var feed atomFeedXML
	if err := newSafeXMLDecoder(trimmed).Decode(&feed); err != nil {
		return parsedOpenSearch{}, &UpstreamError{Message: "malformed OpenSearch Atom XML from Digital.CSIC"}
	}
	if feed.XMLName.Local != "feed" {
		return parsedOpenSearch{}, &UpstreamError{Message: "unexpected root XML element in OpenSearch response"}
	}

	var out parsedOpenSearch
	out.FeedUpdated = normalizeOptionalTimestamp(feed.Updated)

	if tr, warn := parseOptionalNonNegInt(feed.TotalResults, "opensearch:totalResults"); warn != "" {
		out.Warnings = append(out.Warnings, warn)
	} else {
		out.TotalResults = tr
	}
	if ipp, warn := parseOptionalNonNegInt(feed.ItemsPerPage, "opensearch:itemsPerPage"); warn != "" {
		out.Warnings = append(out.Warnings, warn)
	} else {
		out.ItemsPerPage = ipp
	}
	if si, warn := parseOptionalNonNegInt(feed.StartIndex, "opensearch:startIndex"); warn != "" {
		out.Warnings = append(out.Warnings, warn)
	} else {
		out.StartIndex = si
	}

	out.Entries = make([]SearchEntry, 0, len(feed.Entries))
	for _, raw := range feed.Entries {
		entry := SearchEntry{
			Title:     cleanMultiline(raw.Title),
			Published: normalizeOptionalTimestamp(raw.Published),
			Updated:   normalizeOptionalTimestamp(raw.Updated),
			DCDate:    normalizeOptionalTimestamp(raw.DCDate),
			Summary:   cleanMultiline(raw.Summary),
		}
		var linkURL string
		for _, l := range raw.Links {
			href := strings.TrimSpace(l.Href)
			if href == "" {
				continue
			}
			if l.Rel == "" || strings.EqualFold(l.Rel, "alternate") {
				linkURL = href
				break
			}
			if linkURL == "" {
				linkURL = href
			}
		}
		if linkURL == "" {
			linkURL = strings.TrimSpace(raw.ID)
		}
		if linkURL != "" {
			if validURL, ok := validateHTTPURL(linkURL); ok {
				entry.URL = validURL
			} else {
				entry.QualityNotes = append(entry.QualityNotes, "invalid_url_omitted")
			}
		}

		handle := ExtractHandle(raw.ID)
		if handle == "" {
			handle = ExtractHandle(linkURL)
		}
		if handle != "" {
			entry.Handle = handle
			entry.OAIIdentifier = "oai:digital.csic.es:" + handle
		}

		for _, a := range raw.Authors {
			if name := cleanSingleLine(a.Name); name != "" {
				entry.Authors = appendUnique(entry.Authors, name)
			}
		}
		if entry.Title == "" && entry.Handle == "" && entry.URL == "" {
			out.Warnings = append(out.Warnings, "skipped empty OpenSearch Atom entry")
			continue
		}
		out.Entries = append(out.Entries, entry)
	}
	return out, nil
}

// --- Site Recent RSS 2.0 XML ---

type rssDocXML struct {
	XMLName xml.Name      `xml:"rss"`
	Channel rssChannelXML `xml:"channel"`
}

type rssChannelXML struct {
	Title   string       `xml:"title"`
	PubDate string       `xml:"pubDate"`
	DCDate  string       `xml:"http://purl.org/dc/elements/1.1/ date"`
	Items   []rssItemXML `xml:"item"`
}

type rssItemXML struct {
	Title       string `xml:"title"`
	Link        string `xml:"link"`
	Description string `xml:"description"`
	PubDate     string `xml:"pubDate"`
	DCDate      string `xml:"http://purl.org/dc/elements/1.1/ date"`
	GUID        string `xml:"guid"`
}

type parsedRSS struct {
	FeedUpdated string
	Items       []RecentItem
	Warnings    []string
}

// ParseSiteRSS parses Digital.CSIC's site-wide recent items RSS 2.0 XML feed.
func ParseSiteRSS(data []byte) (parsedRSS, error) {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return parsedRSS{}, &UpstreamError{Message: "empty RSS 2.0 response from Digital.CSIC"}
	}
	var doc rssDocXML
	if err := newSafeXMLDecoder(trimmed).Decode(&doc); err != nil {
		return parsedRSS{}, &UpstreamError{Message: "malformed RSS 2.0 XML from Digital.CSIC"}
	}
	if doc.XMLName.Local != "rss" {
		return parsedRSS{}, &UpstreamError{Message: "unexpected root XML element in RSS response"}
	}

	var out parsedRSS
	out.FeedUpdated = normalizeOptionalTimestamp(doc.Channel.DCDate)
	if out.FeedUpdated == "" {
		out.FeedUpdated = normalizeOptionalTimestamp(doc.Channel.PubDate)
	}

	out.Items = make([]RecentItem, 0, len(doc.Channel.Items))
	for _, raw := range doc.Channel.Items {
		item := RecentItem{
			Title:       cleanSingleLine(raw.Title),
			Published:   normalizeOptionalTimestamp(raw.PubDate),
			DCDate:      normalizeOptionalTimestamp(raw.DCDate),
			Description: cleanMultiline(raw.Description),
		}
		if link := strings.TrimSpace(raw.Link); link != "" {
			if validURL, ok := validateHTTPURL(link); ok {
				item.URL = validURL
			} else {
				item.QualityNotes = append(item.QualityNotes, "invalid_url_omitted")
			}
		}
		handle := ExtractHandle(raw.GUID)
		if handle == "" {
			handle = ExtractHandle(raw.Link)
		}
		if handle != "" {
			item.Handle = handle
			item.OAIIdentifier = "oai:digital.csic.es:" + handle
		}
		item.Authors = extractRSSAuthors(raw.Description)
		if item.Title == "" && item.Handle == "" && item.URL == "" {
			out.Warnings = append(out.Warnings, "skipped empty RSS item")
			continue
		}
		out.Items = append(out.Items, item)
	}
	return out, nil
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
		var authors []string
		for _, part := range strings.Split(rest, ";") {
			if name := cleanSingleLine(part); name != "" {
				authors = appendUnique(authors, name)
			}
		}
		return authors
	}
	return nil
}

// --- OAI-PMH 2.0 XML ---

type oaiEnvelopeXML struct {
	XMLName      xml.Name           `xml:"OAI-PMH"`
	ResponseDate string             `xml:"responseDate"`
	Errors       []oaiErrorXML      `xml:"error"`
	Identify     *oaiIdentifyXML    `xml:"Identify"`
	GetRecord    *oaiGetRecordXML   `xml:"GetRecord"`
	ListSets     *oaiListSetsXML    `xml:"ListSets"`
	ListRecords  *oaiListRecordsXML `xml:"ListRecords"`
}

type oaiErrorXML struct {
	Code    string `xml:"code,attr"`
	Message string `xml:",chardata"`
}

type oaiIdentifyXML struct {
	RepositoryName    string   `xml:"repositoryName"`
	BaseURL           string   `xml:"baseURL"`
	ProtocolVersion   string   `xml:"protocolVersion"`
	AdminEmails       []string `xml:"adminEmail"`
	EarliestDatestamp string   `xml:"earliestDatestamp"`
	DeletedRecord     string   `xml:"deletedRecord"`
	Granularity       string   `xml:"granularity"`
}

type oaiGetRecordXML struct {
	Record *oaiRecordXML `xml:"record"`
}

type oaiListSetsXML struct {
	Sets            []oaiSetXML         `xml:"set"`
	ResumptionToken *oaiResumptionToken `xml:"resumptionToken"`
}

type oaiSetXML struct {
	SetSpec string `xml:"setSpec"`
	SetName string `xml:"setName"`
}

type oaiListRecordsXML struct {
	Records         []oaiRecordXML      `xml:"record"`
	ResumptionToken *oaiResumptionToken `xml:"resumptionToken"`
}

type oaiResumptionToken struct {
	CompleteListSize string `xml:"completeListSize,attr"`
	Cursor           string `xml:"cursor,attr"`
	Value            string `xml:",chardata"`
}

type oaiRecordXML struct {
	Header   oaiHeaderXML   `xml:"header"`
	Metadata oaiMetadataXML `xml:"metadata"`
}

type oaiHeaderXML struct {
	Status     string   `xml:"status,attr"`
	Identifier string   `xml:"identifier"`
	Datestamp  string   `xml:"datestamp"`
	SetSpecs   []string `xml:"setSpec"`
}

type oaiMetadataXML struct {
	Inner []byte `xml:",innerxml"`
}

func decodeOAIEnvelope(data []byte) (*oaiEnvelopeXML, error) {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return nil, &UpstreamError{Message: "empty OAI-PMH response from Digital.CSIC"}
	}
	var env oaiEnvelopeXML
	if err := newSafeXMLDecoder(trimmed).Decode(&env); err != nil {
		return nil, &UpstreamError{Message: "malformed OAI-PMH XML from Digital.CSIC"}
	}
	if env.XMLName.Local != "OAI-PMH" {
		return nil, &UpstreamError{Message: "unexpected root XML element in OAI-PMH response"}
	}
	if len(env.Errors) > 0 {
		return nil, mapOAIError(env.Errors[0])
	}
	return &env, nil
}

func mapOAIError(e oaiErrorXML) error {
	code := strings.TrimSpace(e.Code)
	msg := cleanSingleLine(e.Message)
	if msg == "" {
		msg = code
	}
	switch code {
	case "idDoesNotExist", "noRecordsMatch":
		return &NotFoundError{Message: fmt.Sprintf("OAI-PMH %s: %s", code, msg)}
	case "badArgument", "badResumptionToken", "cannotDisseminateFormat", "badVerb", "noSetHierarchy":
		return &ValidationError{Message: fmt.Sprintf("OAI-PMH %s: %s", code, msg)}
	default:
		if code == "" {
			code = "error"
		}
		return &UpstreamError{Message: fmt.Sprintf("OAI-PMH %s: %s", code, msg)}
	}
}

// ParseOAIIdentify parses an OAI-PMH Identify response.
func ParseOAIIdentify(data []byte) (IdentifyResult, error) {
	env, err := decodeOAIEnvelope(data)
	if err != nil {
		return IdentifyResult{}, err
	}
	if env.Identify == nil {
		return IdentifyResult{}, &UpstreamError{Message: "OAI-PMH response missing <Identify> element"}
	}
	res := IdentifyResult{
		ResponseDate:      normalizeOptionalTimestamp(env.ResponseDate),
		RepositoryName:    cleanSingleLine(env.Identify.RepositoryName),
		BaseURL:           strings.TrimSpace(env.Identify.BaseURL),
		ProtocolVersion:   cleanSingleLine(env.Identify.ProtocolVersion),
		EarliestDatestamp: cleanSingleLine(env.Identify.EarliestDatestamp),
		DeletedRecord:     cleanSingleLine(env.Identify.DeletedRecord),
		Granularity:       cleanSingleLine(env.Identify.Granularity),
		Source:            SourceOAIPMH,
	}
	for _, em := range env.Identify.AdminEmails {
		if cleaned := cleanSingleLine(em); cleaned != "" {
			res.AdminEmails = appendUnique(res.AdminEmails, cleaned)
		}
	}
	return res, nil
}

// ParseOAIGetRecord parses an OAI-PMH GetRecord response (oai_dc or datacite).
func ParseOAIGetRecord(data []byte, prefix string) (Record, string, []string, error) {
	env, err := decodeOAIEnvelope(data)
	if err != nil {
		return Record{}, "", nil, err
	}
	if env.GetRecord == nil || env.GetRecord.Record == nil {
		return Record{}, "", nil, &UpstreamError{Message: "OAI-PMH GetRecord response missing <record> element"}
	}
	rec, warns, err := normalizeOAIRecord(*env.GetRecord.Record, prefix)
	if err != nil {
		return Record{}, "", nil, err
	}
	return rec, normalizeOptionalTimestamp(env.ResponseDate), warns, nil
}

// ParseOAIListSets parses a single page of OAI-PMH ListSets.
func ParseOAIListSets(data []byte) (parsedSets, error) {
	env, err := decodeOAIEnvelope(data)
	if err != nil {
		return parsedSets{}, err
	}
	if env.ListSets == nil {
		return parsedSets{}, &UpstreamError{Message: "OAI-PMH response missing <ListSets> element"}
	}
	var out parsedSets
	out.ResponseDate = normalizeOptionalTimestamp(env.ResponseDate)
	out.Sets = make([]Set, 0, len(env.ListSets.Sets))
	for _, s := range env.ListSets.Sets {
		spec := cleanSingleLine(s.SetSpec)
		name := cleanSingleLine(s.SetName)
		if spec == "" && name == "" {
			continue
		}
		kind := ""
		switch {
		case strings.HasPrefix(spec, "com_"):
			kind = "community"
		case strings.HasPrefix(spec, "col_"):
			kind = "collection"
		}
		out.Sets = append(out.Sets, Set{
			SetSpec: spec,
			SetName: name,
			Kind:    kind,
		})
	}
	if env.ListSets.ResumptionToken != nil {
		tok := strings.TrimSpace(env.ListSets.ResumptionToken.Value)
		out.NextResumptionToken = tok
		if cls, warn := parseOptionalNonNegInt(env.ListSets.ResumptionToken.CompleteListSize, "resumptionToken/@completeListSize"); warn != "" {
			out.Warnings = append(out.Warnings, warn)
		} else {
			out.CompleteListSize = cls
		}
		if cur, warn := parseOptionalNonNegInt(env.ListSets.ResumptionToken.Cursor, "resumptionToken/@cursor"); warn != "" {
			out.Warnings = append(out.Warnings, warn)
		} else {
			out.Cursor = cur
		}
	}
	return out, nil
}

type parsedSets struct {
	ResponseDate        string
	CompleteListSize    *int
	Cursor              *int
	Sets                []Set
	NextResumptionToken string
	Warnings            []string
}

type parsedHarvest struct {
	ResponseDate        string
	CompleteListSize    *int
	Cursor              *int
	Records             []Record
	NextResumptionToken string
	Warnings            []string
}

// ParseOAIListRecords parses a single page of OAI-PMH ListRecords.
func ParseOAIListRecords(data []byte, prefix string) (parsedHarvest, error) {
	env, err := decodeOAIEnvelope(data)
	if err != nil {
		return parsedHarvest{}, err
	}
	if env.ListRecords == nil {
		return parsedHarvest{}, &UpstreamError{Message: "OAI-PMH response missing <ListRecords> element"}
	}
	var out parsedHarvest
	out.ResponseDate = normalizeOptionalTimestamp(env.ResponseDate)
	out.Records = make([]Record, 0, len(env.ListRecords.Records))
	malformedCount := 0
	for _, rawRec := range env.ListRecords.Records {
		rec, warns, err := normalizeOAIRecord(rawRec, prefix)
		if err != nil {
			malformedCount++
			continue
		}
		out.Records = append(out.Records, rec)
		out.Warnings = append(out.Warnings, warns...)
	}
	if malformedCount > 0 {
		if len(out.Records) == 0 {
			return parsedHarvest{}, &UpstreamError{Message: fmt.Sprintf("all %d record(s) in OAI-PMH ListRecords page were malformed", malformedCount)}
		}
		out.Warnings = append(out.Warnings, fmt.Sprintf("skipped %d malformed record(s) in OAI-PMH ListRecords page", malformedCount))
	}
	if env.ListRecords.ResumptionToken != nil {
		out.NextResumptionToken = strings.TrimSpace(env.ListRecords.ResumptionToken.Value)
		if cls, warn := parseOptionalNonNegInt(env.ListRecords.ResumptionToken.CompleteListSize, "resumptionToken/@completeListSize"); warn != "" {
			out.Warnings = append(out.Warnings, warn)
		} else {
			out.CompleteListSize = cls
		}
		if cur, warn := parseOptionalNonNegInt(env.ListRecords.ResumptionToken.Cursor, "resumptionToken/@cursor"); warn != "" {
			out.Warnings = append(out.Warnings, warn)
		} else {
			out.Cursor = cur
		}
	}
	return out, nil
}

func normalizeOAIRecord(raw oaiRecordXML, prefixHint string) (Record, []string, error) {
	oaiID := cleanSingleLine(raw.Header.Identifier)
	if oaiID == "" {
		return Record{}, nil, &UpstreamError{Message: "OAI-PMH record header missing <identifier>"}
	}
	rec := Record{
		OAIIdentifier:  oaiID,
		Datestamp:      normalizeOptionalTimestamp(raw.Header.Datestamp),
		Deleted:        strings.EqualFold(strings.TrimSpace(raw.Header.Status), "deleted"),
		MetadataPrefix: prefixHint,
	}
	if handle := ExtractHandle(oaiID); handle != "" {
		rec.Handle = handle
		rec.URL = DefaultBaseURL + "/handle/" + handle
	}
	for _, s := range raw.Header.SetSpecs {
		if spec := cleanSingleLine(s); spec != "" {
			rec.Sets = appendUnique(rec.Sets, spec)
		}
	}
	if rec.Deleted {
		return rec, nil, nil
	}

	inner := bytes.TrimSpace(raw.Metadata.Inner)
	if len(inner) == 0 {
		rec.QualityNotes = append(rec.QualityNotes, "missing_metadata_payload")
		return rec, nil, nil
	}

	rootName, rootNS, err := sniffRootElement(inner)
	if err != nil {
		return Record{}, nil, &UpstreamError{Message: "malformed OAI-PMH record metadata XML"}
	}

	var warns []string
	switch {
	case rootName == "dc" || rootNS == nsOAIDC:
		if rec.MetadataPrefix == "" {
			rec.MetadataPrefix = PrefixOAIDC
		}
		if err := parseOAIDCMetadata(inner, &rec); err != nil {
			return Record{}, nil, err
		}
	case rootName == "resource" || rootNS == nsDataCite4 || rootNS == nsDataCite3:
		if rec.MetadataPrefix == "" {
			rec.MetadataPrefix = PrefixDataCite
		}
		if err := parseDataCiteMetadata(inner, &rec); err != nil {
			return Record{}, nil, err
		}
	default:
		warns = append(warns, fmt.Sprintf("unrecognized OAI-PMH metadata root element <%s> for %s", rootName, oaiID))
		rec.QualityNotes = append(rec.QualityNotes, "unrecognized_metadata_schema")
	}

	deriveAccessRights(&rec)
	if len(rec.DOIs) > 0 && rec.DOI == "" {
		rec.DOI = rec.DOIs[0]
	}
	if rec.Handle == "" {
		for _, id := range rec.Identifiers {
			if h := ExtractHandle(id); h != "" {
				rec.Handle = h
				rec.URL = DefaultBaseURL + "/handle/" + h
				break
			}
		}
	}
	return rec, warns, nil
}

func sniffRootElement(inner []byte) (string, string, error) {
	dec := newSafeXMLDecoder(inner)
	for {
		tok, err := dec.Token()
		if err != nil {
			return "", "", err
		}
		if se, ok := tok.(xml.StartElement); ok {
			return se.Name.Local, se.Name.Space, nil
		}
	}
}

func parseOAIDCMetadata(inner []byte, rec *Record) error {
	dec := newSafeXMLDecoder(inner)
	depth := 0
	for {
		tok, err := dec.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			return &UpstreamError{Message: "malformed oai_dc metadata XML"}
		}
		switch t := tok.(type) {
		case xml.StartElement:
			depth++
			if depth == 2 && (t.Name.Space == nsDC || t.Name.Space == "") {
				var text string
				if err := dec.DecodeElement(&text, &t); err != nil {
					return &UpstreamError{Message: "malformed dc element in oai_dc metadata"}
				}
				depth--
				applyDCElement(rec, t.Name.Local, text)
			}
		case xml.EndElement:
			depth--
		}
	}
	if len(rec.Titles) > 0 {
		rec.Title = rec.Titles[0]
		if len(rec.Titles) == 1 {
			rec.Titles = nil
		}
	}
	return nil
}

func applyDCElement(rec *Record, local, raw string) {
	val := cleanMultiline(raw)
	if val == "" || val == dspacePlaceholder {
		return
	}
	switch local {
	case "title":
		rec.Titles = appendUnique(rec.Titles, cleanSingleLine(raw))
	case "creator":
		rec.Creators = appendUnique(rec.Creators, cleanSingleLine(raw))
	case "contributor":
		rec.Contributors = appendUnique(rec.Contributors, cleanSingleLine(raw))
	case "subject":
		rec.Subjects = appendUnique(rec.Subjects, cleanSingleLine(raw))
	case "description":
		rec.Descriptions = appendUnique(rec.Descriptions, val)
	case "publisher":
		if rec.Publisher == "" {
			rec.Publisher = cleanSingleLine(raw)
		}
	case "date":
		d := cleanSingleLine(raw)
		rec.Dates = appendUnique(rec.Dates, d)
	case "type":
		rec.ResourceTypes = appendUnique(rec.ResourceTypes, cleanSingleLine(raw))
	case "language":
		rec.Languages = appendUnique(rec.Languages, cleanSingleLine(raw))
	case "relation":
		rec.Relations = appendUnique(rec.Relations, cleanSingleLine(raw))
	case "rights":
		rec.Rights = appendUnique(rec.Rights, cleanSingleLine(raw))
	case "identifier":
		id := cleanSingleLine(raw)
		rec.Identifiers = appendUnique(rec.Identifiers, id)
		if doi, isFunder := ExtractDOI(id); doi != "" {
			if isFunder {
				rec.FunderDOIs = appendUniqueCaseInsensitive(rec.FunderDOIs, doi)
			} else {
				rec.DOIs = appendUniqueCaseInsensitive(rec.DOIs, doi)
			}
		}
	}
}

type dataciteResourceXML struct {
	Identifier           string              `xml:"identifier"`
	AlternateIdentifiers []dataciteAltIDXML  `xml:"alternateIdentifiers>alternateIdentifier"`
	Titles               []string            `xml:"titles>title"`
	Creators             []datacitePersonXML `xml:"creators>creator"`
	Contributors         []datacitePersonXML `xml:"contributors>contributor"`
	Publisher            string              `xml:"publisher"`
	PublicationYear      string              `xml:"publicationYear"`
	ResourceType         dataciteResTypeXML  `xml:"resourceType"`
	Subjects             []string            `xml:"subjects>subject"`
	Dates                []dataciteDateXML   `xml:"dates>date"`
	Language             string              `xml:"language"`
	Descriptions         []string            `xml:"descriptions>description"`
	Rights               []dataciteRightsXML `xml:"rightsList>rights"`
}

type dataciteAltIDXML struct {
	IdentifierType    string `xml:"identifierType,attr"`
	AltIdentifierType string `xml:"alternateIdentifierType,attr"`
	Value             string `xml:",chardata"`
}

type datacitePersonXML struct {
	CreatorName     string `xml:"creatorName"`
	ContributorName string `xml:"contributorName"`
}

type dataciteResTypeXML struct {
	General string `xml:"resourceTypeGeneral,attr"`
	Value   string `xml:",chardata"`
}

type dataciteDateXML struct {
	DateType string `xml:"dateType,attr"`
	Value    string `xml:",chardata"`
}

type dataciteRightsXML struct {
	RightsURI string `xml:"rightsURI,attr"`
	Value     string `xml:",chardata"`
}

func parseDataCiteMetadata(inner []byte, rec *Record) error {
	var dc dataciteResourceXML
	if err := newSafeXMLDecoder(inner).Decode(&dc); err != nil {
		return &UpstreamError{Message: "malformed datacite metadata XML"}
	}

	if id := cleanSingleLine(dc.Identifier); id != "" {
		rec.Identifiers = appendUnique(rec.Identifiers, id)
		if doi, isFunder := ExtractDOI(id); doi != "" {
			if isFunder {
				rec.FunderDOIs = appendUniqueCaseInsensitive(rec.FunderDOIs, doi)
			} else {
				rec.DOIs = appendUniqueCaseInsensitive(rec.DOIs, doi)
			}
		}
	}
	for _, alt := range dc.AlternateIdentifiers {
		v := cleanSingleLine(alt.Value)
		if v == "" {
			continue
		}
		rec.Identifiers = appendUnique(rec.Identifiers, v)
		idType := strings.ToUpper(strings.TrimSpace(alt.IdentifierType))
		if idType == "" {
			idType = strings.ToUpper(strings.TrimSpace(alt.AltIdentifierType))
		}
		if idType == "DOI" {
			if doi, isFunder := ExtractDOI(v); doi != "" {
				if isFunder {
					rec.FunderDOIs = appendUniqueCaseInsensitive(rec.FunderDOIs, doi)
				} else {
					rec.DOIs = appendUniqueCaseInsensitive(rec.DOIs, doi)
				}
			}
		} else if doi, isFunder := ExtractDOI(v); doi != "" {
			if isFunder {
				rec.FunderDOIs = appendUniqueCaseInsensitive(rec.FunderDOIs, doi)
			} else {
				rec.DOIs = appendUniqueCaseInsensitive(rec.DOIs, doi)
			}
		}
	}

	for _, t := range dc.Titles {
		if cleaned := cleanSingleLine(t); cleaned != "" {
			rec.Titles = appendUnique(rec.Titles, cleaned)
		}
	}
	if len(rec.Titles) > 0 {
		rec.Title = rec.Titles[0]
		if len(rec.Titles) == 1 {
			rec.Titles = nil
		}
	}
	for _, c := range dc.Creators {
		if name := cleanSingleLine(c.CreatorName); name != "" {
			rec.Creators = appendUnique(rec.Creators, name)
		}
	}
	for _, c := range dc.Contributors {
		name := cleanSingleLine(c.ContributorName)
		if name == "" {
			name = cleanSingleLine(c.CreatorName)
		}
		if name != "" {
			rec.Contributors = appendUnique(rec.Contributors, name)
		}
	}
	rec.Publisher = cleanSingleLine(dc.Publisher)
	if yrRaw := strings.TrimSpace(dc.PublicationYear); yrRaw != "" {
		if yr, err := ParseStrictBase10Int(yrRaw); err == nil && yr >= 1000 && yr <= 9999 {
			rec.PublicationYear = &yr
		} else {
			rec.QualityNotes = append(rec.QualityNotes, "invalid_publication_year_omitted")
		}
	}
	if rt := cleanSingleLine(dc.ResourceType.General); rt != "" {
		rec.ResourceTypes = appendUnique(rec.ResourceTypes, rt)
	}
	if rt := cleanSingleLine(dc.ResourceType.Value); rt != "" {
		rec.ResourceTypes = appendUnique(rec.ResourceTypes, rt)
	}
	for _, s := range dc.Subjects {
		if cleaned := cleanSingleLine(s); cleaned != "" {
			rec.Subjects = appendUnique(rec.Subjects, cleaned)
		}
	}
	for _, d := range dc.Dates {
		if cleaned := cleanSingleLine(d.Value); cleaned != "" {
			rec.Dates = appendUnique(rec.Dates, cleaned)
		}
	}
	if lang := cleanSingleLine(dc.Language); lang != "" {
		rec.Languages = appendUnique(rec.Languages, lang)
	}
	for _, d := range dc.Descriptions {
		if cleaned := cleanMultiline(d); cleaned != "" && cleaned != dspacePlaceholder {
			rec.Descriptions = appendUnique(rec.Descriptions, cleaned)
		}
	}
	for _, r := range dc.Rights {
		if v := cleanSingleLine(r.Value); v != "" {
			rec.Rights = appendUnique(rec.Rights, v)
		}
		if uri := strings.TrimSpace(r.RightsURI); uri != "" {
			if validURI, ok := validateHTTPURL(uri); ok {
				rec.RightsURIs = appendUnique(rec.RightsURIs, validURI)
			}
		}
	}
	return nil
}

// deriveAccessRights derives AccessRights and *bool OpenAccess ONLY when explicit standard
// access vocabulary tokens appear in Rights. Never fabricates false when rights are absent.
func deriveAccessRights(rec *Record) {
	seen := make(map[string]bool)
	var ordered []string
	recordStatus := func(status string) {
		if !seen[status] {
			seen[status] = true
			ordered = append(ordered, status)
		}
	}
	for _, r := range rec.Rights {
		lower := strings.ToLower(strings.TrimSpace(r))
		switch {
		case lower == "openaccess" || strings.HasSuffix(lower, "/openaccess") || strings.Contains(lower, "open access") || strings.Contains(lower, "/c_abf2"):
			recordStatus("openAccess")
		case lower == "closedaccess" || strings.HasSuffix(lower, "/closedaccess") || strings.Contains(lower, "closed access") || strings.Contains(lower, "/c_14cb"):
			recordStatus("closedAccess")
		case lower == "embargoedaccess" || strings.HasSuffix(lower, "/embargoedaccess") || strings.Contains(lower, "embargoed access") || strings.Contains(lower, "/c_f1cf"):
			recordStatus("embargoedAccess")
		case lower == "restrictedaccess" || strings.HasSuffix(lower, "/restrictedaccess") || strings.Contains(lower, "restricted access") || strings.Contains(lower, "/c_16ec"):
			recordStatus("restrictedAccess")
		}
	}
	if len(ordered) == 0 {
		return
	}
	if len(ordered) > 1 {
		rec.QualityNotes = append(rec.QualityNotes, "conflicting_access_rights")
		return
	}
	rec.AccessRights = ordered[0]
	oa := ordered[0] == "openAccess"
	rec.OpenAccess = &oa
}

func parseOptionalNonNegInt(raw, field string) (*int, string) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil, ""
	}
	v, err := strconv.Atoi(s)
	if err != nil || v < 0 {
		return nil, fmt.Sprintf("omitted unparseable %s value %q", field, s)
	}
	return &v, ""
}

func normalizeOptionalTimestamp(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	for _, layout := range []string{
		time.RFC3339,
		time.RFC3339Nano,
		time.RFC1123,
		time.RFC1123Z,
		"Mon, 2 Jan 2006 15:04:05 MST",
		"Mon, 2 Jan 2006 15:04:05 -0700",
	} {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC().Format(time.RFC3339)
		}
	}
	return cleanSingleLine(s)
}

func validateHTTPURL(raw string) (string, bool) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u == nil {
		return "", false
	}
	scheme := strings.ToLower(u.Scheme)
	if (scheme != "http" && scheme != "https") || u.Host == "" {
		return "", false
	}
	return u.String(), true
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

func appendUnique(slice []string, item string) []string {
	if item == "" {
		return slice
	}
	for _, existing := range slice {
		if existing == item {
			return slice
		}
	}
	return append(slice, item)
}

func appendUniqueCaseInsensitive(slice []string, item string) []string {
	if item == "" {
		return slice
	}
	for _, existing := range slice {
		if strings.EqualFold(existing, item) {
			return slice
		}
	}
	return append(slice, item)
}
