package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/AbrahamCete/digital-csic-cli/internal/csic"
)

// sanitizeText removes ANSI escape sequences (CSI/OSC/ESC), ASCII/C1 control chars,
// Unicode BiDi overrides/isolates/marks, and Unicode line/paragraph separators.
func sanitizeText(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	runes := []rune(s)
	for i := 0; i < len(runes); i++ {
		r := runes[i]
		if r == 0x1b {
			if i+1 < len(runes) {
				next := runes[i+1]
				if next == '[' {
					i += 2
					for i < len(runes) && (runes[i] < 0x40 || runes[i] > 0x7e) {
						i++
					}
					continue
				}
				if next == ']' {
					i += 2
					for i < len(runes) {
						if runes[i] == 0x07 {
							break
						}
						if runes[i] == 0x1b && i+1 < len(runes) && runes[i+1] == '\\' {
							i++
							break
						}
						i++
					}
					continue
				}
				i++
			}
			continue
		}
		if r < 0x20 || r == 0x7f || (r >= 0x80 && r <= 0x9f) {
			if r == '\t' || r == '\n' || r == '\r' {
				b.WriteByte(' ')
			}
			continue
		}
		if r == 0x061c || r == 0x200e || r == 0x200f ||
			(r >= 0x202a && r <= 0x202e) ||
			(r >= 0x2066 && r <= 0x2069) ||
			r == 0x2028 || r == 0x2029 {
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

// writeContext writes data to w while honoring ctx cancellation so a CLI
// command blocked on an unread stdout pipe terminates promptly on SIGTERM/SIGINT.
func writeContext(ctx context.Context, w io.Writer, data []byte) error {
	if ctx == nil || ctx.Done() == nil {
		_, err := w.Write(data)
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	errCh := make(chan error, 1)
	go func() {
		_, err := w.Write(data)
		errCh <- err
	}()
	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func writeJSON(ctx context.Context, w io.Writer, v any) error {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		return err
	}
	return writeContext(ctx, w, escapeJSONDisplayControls(buf.Bytes()))
}

func fallbackDash(s string) string {
	c := sanitizeText(strings.TrimSpace(s))
	if c == "" {
		return "-"
	}
	return c
}

func formatOptInt(v *int) string {
	if v == nil {
		return "unknown"
	}
	return strconv.Itoa(*v)
}

func formatOptBool(v *bool) string {
	if v == nil {
		return "unknown"
	}
	if *v {
		return "yes"
	}
	return "no"
}

func renderSearchHuman(ctx context.Context, w io.Writer, res *csic.SearchResult) error {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "Digital.CSIC OpenSearch — query: %q\n", sanitizeText(res.Query))
	fmt.Fprintf(&buf, "Returned %d entry(s) (upstream: %d, requested limit: %d, rpp: %d, start: %d, wire_start: %d, total_results: %s)\n",
		res.Returned, res.UpstreamCount, res.RequestedLimit, res.RequestedRPP, res.Start, res.WireStart, formatOptInt(res.TotalResults))
	for _, warn := range res.Warnings {
		fmt.Fprintf(&buf, "Warning: %s\n", sanitizeText(warn))
	}
	if len(res.Entries) == 0 {
		fmt.Fprintln(&buf, "No entries returned.")
		return writeContext(ctx, w, buf.Bytes())
	}
	fmt.Fprintf(&buf, "%-14s  %-10s  %s\n", "HANDLE", "DATE", "TITLE")
	for _, e := range res.Entries {
		dateStr := e.Published
		if dateStr == "" {
			dateStr = e.DCDate
		}
		if len(dateStr) > 10 {
			dateStr = dateStr[:10]
		}
		fmt.Fprintf(&buf, "%-14s  %-10s  %s\n",
			truncate(fallbackDash(e.Handle), 14),
			truncate(fallbackDash(dateStr), 10),
			sanitizeText(e.Title),
		)
	}
	return writeContext(ctx, w, buf.Bytes())
}

func renderRecordHuman(ctx context.Context, w io.Writer, res *csic.RecordResult) error {
	var buf bytes.Buffer
	r := res.Record
	fmt.Fprintf(&buf, "OAI ID:      %s\n", sanitizeText(r.OAIIdentifier))
	fmt.Fprintf(&buf, "Handle:      %s\n", fallbackDash(r.Handle))
	fmt.Fprintf(&buf, "URL:         %s\n", fallbackDash(r.URL))
	fmt.Fprintf(&buf, "Format:      %s\n", sanitizeText(res.MetadataPrefix))
	fmt.Fprintf(&buf, "Datestamp:   %s\n", fallbackDash(r.Datestamp))
	if r.Deleted {
		fmt.Fprintln(&buf, "Status:      deleted")
		return writeContext(ctx, w, buf.Bytes())
	}
	fmt.Fprintf(&buf, "Title:       %s\n", fallbackDash(r.Title))
	if len(r.Creators) > 0 {
		fmt.Fprintf(&buf, "Creators:    %s\n", sanitizeText(strings.Join(r.Creators, "; ")))
	}
	if r.Publisher != "" {
		fmt.Fprintf(&buf, "Publisher:   %s\n", sanitizeText(r.Publisher))
	}
	if r.PublicationYear != nil {
		fmt.Fprintf(&buf, "Year:        %d\n", *r.PublicationYear)
	}
	if len(r.Dates) > 0 {
		fmt.Fprintf(&buf, "Dates:       %s\n", sanitizeText(strings.Join(r.Dates, ", ")))
	}
	if r.DOI != "" {
		fmt.Fprintf(&buf, "DOI:         %s\n", sanitizeText(r.DOI))
	}
	if len(r.ResourceTypes) > 0 {
		fmt.Fprintf(&buf, "Type:        %s\n", sanitizeText(strings.Join(r.ResourceTypes, ", ")))
	}
	if len(r.Subjects) > 0 {
		fmt.Fprintf(&buf, "Subjects:    %s\n", sanitizeText(strings.Join(r.Subjects, ", ")))
	}
	if len(r.Languages) > 0 {
		fmt.Fprintf(&buf, "Language:    %s\n", sanitizeText(strings.Join(r.Languages, ", ")))
	}
	fmt.Fprintf(&buf, "Open Access: %s", formatOptBool(r.OpenAccess))
	if r.AccessRights != "" {
		fmt.Fprintf(&buf, " (%s)", sanitizeText(r.AccessRights))
	}
	fmt.Fprintln(&buf)
	if len(r.Rights) > 0 {
		fmt.Fprintf(&buf, "Rights:      %s\n", sanitizeText(strings.Join(r.Rights, "; ")))
	}
	if len(r.Sets) > 0 {
		fmt.Fprintf(&buf, "Sets:        %s\n", sanitizeText(strings.Join(r.Sets, ", ")))
	}
	for _, warn := range res.Warnings {
		fmt.Fprintf(&buf, "Warning:     %s\n", sanitizeText(warn))
	}
	fmt.Fprintf(&buf, "Source:      %s\n", sanitizeText(res.Source))
	return writeContext(ctx, w, buf.Bytes())
}

func renderRecentHuman(ctx context.Context, w io.Writer, res *csic.RecentResult) error {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "Digital.CSIC Site Recent Feed — showing %d of %d matching (feed total: %d)\n",
		res.Count, res.TotalMatching, res.TotalInFeed)
	for _, warn := range res.Warnings {
		fmt.Fprintf(&buf, "Warning: %s\n", sanitizeText(warn))
	}
	if len(res.Items) == 0 {
		fmt.Fprintln(&buf, "No recent items match the current filter.")
		return writeContext(ctx, w, buf.Bytes())
	}
	fmt.Fprintf(&buf, "%-14s  %-10s  %s\n", "HANDLE", "DATE", "TITLE")
	for _, item := range res.Items {
		dateStr := item.DCDate
		if dateStr == "" {
			dateStr = item.Published
		}
		if len(dateStr) > 10 {
			dateStr = dateStr[:10]
		}
		fmt.Fprintf(&buf, "%-14s  %-10s  %s\n",
			truncate(fallbackDash(item.Handle), 14),
			truncate(fallbackDash(dateStr), 10),
			sanitizeText(item.Title),
		)
	}
	return writeContext(ctx, w, buf.Bytes())
}

func renderSetsHuman(ctx context.Context, w io.Writer, res *csic.SetsResult) error {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "Digital.CSIC OAI-PMH Sets — showing %d of %d valid (%d received, complete_list_size: %s, cursor: %s)\n",
		res.Count, res.TotalInPage, res.ReceivedInPage, formatOptInt(res.CompleteListSize), formatOptInt(res.Cursor))
	for _, warn := range res.Warnings {
		fmt.Fprintf(&buf, "Warning: %s\n", sanitizeText(warn))
	}
	if len(res.Sets) == 0 {
		fmt.Fprintln(&buf, "No sets match the current filter on this page.")
	} else {
		fmt.Fprintf(&buf, "%-18s  %-10s  %s\n", "SET SPEC", "KIND", "NAME")
		for _, s := range res.Sets {
			fmt.Fprintf(&buf, "%-18s  %-10s  %s\n",
				truncate(sanitizeText(s.SetSpec), 18),
				truncate(fallbackDash(s.Kind), 10),
				sanitizeText(s.SetName),
			)
		}
	}
	if res.NextResumptionToken != "" {
		fmt.Fprintf(&buf, "Next resumption token: %s\n", sanitizeText(res.NextResumptionToken))
	}
	return writeContext(ctx, w, buf.Bytes())
}

func renderHarvestHuman(ctx context.Context, w io.Writer, res *csic.HarvestResult) error {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "Digital.CSIC OAI-PMH Harvest — showing %d of %d valid (%d received, complete_list_size: %s, cursor: %s)\n",
		res.Count, res.TotalInPage, res.ReceivedInPage, formatOptInt(res.CompleteListSize), formatOptInt(res.Cursor))
	for _, warn := range res.Warnings {
		fmt.Fprintf(&buf, "Warning: %s\n", sanitizeText(warn))
	}
	if len(res.Records) == 0 {
		fmt.Fprintln(&buf, "No records in this page.")
	} else {
		fmt.Fprintf(&buf, "%-14s  %-10s  %-6s  %s\n", "HANDLE", "DATESTAMP", "OA", "TITLE")
		for _, r := range res.Records {
			ds := r.Datestamp
			if len(ds) > 10 {
				ds = ds[:10]
			}
			title := r.Title
			if r.Deleted && title == "" {
				title = "[deleted]"
			}
			fmt.Fprintf(&buf, "%-14s  %-10s  %-6s  %s\n",
				truncate(fallbackDash(r.Handle), 14),
				truncate(fallbackDash(ds), 10),
				truncate(formatOptBool(r.OpenAccess), 6),
				sanitizeText(title),
			)
		}
	}
	if res.NextResumptionToken != "" {
		fmt.Fprintf(&buf, "Next resumption token: %s\n", sanitizeText(res.NextResumptionToken))
	}
	return writeContext(ctx, w, buf.Bytes())
}

func truncate(s string, max int) string {
	r := []rune(s)
	if len(r) <= max {
		return s
	}
	if max <= 1 {
		return string(r[:max])
	}
	return string(r[:max-1]) + "…"
}
