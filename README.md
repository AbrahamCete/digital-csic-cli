# digital-csic-cli

Standalone, zero-dependency Go CLI and read-only stdio MCP server for Spain's **Digital.CSIC** open-science institutional repository (`https://digital.csic.es`, Consejo Superior de Investigaciones Científicas).

- **Zero external dependencies**: standard library only (`go 1.24`, `CGO_ENABLED=0`, embedded `time/tzdata`).
- **Strictly read-only & keyless**: uses HTTP `GET` exclusively against verified public XML protocols (OpenSearch Atom, Site RSS 2.0, OAI-PMH 2.0). Never calls disabled `/rest` (403) or `/server/api` (404), never accesses `robots.txt`-disallowed paths (`/discover`, `/dc/busqueda-avanzada/`, `/statistics`), and never auto-crawls pages in a loop (`Crawl-delay: 3` compliant).
- **JSON-first output** with `--human` terminal-safe rendering (ANSI/C1/BiDi sanitized) and stable exit codes (`0`, `1`, `2`, `3`).
- **Hardened stdio MCP server** (`digital-csic mcp`) exposing 5 read-only tools.

## Installation

### From source (Go 1.24+)

```bash
go install github.com/AbrahamCete/digital-csic-cli/cmd/digital-csic@latest
```

Or build locally:

```bash
CGO_ENABLED=0 go build -o digital-csic ./cmd/digital-csic
```

Prebuilt release binaries (`linux`, `darwin`, `windows` for `amd64` and `arm64`) are published via GitHub Releases with `checksums.txt`.

## Commands

```text
digital-csic search <query>     [--start 1] [--limit 10] [--human] [--timeout 25s]
digital-csic record <id>        [--format oai_dc|datacite] [--human] [--timeout 25s]
digital-csic recent             [--search <q>] [--limit 20] [--human] [--timeout 25s]
digital-csic sets               [--resumption-token <tok>] [--search <q>] [--human] [--timeout 25s]
digital-csic harvest            [--format oai_dc|datacite] [--set <spec>] [--from YYYY-MM-DD]
                                [--until YYYY-MM-DD] [--resumption-token <tok>] [--limit 0]
                                [--human] [--timeout 25s]
digital-csic mcp
digital-csic version            [--human]
digital-csic help [command]
```

### Examples

```bash
# Search Digital.CSIC via OpenSearch Atom (JSON default)
digital-csic search "water productivity" --limit 5

# Human-readable search output
digital-csic search "biodiversidad" --limit 5 --human

# Fetch a record by short handle, handle URL, repository URL, or OAI identifier
digital-csic record 10261/1399
digital-csic record https://hdl.handle.net/10261/1399 --format datacite
digital-csic record oai:digital.csic.es:10261/1399 --human

# Fetch recent submissions from the site-wide RSS 2.0 feed
digital-csic recent --limit 10 --human

# List one OAI-PMH page of CSIC institutes/collections (no auto-pagination)
digital-csic sets --search "Biología" --human

# Harvest one bounded OAI-PMH ListRecords page by date range or setSpec
digital-csic harvest --set com_10261_25 --from 2025-12-01 --until 2025-12-02 --format oai_dc
digital-csic harvest --resumption-token "oai_dc/2025-12-01T00:00:00Z/2025-12-02T00:00:00Z//100"
```

## MCP Server (`digital-csic mcp`)

`digital-csic mcp` runs a strictly read-only JSON-RPC 2.0 Model Context Protocol server over `stdin`/`stdout`. All tools are annotated with `readOnlyHint: true`, `destructiveHint: false`, `idempotentHint: true`, and `openWorldHint: true`.

Example MCP client configuration:

```json
{
  "mcpServers": {
    "digital-csic": {
      "command": "digital-csic",
      "args": ["mcp"]
    }
  }
}
```

### Exposed MCP Tools

| Tool | Protocol / Endpoint | Description |
|---|---|---|
| `csic_search` | OpenSearch Atom (`/open-search/`) | Full-text search (`query`, optional `start >= 1`, `limit 1..100`) |
| `csic_get_record` | OAI-PMH `GetRecord` (`/dspace-oai/request`) | Single record by handle, handle URL, repository URL, or OAI ID (`oai_dc` or `datacite`) |
| `csic_recent` | Site RSS 2.0 (`/feed/rss_2.0/site`) | Recently deposited items with optional accent-insensitive `search` and `limit` |
| `csic_list_sets` | OAI-PMH `ListSets` (`/dspace-oai/request`) | Single page of CSIC communities (`com_*`) and collections (`col_*`) plus `next_resumption_token` |
| `csic_harvest_records` | OAI-PMH `ListRecords` (`/dspace-oai/request`) | Single bounded page (up to 100 records) by `set`/`from`/`until` or exclusive `resumption_token` |

## Upstream Data Sources, Behavior & Limitations

All requests target `https://digital.csic.es` (Consejo Superior de Investigaciones Científicas, Spain) over verified public XML protocols:

1. **OpenSearch Atom** (`GET /open-search/?query=<q>&start=<N>&rpp=<M>&format=atom`):
   - **Verified upstream quirk**: Digital.CSIC's DSpace OpenSearch uses 1-based `start` indexing (`start=0` aliases `start=1`) and returns up to `rpp - 1` entries (e.g. `rpp=10` returns 9 entries). `digital-csic` requests `rpp = limit + 1` (capped at `100`), trims to `limit` if upstream ever returns more, and reports `requested_limit`, `requested_rpp`, `returned`, and optional `total_results` (`*int`, omitted if absent — never fabricated as `0`). When `limit=100`, Digital.CSIC returns at most 99 entries per request and a transparent warning is emitted.
2. **OAI-PMH 2.0** (`GET /dspace-oai/request`):
   - Supports `GetRecord`, `ListSets`, `ListRecords`, and `Identify` with `oai_dc` and `datacite` metadata formats.
   - **Single-page harvesting (`robots.txt` compliance)**: `digital.csic.es/robots.txt` declares `Crawl-delay: 3` and disallows `/discover`, `/dc/busqueda-avanzada/`, and `/statistics`. Neither the CLI nor MCP server ever auto-paginates across OAI-PMH pages; callers explicitly pass `next_resumption_token` (with `/` properly URL-encoded as `%2F`) in a subsequent call.
   - Per OAI-PMH 2.0, `resumptionToken` is exclusive on `ListRecords` and cannot be combined with `metadataPrefix`/`--format`, `set`, `from`, or `until` (validated pre-I/O).
   - OAI-PMH `<error code="idDoesNotExist">` and `<error code="noRecordsMatch">` map to exit code `3` (MCP `not_found`); `<error code="badResumptionToken">` and `<error code="badArgument">` map to exit code `2`.
   - Metadata honesty: `dc:rights` / DataCite `rightsList` are preserved verbatim; `open_access` (`*bool`) is emitted only when standard access tokens (`openAccess`, `closedAccess`, `embargoedAccess`, `restrictedAccess`) appear unambiguously; Crossref Funder Registry DOIs (`10.13039/...`) are separated into `funder_dois` so they never shadow the work's own DOI; DSpace placeholder strings (`#PLACEHOLDER_PARENT_METADATA_VALUE#`) are omitted.
   - **Licensing**: bibliographic metadata is exposed via Digital.CSIC's public OAI-PMH and syndication endpoints; individual deposited works carry their own licenses and access rights in `rights` / `rights_uris` / `access_rights`.
3. **Site Recent RSS 2.0** (`GET /feed/rss_2.0/site`):
   - Returns the latest site-wide submissions published by Digital.CSIC's RSS feed.

## Environment Variables & Network Security

- `HTTPS_PROXY` / `HTTP_PROXY` / `NO_PROXY`: honored by Go's standard `http.DefaultTransport` for live requests to `https://digital.csic.es`.
- `DIGITAL_CSIC_BASE_URL`: optional loopback-only override for local testing (`localhost`, `127.0.0.1`, `[::1]` only). If explicitly set to an empty or whitespace-only value, the CLI fails closed with exit code `2`. Loopback overrides canonicalize the host, disable proxy selection (`Proxy: nil`), and enforce a loopback-only dialer.
- `DIGITAL_CSIC_LIVE=1`: enables opt-in live integration tests against `https://digital.csic.es` (spaced >= 3s apart to respect `Crawl-delay: 3`).
- Same-origin redirect protection blocks cross-scheme, cross-host, cross-port, and credential-bearing redirects without leaking redirect targets. Responses are capped at 16 MiB. HTTP `403` and `429` fail immediately with zero retries; `503` retries at most once when `Retry-After` is absent or `<= 5s`.

## Exit Codes

| Code | Meaning |
|---|---|
| `0` | Success |
| `1` | Upstream HTTP/network error, rate limit (`403`/`429`), malformed XML, or stdout write error |
| `2` | Invalid arguments, flags, OAI-PMH `badArgument`/`badResumptionToken`, or invalid `DIGITAL_CSIC_BASE_URL` |
| `3` | Record or harvest query returned OAI-PMH `idDoesNotExist` or `noRecordsMatch` |

## Testing

```bash
gofmt -l .
go vet ./...
go test -race -cover -count=1 ./...

# Opt-in live verification against digital.csic.es (respects Crawl-delay: 3)
DIGITAL_CSIC_LIVE=1 go test -v -count=1 -run TestLive ./...
```

## License

MIT — see [LICENSE](LICENSE).
