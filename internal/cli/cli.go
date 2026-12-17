package cli

import (
	"context"
	"flag"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/AbrahamCete/digital-csic-cli/internal/csic"
)

const defaultCommandTimeout = 25 * time.Second

// App encapsulates CLI dependencies for testable execution.
type App struct {
	Version string
	Client  *csic.Client
	Stdin   io.Reader
	Stdout  io.Writer
	Stderr  io.Writer
	RunMCP  func(ctx context.Context, client *csic.Client, in io.Reader, out io.Writer) error
}

// Run executes the CLI command and returns a stable exit code (0/1/2/3).
func (a *App) Run(ctx context.Context, args []string) int {
	if a.Client == nil {
		a.Client = csic.NewClient()
	}
	if a.Version == "" {
		a.Version = "dev"
	}

	if len(args) == 0 {
		if err := writeUsage(ctx, a.Stdout); err != nil {
			return writeError(ctx, a.Stderr, false, err)
		}
		return ExitOK
	}

	for _, arg := range args {
		if !utf8.ValidString(arg) {
			return writeError(ctx, a.Stderr, EffectiveHumanFlag(args), &csic.ValidationError{Message: "command arguments must be valid UTF-8"})
		}
	}

	cmd := args[0]
	rest := args[1:]

	switch cmd {
	case "-h", "--help":
		if len(rest) > 0 {
			return writeError(ctx, a.Stderr, EffectiveHumanFlag(rest), &csic.ValidationError{Message: fmt.Sprintf("unexpected argument for %s", cmd)})
		}
		if err := writeUsage(ctx, a.Stdout); err != nil {
			return writeError(ctx, a.Stderr, false, err)
		}
		return ExitOK
	case "help":
		return a.runHelp(ctx, rest)
	case "version", "--version":
		return a.runVersion(ctx, rest)
	case "search":
		return a.runSearch(ctx, rest)
	case "record":
		return a.runRecord(ctx, rest)
	case "recent":
		return a.runRecent(ctx, rest)
	case "sets":
		return a.runSets(ctx, rest)
	case "harvest":
		return a.runHarvest(ctx, rest)
	case "mcp":
		return a.runMCP(ctx, rest)
	default:
		return writeError(ctx, a.Stderr, EffectiveHumanFlag(args), &csic.ValidationError{Message: "unknown command (run 'digital-csic help' for usage)"})
	}
}

func (a *App) runHelp(ctx context.Context, args []string) int {
	if len(args) == 0 {
		if err := writeUsage(ctx, a.Stdout); err != nil {
			return writeError(ctx, a.Stderr, false, err)
		}
		return ExitOK
	}
	if len(args) > 1 {
		return writeError(ctx, a.Stderr, EffectiveHumanFlag(args), &csic.ValidationError{Message: "help accepts at most one command name"})
	}
	if strings.HasPrefix(args[0], "-") {
		return writeError(ctx, a.Stderr, EffectiveHumanFlag(args), &csic.ValidationError{Message: "unknown flag for help"})
	}
	text, ok := commandHelpText(args[0])
	if !ok {
		return writeError(ctx, a.Stderr, false, &csic.ValidationError{Message: "unknown help topic"})
	}
	if err := writeContext(ctx, a.Stdout, []byte(text)); err != nil {
		return writeError(ctx, a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runVersion(ctx context.Context, args []string) int {
	humanHint := EffectiveHumanFlag(args)
	fs := newFlagSet("version")
	var human bool
	fs.BoolVar(&human, "human", false, "human-readable output")
	pos, err := parseFlags(fs, args, map[string]bool{"--human": true, "-human": true}, nil, nil)
	if err != nil {
		return writeError(ctx, a.Stderr, humanHint, err)
	}
	if len(pos) > 0 {
		return writeError(ctx, a.Stderr, human, &csic.ValidationError{Message: "version does not accept positional arguments"})
	}
	if human {
		line := fmt.Sprintf("digital-csic-cli %s\n", sanitizeText(a.Version))
		if err := writeContext(ctx, a.Stdout, []byte(line)); err != nil {
			return writeError(ctx, a.Stderr, true, err)
		}
		return ExitOK
	}
	if err := writeJSON(ctx, a.Stdout, map[string]string{"name": "digital-csic-cli", "version": a.Version}); err != nil {
		return writeError(ctx, a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runMCP(ctx context.Context, args []string) int {
	if len(args) > 0 {
		return writeError(ctx, a.Stderr, EffectiveHumanFlag(args), &csic.ValidationError{Message: "mcp does not accept arguments"})
	}
	if a.RunMCP == nil {
		return writeError(ctx, a.Stderr, false, fmt.Errorf("MCP server runner is not configured"))
	}
	if err := a.RunMCP(ctx, a.Client, a.Stdin, a.Stdout); err != nil {
		return writeError(ctx, a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runSearch(ctx context.Context, args []string) int {
	humanHint := EffectiveHumanFlag(args)
	fs := newFlagSet("search")
	var (
		startRaw string
		limitRaw string
		human    bool
		timeout  time.Duration
	)
	fs.StringVar(&startRaw, "start", "1", "1-based start offset (start=1 maps to wire start=0)")
	fs.StringVar(&limitRaw, "limit", "10", "maximum entries to return (1..100)")
	fs.BoolVar(&human, "human", false, "human-readable output")
	fs.DurationVar(&timeout, "timeout", defaultCommandTimeout, "request timeout")

	boolFlags := map[string]bool{"--human": true, "-human": true}
	valFlags := map[string]bool{
		"--start": true, "-start": true,
		"--limit": true, "-limit": true,
		"--timeout": true, "-timeout": true,
	}
	nonEmptyFlags := map[string]bool{"start": true, "limit": true, "timeout": true}

	pos, err := parseFlags(fs, args, boolFlags, valFlags, nonEmptyFlags)
	if err != nil {
		return writeError(ctx, a.Stderr, humanHint, err)
	}
	if timeout <= 0 {
		return writeError(ctx, a.Stderr, human, &csic.ValidationError{Message: "--timeout must be greater than 0"})
	}
	if len(pos) != 1 {
		return writeError(ctx, a.Stderr, human, &csic.ValidationError{Message: "search requires exactly one <query> argument"})
	}
	start, err := csic.ParseStrictBase10Int(startRaw)
	if err != nil || start < 1 {
		return writeError(ctx, a.Stderr, human, &csic.ValidationError{Message: "invalid --start: must be a base-10 integer between 1 and 100000 (logical 1-based offset; start=1 maps to wire start=0)"})
	}
	limit, err := csic.ParseStrictBase10Int(limitRaw)
	if err != nil || limit < 1 {
		return writeError(ctx, a.Stderr, human, &csic.ValidationError{Message: "invalid --limit: must be a base-10 integer between 1 and 100"})
	}

	opts := csic.SearchOptions{
		Query: pos[0],
		Start: start,
		Limit: limit,
	}
	if _, err := csic.ValidateSearchOptions(opts); err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	res, err := a.Client.Search(reqCtx, opts)
	if err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}
	if human {
		if err := renderSearchHuman(ctx, a.Stdout, res); err != nil {
			return writeError(ctx, a.Stderr, true, err)
		}
		return ExitOK
	}
	if err := writeJSON(ctx, a.Stdout, res); err != nil {
		return writeError(ctx, a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runRecord(ctx context.Context, args []string) int {
	humanHint := EffectiveHumanFlag(args)
	fs := newFlagSet("record")
	var (
		format  string
		human   bool
		timeout time.Duration
	)
	fs.StringVar(&format, "format", csic.PrefixOAIDC, "OAI-PMH metadataPrefix: oai_dc or datacite")
	fs.BoolVar(&human, "human", false, "human-readable output")
	fs.DurationVar(&timeout, "timeout", defaultCommandTimeout, "request timeout")

	boolFlags := map[string]bool{"--human": true, "-human": true}
	valFlags := map[string]bool{
		"--format": true, "-format": true,
		"--timeout": true, "-timeout": true,
	}
	nonEmptyFlags := map[string]bool{"format": true, "timeout": true}

	pos, err := parseFlags(fs, args, boolFlags, valFlags, nonEmptyFlags)
	if err != nil {
		return writeError(ctx, a.Stderr, humanHint, err)
	}
	if timeout <= 0 {
		return writeError(ctx, a.Stderr, human, &csic.ValidationError{Message: "--timeout must be greater than 0"})
	}
	if len(pos) != 1 {
		return writeError(ctx, a.Stderr, human, &csic.ValidationError{Message: "record requires exactly one <handle-or-oai-id> argument (e.g. 10261/1399)"})
	}

	opts := csic.RecordOptions{
		ID:             pos[0],
		MetadataPrefix: format,
	}
	if _, _, _, err := csic.ValidateRecordOptions(opts); err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	res, err := a.Client.Record(reqCtx, opts)
	if err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}
	if human {
		if err := renderRecordHuman(ctx, a.Stdout, res); err != nil {
			return writeError(ctx, a.Stderr, true, err)
		}
		return ExitOK
	}
	if err := writeJSON(ctx, a.Stdout, res); err != nil {
		return writeError(ctx, a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runRecent(ctx context.Context, args []string) int {
	humanHint := EffectiveHumanFlag(args)
	fs := newFlagSet("recent")
	var (
		search   string
		limitRaw string
		human    bool
		timeout  time.Duration
	)
	fs.StringVar(&search, "search", "", "optional accent-insensitive filter over recent feed items")
	fs.StringVar(&limitRaw, "limit", "20", "maximum items to return (0 for all in feed)")
	fs.BoolVar(&human, "human", false, "human-readable output")
	fs.DurationVar(&timeout, "timeout", defaultCommandTimeout, "request timeout")

	boolFlags := map[string]bool{"--human": true, "-human": true}
	valFlags := map[string]bool{
		"--search": true, "-search": true,
		"--limit": true, "-limit": true,
		"--timeout": true, "-timeout": true,
	}
	nonEmptyFlags := map[string]bool{"search": true, "limit": true, "timeout": true}

	pos, err := parseFlags(fs, args, boolFlags, valFlags, nonEmptyFlags)
	if err != nil {
		return writeError(ctx, a.Stderr, humanHint, err)
	}
	if timeout <= 0 {
		return writeError(ctx, a.Stderr, human, &csic.ValidationError{Message: "--timeout must be greater than 0"})
	}
	if len(pos) > 0 {
		return writeError(ctx, a.Stderr, human, &csic.ValidationError{Message: "recent does not accept positional arguments"})
	}
	limit, err := csic.ParseStrictBase10Int(limitRaw)
	if err != nil {
		return writeError(ctx, a.Stderr, human, &csic.ValidationError{Message: "invalid --limit: must be a base-10 integer between 0 and 500"})
	}

	opts := csic.RecentOptions{
		Search: search,
		Limit:  limit,
	}
	if _, err := csic.ValidateRecentOptions(opts); err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	res, err := a.Client.Recent(reqCtx, opts)
	if err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}
	if human {
		if err := renderRecentHuman(ctx, a.Stdout, res); err != nil {
			return writeError(ctx, a.Stderr, true, err)
		}
		return ExitOK
	}
	if err := writeJSON(ctx, a.Stdout, res); err != nil {
		return writeError(ctx, a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runSets(ctx context.Context, args []string) int {
	humanHint := EffectiveHumanFlag(args)
	fs := newFlagSet("sets")
	var (
		resumptionToken string
		search          string
		human           bool
		timeout         time.Duration
	)
	fs.StringVar(&resumptionToken, "resumption-token", "", "OAI-PMH resumptionToken for next page")
	fs.StringVar(&search, "search", "", "optional accent-insensitive filter within the returned page")
	fs.BoolVar(&human, "human", false, "human-readable output")
	fs.DurationVar(&timeout, "timeout", defaultCommandTimeout, "request timeout")

	boolFlags := map[string]bool{"--human": true, "-human": true}
	valFlags := map[string]bool{
		"--resumption-token": true, "-resumption-token": true,
		"--search": true, "-search": true,
		"--timeout": true, "-timeout": true,
	}
	nonEmptyFlags := map[string]bool{"resumption-token": true, "search": true, "timeout": true}

	pos, err := parseFlags(fs, args, boolFlags, valFlags, nonEmptyFlags)
	if err != nil {
		return writeError(ctx, a.Stderr, humanHint, err)
	}
	if timeout <= 0 {
		return writeError(ctx, a.Stderr, human, &csic.ValidationError{Message: "--timeout must be greater than 0"})
	}
	if len(pos) > 0 {
		return writeError(ctx, a.Stderr, human, &csic.ValidationError{Message: "sets does not accept positional arguments"})
	}

	opts := csic.SetsOptions{
		ResumptionToken: resumptionToken,
		Search:          search,
	}
	if _, err := csic.ValidateSetsOptions(opts); err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	res, err := a.Client.Sets(reqCtx, opts)
	if err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}
	if human {
		if err := renderSetsHuman(ctx, a.Stdout, res); err != nil {
			return writeError(ctx, a.Stderr, true, err)
		}
		return ExitOK
	}
	if err := writeJSON(ctx, a.Stdout, res); err != nil {
		return writeError(ctx, a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runHarvest(ctx context.Context, args []string) int {
	humanHint := EffectiveHumanFlag(args)
	fs := newFlagSet("harvest")
	var (
		format          string
		setSpec         string
		from            string
		until           string
		resumptionToken string
		limitRaw        string
		human           bool
		timeout         time.Duration
	)
	fs.StringVar(&format, "format", csic.PrefixOAIDC, "OAI-PMH metadataPrefix: oai_dc or datacite")
	fs.StringVar(&setSpec, "set", "", "optional OAI-PMH setSpec (e.g. com_10261_25)")
	fs.StringVar(&from, "from", "", "optional OAI-PMH start date (YYYY-MM-DD or YYYY-MM-DDTHH:MM:SSZ)")
	fs.StringVar(&until, "until", "", "optional OAI-PMH end date (YYYY-MM-DD or YYYY-MM-DDTHH:MM:SSZ)")
	fs.StringVar(&resumptionToken, "resumption-token", "", "exclusive OAI-PMH resumptionToken for next page")
	fs.StringVar(&limitRaw, "limit", "0", "optional max records from this page (0..100, 0 = all in page)")
	fs.BoolVar(&human, "human", false, "human-readable output")
	fs.DurationVar(&timeout, "timeout", defaultCommandTimeout, "request timeout")

	boolFlags := map[string]bool{"--human": true, "-human": true}
	valFlags := map[string]bool{
		"--format": true, "-format": true,
		"--set": true, "-set": true,
		"--from": true, "-from": true,
		"--until": true, "-until": true,
		"--resumption-token": true, "-resumption-token": true,
		"--limit": true, "-limit": true,
		"--timeout": true, "-timeout": true,
	}
	nonEmptyFlags := map[string]bool{
		"format": true, "set": true, "from": true, "until": true,
		"resumption-token": true, "limit": true, "timeout": true,
	}

	pos, err := parseFlags(fs, args, boolFlags, valFlags, nonEmptyFlags)
	if err != nil {
		return writeError(ctx, a.Stderr, humanHint, err)
	}
	if timeout <= 0 {
		return writeError(ctx, a.Stderr, human, &csic.ValidationError{Message: "--timeout must be greater than 0"})
	}
	if len(pos) > 0 {
		return writeError(ctx, a.Stderr, human, &csic.ValidationError{Message: "harvest does not accept positional arguments"})
	}
	limit, err := csic.ParseStrictBase10Int(limitRaw)
	if err != nil {
		return writeError(ctx, a.Stderr, human, &csic.ValidationError{Message: "invalid --limit: must be a base-10 integer between 0 and 100"})
	}
	visited := visitedFlags(fs)

	opts := csic.HarvestOptions{
		MetadataPrefix:         format,
		MetadataPrefixExplicit: visited["format"],
		Set:                    setSpec,
		From:                   from,
		Until:                  until,
		ResumptionToken:        resumptionToken,
		Limit:                  limit,
	}
	if _, err := csic.ValidateHarvestOptions(opts); err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	res, err := a.Client.Harvest(reqCtx, opts)
	if err != nil {
		return writeError(ctx, a.Stderr, human, err)
	}
	if human {
		if err := renderHarvestHuman(ctx, a.Stdout, res); err != nil {
			return writeError(ctx, a.Stderr, true, err)
		}
		return ExitOK
	}
	if err := writeJSON(ctx, a.Stdout, res); err != nil {
		return writeError(ctx, a.Stderr, false, err)
	}
	return ExitOK
}

func newFlagSet(name string) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	return fs
}

func visitedFlags(fs *flag.FlagSet) map[string]bool {
	m := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) {
		m[f.Name] = true
	})
	return m
}

// EffectiveHumanFlag mirrors Go's flag bool parsing (strconv.ParseBool, respecting "--")
// so parse-error and early-env-error formatting match success formatting identically.
func EffectiveHumanFlag(args []string) bool {
	human := false
	for _, tok := range args {
		if tok == "--" {
			break
		}
		if tok == "--human" || tok == "-human" {
			human = true
			continue
		}
		if strings.HasPrefix(tok, "--human=") || strings.HasPrefix(tok, "-human=") {
			idx := strings.IndexByte(tok, '=')
			if v, err := strconv.ParseBool(tok[idx+1:]); err == nil {
				human = v
			}
		}
	}
	return human
}

func flagBaseName(tok string) string {
	return strings.TrimLeft(tok, "-")
}

// parseFlags allows flags and positional arguments in any order, strictly enforces "--",
// rejects repeated scalar flags so a later value cannot conceal an invalid earlier one,
// rejects empty/whitespace values on every occurrence of nonEmptyFlags,
// and rejects option-looking tokens after value-taking flags.
func parseFlags(fs *flag.FlagSet, args []string, boolFlags, valFlags, nonEmptyFlags map[string]bool) ([]string, error) {
	var flagArgs []string
	var posArgs []string
	seenScalar := make(map[string]bool)

	for i := 0; i < len(args); i++ {
		tok := args[i]
		if tok == "--" {
			posArgs = append(posArgs, args[i+1:]...)
			break
		}
		if !strings.HasPrefix(tok, "-") || tok == "-" {
			posArgs = append(posArgs, tok)
			continue
		}
		if tok == "-h" || tok == "--help" {
			return nil, &csic.ValidationError{Message: fmt.Sprintf("run 'digital-csic help %s' for command usage", fs.Name())}
		}
		if eq := strings.IndexByte(tok, '='); eq >= 0 {
			namePart := tok[:eq]
			valPart := tok[eq+1:]
			if !boolFlags[namePart] && !valFlags[namePart] {
				return nil, &csic.ValidationError{Message: fmt.Sprintf("unknown flag %s", sanitizeFlagName(namePart))}
			}
			base := flagBaseName(namePart)
			if valFlags[namePart] {
				if seenScalar[base] {
					return nil, &csic.ValidationError{Message: fmt.Sprintf("flag --%s must not be specified more than once", base)}
				}
				seenScalar[base] = true
			}
			if nonEmptyFlags[base] && strings.TrimSpace(valPart) == "" {
				return nil, &csic.ValidationError{Message: fmt.Sprintf("--%s must not be empty", base)}
			}
			flagArgs = append(flagArgs, tok)
			continue
		}
		if boolFlags[tok] {
			flagArgs = append(flagArgs, tok)
			continue
		}
		if valFlags[tok] {
			base := flagBaseName(tok)
			if seenScalar[base] {
				return nil, &csic.ValidationError{Message: fmt.Sprintf("flag --%s must not be specified more than once", base)}
			}
			seenScalar[base] = true
			if i+1 >= len(args) {
				return nil, &csic.ValidationError{Message: fmt.Sprintf("flag %s requires a value", tok)}
			}
			next := args[i+1]
			if next == "--" || (strings.HasPrefix(next, "-") && next != "-") {
				return nil, &csic.ValidationError{Message: fmt.Sprintf("flag %s requires a value (pass %s=<value> for a literal leading dash)", tok, tok)}
			}
			if nonEmptyFlags[base] && strings.TrimSpace(next) == "" {
				return nil, &csic.ValidationError{Message: fmt.Sprintf("--%s must not be empty", base)}
			}
			flagArgs = append(flagArgs, tok, next)
			i++
			continue
		}
		return nil, &csic.ValidationError{Message: fmt.Sprintf("unknown flag %s", sanitizeFlagName(tok))}
	}

	if err := fs.Parse(flagArgs); err != nil {
		return nil, &csic.ValidationError{Message: "invalid flag value"}
	}
	posArgs = append(posArgs, fs.Args()...)
	return posArgs, nil
}

func sanitizeFlagName(tok string) string {
	s := sanitizeText(tok)
	if len(s) > 40 {
		s = s[:40] + "..."
	}
	return s
}

func writeUsage(ctx context.Context, w io.Writer) error {
	const usage = `digital-csic — Spain Digital.CSIC open-science CLI & read-only stdio MCP server

Usage:
  digital-csic <command> [arguments] [flags]

Commands:
  search <query>                  Search Digital.CSIC via OpenSearch Atom XML
  record <id>                     Fetch one record via OAI-PMH GetRecord (handle, URL, or OAI ID)
  recent                          Fetch recent repository submissions via site RSS 2.0 feed
  sets                            List CSIC institutes/collections via OAI-PMH ListSets (single page)
  harvest                         Harvest one OAI-PMH ListRecords page (set/date/resumption-token)
  mcp                             Run read-only JSON-RPC 2.0 MCP server over stdio
  version                         Print CLI version
  help [command]                  Show general or per-command help

Common flags:
  --human                         Terminal-safe human output (default: JSON)
  --timeout <duration>            Request timeout (default: 25s)

Exit codes:
  0  Success
  1  Upstream, network, rate-limit (403/429), malformed XML, or stdout write error
  2  Invalid arguments, flags, OAI-PMH badArgument/badResumptionToken, or invalid DIGITAL_CSIC_BASE_URL
  3  Record or query returned OAI-PMH idDoesNotExist / noRecordsMatch
`
	return writeContext(ctx, w, []byte(usage))
}

func commandHelpText(cmd string) (string, bool) {
	switch cmd {
	case "search":
		return "Usage: digital-csic search <query> [--start 1] [--limit 10] [--human] [--timeout 25s]\n" +
			"Queries Digital.CSIC's public OpenSearch Atom endpoint (/open-search/).\n" +
			"Note: Logical start=1 maps to wire start=0 so the first match is not dropped; subsequent start values (>1) are forwarded directly. Digital.CSIC OpenSearch may return short or overlapping pages; start, wire_start, start_index, requested_limit, requested_rpp, upstream_count, and returned are reported separately without auto-crawling.\n", true
	case "record":
		return "Usage: digital-csic record <id> [--format oai_dc|datacite] [--human] [--timeout 25s]\n" +
			"Retrieves one item via OAI-PMH GetRecord (/dspace-oai/request). Accepts 10261/<id>, http(s)://hdl.handle.net/10261/<id>, https://digital.csic.es/handle/10261/<id>, or oai:digital.csic.es:10261/<id>.\n", true
	case "recent":
		return "Usage: digital-csic recent [--search <q>] [--limit 20] [--human] [--timeout 25s]\n" +
			"Fetches Digital.CSIC's site-wide recent submissions RSS 2.0 feed (/feed/rss_2.0/site). Pass --limit 0 for all items in the feed.\n", true
	case "sets":
		return "Usage: digital-csic sets [--resumption-token <token>] [--search <q>] [--human] [--timeout 25s]\n" +
			"Lists one page of CSIC communities/institutes/collections via OAI-PMH ListSets without auto-pagination; pass next_resumption_token for subsequent pages.\n", true
	case "harvest":
		return "Usage: digital-csic harvest [--format oai_dc|datacite] [--set <setSpec>] [--from YYYY-MM-DD] [--until YYYY-MM-DD] [--resumption-token <token>] [--limit 0] [--human] [--timeout 25s]\n" +
			"Harvests one bounded OAI-PMH ListRecords page (up to 100 records) without auto-pagination. Per OAI-PMH 2.0, --resumption-token is exclusive and cannot be combined with --format, --set, --from, or --until.\n", true
	case "mcp":
		return "Usage: digital-csic mcp\nRun the strictly read-only JSON-RPC 2.0 MCP server over stdin/stdout.\n", true
	case "version":
		return "Usage: digital-csic version [--human]\nPrint the CLI version.\n", true
	case "help":
		return "Usage: digital-csic help [command]\nShow general usage or detailed help for one command (search, record, recent, sets, harvest, mcp, version, help).\n", true
	default:
		return "", false
	}
}
