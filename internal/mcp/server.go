package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/AbrahamCete/digital-csic-cli/internal/csic"
)

const (
	defaultProtocolVersion      = "2025-06-18"
	maxFrameBytes               = 10 << 20 // 10 MiB per JSON-RPC line
	maxConcurrentToolCalls      = 4
	maxInflightToolCalls        = 16
	defaultToolTimeout          = 25 * time.Second
	eofDrainTimeout             = 5 * time.Second
	defaultWriteShutdownTimeout = 150 * time.Millisecond
	writerQueueCapacity         = maxInflightToolCalls + 16
	maxJSONValidationDepth      = 64
)

var supportedProtocolVersions = map[string]bool{
	"2024-11-05": true,
	"2025-06-18": true,
}

var allowedMetadataPrefixes = map[string]bool{
	csic.PrefixOAIDC:    true,
	csic.PrefixDataCite: true,
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type toolAnnotations struct {
	ReadOnlyHint    bool `json:"readOnlyHint"`
	DestructiveHint bool `json:"destructiveHint"`
	IdempotentHint  bool `json:"idempotentHint"`
	OpenWorldHint   bool `json:"openWorldHint"`
}

type toolDefinition struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	InputSchema map[string]any  `json:"inputSchema"`
	Annotations toolAnnotations `json:"annotations"`
}

type toolContent struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type toolCallResult struct {
	Content []toolContent `json:"content"`
	IsError bool          `json:"isError,omitempty"`
}

type readEvent struct {
	line     []byte
	tooLarge bool
	err      error
}

type inflightEntry struct {
	token          uint64
	cancel         context.CancelFunc
	clientCanceled *atomic.Bool
}

type serveOptions struct {
	toolTimeout          time.Duration
	eofDrainTimeout      time.Duration
	writeShutdownTimeout time.Duration
}

func defaultServeOptions() serveOptions {
	return serveOptions{
		toolTimeout:          defaultToolTimeout,
		eofDrainTimeout:      eofDrainTimeout,
		writeShutdownTimeout: defaultWriteShutdownTimeout,
	}
}

// ServeStdio runs a strictly read-only MCP JSON-RPC 2.0 server over stdin/stdout.
func ServeStdio(ctx context.Context, client *csic.Client, version string, stdin io.Reader, stdout io.Writer) error {
	return serveStdio(ctx, client, version, stdin, stdout, defaultServeOptions())
}

func serveStdio(ctx context.Context, client *csic.Client, version string, stdin io.Reader, stdout io.Writer, opts serveOptions) error {
	if client == nil {
		client = csic.NewClient()
	}
	if version == "" {
		version = "dev"
	}
	if opts.toolTimeout <= 0 {
		opts.toolTimeout = defaultToolTimeout
	}
	if opts.eofDrainTimeout <= 0 {
		opts.eofDrainTimeout = eofDrainTimeout
	}
	if opts.writeShutdownTimeout <= 0 {
		opts.writeShutdownTimeout = defaultWriteShutdownTimeout
	}

	sessionCtx, sessionCancel := context.WithCancel(ctx)
	defer sessionCancel()

	var writeErrMu sync.Mutex
	var fatalWriteErr error
	setWriteErr := func(err error) {
		writeErrMu.Lock()
		if fatalWriteErr == nil {
			fatalWriteErr = err
		}
		writeErrMu.Unlock()
	}
	getWriteErr := func() error {
		writeErrMu.Lock()
		defer writeErrMu.Unlock()
		return fatalWriteErr
	}

	outCh := make(chan []byte, writerQueueCapacity)
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		for payload := range outCh {
			if _, err := stdout.Write(payload); err != nil {
				setWriteErr(err)
				sessionCancel()
				return
			}
		}
	}()

	stdinEOF := make(chan struct{})
	events := make(chan readEvent, 1)
	go readFrames(sessionCtx, stdin, events, stdinEOF)

	send := func(resp rpcResponse) error {
		if err := getWriteErr(); err != nil {
			return err
		}
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(resp); err != nil {
			return err
		}
		payload := buf.Bytes()
		select {
		case outCh <- payload:
			return nil
		case <-writerDone:
			if err := getWriteErr(); err != nil {
				return err
			}
			return io.ErrClosedPipe
		case <-sessionCtx.Done():
			return getWriteErr()
		case <-stdinEOF:
			timer := time.NewTimer(opts.eofDrainTimeout)
			defer timer.Stop()
			select {
			case outCh <- payload:
				return nil
			case <-writerDone:
				if err := getWriteErr(); err != nil {
					return err
				}
				return io.ErrClosedPipe
			case <-sessionCtx.Done():
				return getWriteErr()
			case <-timer.C:
				err := errors.New("stdout writer timed out during EOF drain: undelivered output")
				setWriteErr(err)
				sessionCancel()
				return err
			}
		}
	}

	var inflightMu sync.Mutex
	inflight := map[string]inflightEntry{}
	var tokenSeq atomic.Uint64
	sem := make(chan struct{}, maxConcurrentToolCalls)
	var wg sync.WaitGroup
	initialized := false

	waitWorkers := func(deadline time.Time, immediateCancel bool) {
		done := make(chan struct{})
		go func() {
			wg.Wait()
			close(done)
		}()
		if immediateCancel {
			sessionCancel()
			<-done
			return
		}
		rem := time.Until(deadline)
		if rem <= 0 {
			sessionCancel()
			<-done
			return
		}
		timer := time.NewTimer(rem)
		defer timer.Stop()
		select {
		case <-done:
		case <-ctx.Done():
			sessionCancel()
			<-done
		case <-timer.C:
			sessionCancel()
			<-done
		}
	}

	shutdown := func(drain time.Duration) error {
		var deadline time.Time
		if drain > 0 {
			deadline = time.Now().Add(drain)
			waitWorkers(deadline, false)
		} else {
			deadline = time.Now().Add(opts.writeShutdownTimeout)
			waitWorkers(deadline, true)
		}

		close(outCh)

		waitBudget := opts.writeShutdownTimeout
		if drain > 0 && sessionCtx.Err() == nil {
			rem := time.Until(deadline)
			if rem < 0 {
				rem = 0
			}
			waitBudget = rem
		}

		if waitBudget == 0 {
			select {
			case <-writerDone:
				return getWriteErr()
			default:
				if err := getWriteErr(); err != nil {
					return err
				}
				if drain > 0 {
					return errors.New("stdout writer timed out during EOF drain: undelivered output")
				}
				return nil
			}
		}

		timer := time.NewTimer(waitBudget)
		defer timer.Stop()
		select {
		case <-writerDone:
			return getWriteErr()
		case <-ctx.Done():
			if drain > 0 {
				grace := time.NewTimer(opts.writeShutdownTimeout)
				defer grace.Stop()
				select {
				case <-writerDone:
				case <-grace.C:
				}
			}
			return getWriteErr()
		case <-timer.C:
			if err := getWriteErr(); err != nil {
				return err
			}
			if drain > 0 {
				return errors.New("stdout writer timed out during EOF drain: undelivered output")
			}
			return nil
		}
	}

	for {
		var ev readEvent
		var ok bool
		select {
		case <-sessionCtx.Done():
			return shutdown(0)
		case ev, ok = <-events:
			if !ok {
				return shutdown(opts.eofDrainTimeout)
			}
		}

		if ev.err != nil {
			if werr := shutdown(0); werr != nil {
				return werr
			}
			return ev.err
		}
		if ev.tooLarge {
			if err := send(rpcResponse{
				JSONRPC: "2.0",
				ID:      json.RawMessage("null"),
				Error:   &rpcError{Code: -32600, Message: fmt.Sprintf("invalid request: frame exceeds %d-byte limit", maxFrameBytes)},
			}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}

		trimmed := trimJSONWhitespace(ev.line)
		if len(trimmed) == 0 {
			continue
		}
		if !utf8.Valid(trimmed) {
			if err := send(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32700, Message: "parse error: invalid UTF-8"}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}
		if !json.Valid(trimmed) {
			if err := send(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32700, Message: "parse error: malformed JSON"}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}
		if trimmed[0] != '{' {
			if err := send(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: expected JSON object"}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}

		raw, err := parseObjectNoDuplicateKeys(trimmed)
		if err != nil {
			if err := send(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: " + err.Error()}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}
		extErr := error(nil)
		for k, v := range raw {
			if k == "jsonrpc" || k == "method" || k == "id" || k == "params" {
				continue
			}
			if err := validateNoDuplicateKeysRecursive(v, 0); err != nil {
				extErr = err
				break
			}
		}
		if extErr != nil {
			if err := send(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: " + extErr.Error()}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}

		var jrpc string
		if rawJrpc, ok := raw["jsonrpc"]; !ok || decodeStrictStringToken(rawJrpc, &jrpc) != nil || jrpc != "2.0" {
			if err := send(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: jsonrpc must be \"2.0\""}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}
		var method string
		if rawMethod, ok := raw["method"]; !ok || decodeStrictStringToken(rawMethod, &method) != nil || strings.TrimSpace(method) == "" {
			if err := send(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: method must be a non-empty string"}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}

		idRaw, hasID := raw["id"]
		if !hasID {
			if method == "notifications/cancelled" {
				if p, ok := raw["params"]; ok {
					if key, ok := parseCancelledNotificationParams(p); ok {
						inflightMu.Lock()
						if entry, exists := inflight[key]; exists {
							entry.clientCanceled.Store(true)
							entry.cancel()
						}
						inflightMu.Unlock()
					}
				}
			}
			continue
		}

		idKey, validID := canonicalRequestID(idRaw)
		if !validID {
			if err := send(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: id must be a valid string or integer"}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}

		inflightMu.Lock()
		_, dupInflight := inflight[idKey]
		inflightMu.Unlock()
		if dupInflight {
			if err := send(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32600, Message: "invalid request: duplicate in-flight request id"}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}

		params, hasParams := raw["params"]
		if hasParams {
			if err := validateNoDuplicateKeysRecursive(params, 0); err != nil {
				if serr := send(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32602, Message: "invalid params: " + err.Error()}}); serr != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return serr
				}
				continue
			}
		}

		switch method {
		case "initialize":
			if initialized {
				if err := send(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32600, Message: "invalid request: server already initialized"}}); err != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return err
				}
				continue
			}
			resp, okInit := handleInitialize(idRaw, version, params, hasParams)
			if okInit {
				initialized = true
			}
			if err := send(resp); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}

		case "ping":
			if hasParams {
				if err := validateEmptyObjectParams(params); err != nil {
					if serr := send(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32602, Message: "invalid ping params: " + err.Error()}}); serr != nil {
						if werr := shutdown(0); werr != nil {
							return werr
						}
						return serr
					}
					continue
				}
			}
			if err := send(rpcResponse{JSONRPC: "2.0", ID: idRaw, Result: map[string]any{}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}

		case "tools/list":
			if !initialized {
				if err := send(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32600, Message: "invalid request: server not initialized"}}); err != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return err
				}
				continue
			}
			if hasParams {
				if err := validateToolsListParams(params); err != nil {
					if serr := send(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32602, Message: "invalid tools/list params: " + err.Error()}}); serr != nil {
						if werr := shutdown(0); werr != nil {
							return werr
						}
						return serr
					}
					continue
				}
			}
			if err := send(rpcResponse{JSONRPC: "2.0", ID: idRaw, Result: map[string]any{"tools": listTools()}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}

		case "tools/call":
			if !initialized {
				if err := send(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32600, Message: "invalid request: server not initialized"}}); err != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return err
				}
				continue
			}
			if !hasParams {
				if err := send(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32602, Message: "invalid tools/call params: missing params"}}); err != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return err
				}
				continue
			}

			reqCtx, cancel := context.WithTimeout(sessionCtx, opts.toolTimeout)
			tok := tokenSeq.Add(1)
			clientCanceled := &atomic.Bool{}

			inflightMu.Lock()
			if _, dup := inflight[idKey]; dup {
				inflightMu.Unlock()
				cancel()
				if err := send(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32600, Message: "invalid request: duplicate in-flight request id"}}); err != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return err
				}
				continue
			}
			if len(inflight) >= maxInflightToolCalls {
				inflightMu.Unlock()
				cancel()
				if err := send(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32000, Message: "server busy: too many concurrent tool calls"}}); err != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return err
				}
				continue
			}
			inflight[idKey] = inflightEntry{token: tok, cancel: cancel, clientCanceled: clientCanceled}
			inflightMu.Unlock()

			idCopy := append(json.RawMessage(nil), idRaw...)
			paramsCopy := append(json.RawMessage(nil), params...)

			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() {
					cancel()
					inflightMu.Lock()
					if cur, exists := inflight[idKey]; exists && cur.token == tok {
						delete(inflight, idKey)
					}
					inflightMu.Unlock()
				}()

				select {
				case sem <- struct{}{}:
					defer func() { <-sem }()
				case <-reqCtx.Done():
					if !clientCanceled.Load() && sessionCtx.Err() == nil && errors.Is(reqCtx.Err(), context.DeadlineExceeded) {
						_ = send(toolJSONResponse(idCopy, map[string]any{
							"error": map[string]any{
								"code":    "timeout",
								"message": "tool call timed out waiting for execution slot",
							},
						}, true))
					}
					return
				}

				resp := handleToolCall(reqCtx, client, idCopy, paramsCopy)
				if clientCanceled.Load() || sessionCtx.Err() != nil {
					return
				}
				if errors.Is(reqCtx.Err(), context.DeadlineExceeded) {
					_ = send(toolJSONResponse(idCopy, map[string]any{
						"error": map[string]any{
							"code":    "timeout",
							"message": "tool call timed out",
						},
					}, true))
					return
				}
				if reqCtx.Err() != nil {
					return
				}
				_ = send(resp)
			}()

		default:
			if err := send(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32601, Message: fmt.Sprintf("method not found: %s", method)}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
		}
	}
}

func readFrames(ctx context.Context, r io.Reader, out chan<- readEvent, eofSignal chan<- struct{}) {
	defer close(out)
	defer close(eofSignal)
	br := bufio.NewReaderSize(r, 64*1024)
	var buf bytes.Buffer

	for {
		buf.Reset()
		tooLarge := false
		for {
			chunk, err := br.ReadSlice('\n')
			if errors.Is(err, bufio.ErrBufferFull) {
				if !tooLarge {
					if buf.Len()+len(chunk) > maxFrameBytes {
						tooLarge = true
						buf.Reset()
					} else {
						buf.Write(chunk)
					}
				}
				continue
			}
			if !tooLarge {
				if buf.Len()+len(chunk) > maxFrameBytes {
					tooLarge = true
					buf.Reset()
				} else {
					buf.Write(chunk)
				}
			}
			if err != nil {
				if errors.Is(err, io.EOF) {
					if tooLarge {
						select {
						case out <- readEvent{tooLarge: true}:
						case <-ctx.Done():
						}
					} else if buf.Len() > 0 {
						line := append([]byte(nil), buf.Bytes()...)
						select {
						case out <- readEvent{line: line}:
						case <-ctx.Done():
						}
					}
					return
				}
				select {
				case out <- readEvent{err: err}:
				case <-ctx.Done():
				}
				return
			}
			ev := readEvent{tooLarge: tooLarge}
			if !tooLarge {
				ev.line = append([]byte(nil), buf.Bytes()...)
			}
			select {
			case out <- ev:
			case <-ctx.Done():
				return
			}
			break
		}
	}
}

func trimJSONWhitespace(b []byte) []byte {
	start := 0
	for start < len(b) && isJSONWhitespace(b[start]) {
		start++
	}
	end := len(b)
	for end > start && isJSONWhitespace(b[end-1]) {
		end--
	}
	return b[start:end]
}

func isJSONWhitespace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\r' || c == '\n'
}

func hasUnpairedSurrogateEscape(raw []byte) bool {
	if len(raw) < 2 || raw[0] != '"' || raw[len(raw)-1] != '"' {
		return false
	}
	inner := raw[1 : len(raw)-1]
	for i := 0; i < len(inner); i++ {
		if inner[i] != '\\' {
			continue
		}
		if i+1 >= len(inner) {
			return false
		}
		if inner[i+1] != 'u' {
			i++
			continue
		}
		if i+6 > len(inner) {
			return false
		}
		val, ok := parseHex4(inner[i+2 : i+6])
		if !ok {
			return false
		}
		if val >= 0xDC00 && val <= 0xDFFF {
			return true
		}
		if val >= 0xD800 && val <= 0xDBFF {
			if i+12 > len(inner) || inner[i+6] != '\\' || inner[i+7] != 'u' {
				return true
			}
			low, okLow := parseHex4(inner[i+8 : i+12])
			if !okLow || low < 0xDC00 || low > 0xDFFF {
				return true
			}
			i += 11
			continue
		}
		i += 5
	}
	return false
}

func parseHex4(b []byte) (uint16, bool) {
	if len(b) != 4 {
		return 0, false
	}
	var out uint16
	for i := 0; i < 4; i++ {
		c := b[i]
		var d uint16
		switch {
		case c >= '0' && c <= '9':
			d = uint16(c - '0')
		case c >= 'a' && c <= 'f':
			d = uint16(c-'a') + 10
		case c >= 'A' && c <= 'F':
			d = uint16(c-'A') + 10
		default:
			return 0, false
		}
		out = (out << 4) | d
	}
	return out, true
}

func decodeStrictStringToken(raw json.RawMessage, dst *string) error {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || trimmed[0] != '"' {
		return errors.New("expected JSON string")
	}
	if hasUnpairedSurrogateEscape(trimmed) {
		return errors.New("string contains unpaired UTF-16 surrogate escape")
	}
	return json.Unmarshal(trimmed, dst)
}

func canonicalRequestID(raw json.RawMessage) (string, bool) {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return "", false
	}
	if trimmed[0] == '"' {
		var s string
		if err := decodeStrictStringToken(trimmed, &s); err != nil {
			return "", false
		}
		return "s:" + s, true
	}
	if (trimmed[0] >= '0' && trimmed[0] <= '9') || trimmed[0] == '-' {
		n, err := csic.ParseExactJSONInt64(trimmed)
		if err != nil {
			return "", false
		}
		return "n:" + strconv.FormatInt(n, 10), true
	}
	return "", false
}

func parseCancelledNotificationParams(raw json.RawMessage) (string, bool) {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return "", false
	}
	fields, err := parseObjectNoDuplicateKeys(trimmed)
	if err != nil {
		return "", false
	}
	var reqIDRaw json.RawMessage
	var hasReqID bool
	for k, v := range fields {
		switch k {
		case "requestId":
			reqIDRaw = v
			hasReqID = true
		case "reason":
			var s string
			if err := decodeStrictStringToken(v, &s); err != nil {
				return "", false
			}
		case "_meta":
			if err := validateMetaObject(v); err != nil {
				return "", false
			}
		default:
			return "", false
		}
	}
	if !hasReqID {
		return "", false
	}
	return canonicalRequestID(reqIDRaw)
}

func parseObjectNoDuplicateKeys(raw []byte) (map[string]json.RawMessage, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '{' {
		return nil, errors.New("expected JSON object")
	}
	fields := make(map[string]json.RawMessage)
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		key, ok := keyTok.(string)
		if !ok {
			return nil, errors.New("expected string key")
		}
		if _, exists := fields[key]; exists {
			return nil, fmt.Errorf("duplicate key %q", key)
		}
		var val json.RawMessage
		if err := dec.Decode(&val); err != nil {
			return nil, err
		}
		fields[key] = val
	}
	endTok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	if delim, ok := endTok.(json.Delim); !ok || delim != '}' {
		return nil, errors.New("unterminated JSON object")
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, errors.New("unexpected trailing tokens")
	}
	return fields, nil
}

func validateNoDuplicateKeysRecursive(raw []byte, depth int) error {
	if depth > maxJSONValidationDepth {
		return errors.New("JSON nesting depth exceeded")
	}
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 {
		return errors.New("empty JSON value")
	}
	switch trimmed[0] {
	case '{':
		fields, err := parseObjectNoDuplicateKeys(trimmed)
		if err != nil {
			return err
		}
		for _, v := range fields {
			if err := validateNoDuplicateKeysRecursive(v, depth+1); err != nil {
				return err
			}
		}
		return nil
	case '[':
		var elems []json.RawMessage
		if err := json.Unmarshal(trimmed, &elems); err != nil {
			return err
		}
		for _, el := range elems {
			if err := validateNoDuplicateKeysRecursive(el, depth+1); err != nil {
				return err
			}
		}
		return nil
	default:
		if !json.Valid(trimmed) {
			return errors.New("invalid JSON value")
		}
		return nil
	}
}

func validateMetaObject(raw json.RawMessage) error {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return errors.New("_meta must be a JSON object")
	}
	fields, err := parseObjectNoDuplicateKeys(trimmed)
	if err != nil {
		return err
	}
	for k, v := range fields {
		if err := validateNoDuplicateKeysRecursive(v, 1); err != nil {
			return err
		}
		if k == "progressToken" && !isValidProgressToken(v) {
			return errors.New("_meta.progressToken must be a valid string or integer")
		}
	}
	return nil
}

func isValidProgressToken(raw json.RawMessage) bool {
	tv := trimJSONWhitespace(raw)
	if len(tv) == 0 {
		return false
	}
	if tv[0] == '"' {
		var s string
		return decodeStrictStringToken(tv, &s) == nil
	}
	if (tv[0] >= '0' && tv[0] <= '9') || tv[0] == '-' {
		_, err := csic.ParseExactJSONInt64(tv)
		return err == nil
	}
	return false
}

func validateEmptyObjectParams(raw json.RawMessage) error {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return errors.New("params must be a JSON object")
	}
	fields, err := parseObjectNoDuplicateKeys(trimmed)
	if err != nil {
		return err
	}
	for k, v := range fields {
		if k != "_meta" {
			return fmt.Errorf("unexpected parameter %q", k)
		}
		if err := validateMetaObject(v); err != nil {
			return err
		}
	}
	return nil
}

func validateToolsListParams(raw json.RawMessage) error {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return errors.New("params must be a JSON object")
	}
	fields, err := parseObjectNoDuplicateKeys(trimmed)
	if err != nil {
		return err
	}
	for k, v := range fields {
		switch k {
		case "_meta":
			if err := validateMetaObject(v); err != nil {
				return err
			}
		case "cursor":
			var s string
			if err := decodeStrictStringToken(v, &s); err != nil {
				return errors.New("cursor must be a valid string")
			}
		default:
			return fmt.Errorf("unexpected parameter %q", k)
		}
	}
	return nil
}

func handleInitialize(id json.RawMessage, version string, rawParams json.RawMessage, hasParams bool) (rpcResponse, bool) {
	if !hasParams {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: params object is required"}}, false
	}
	trimmed := trimJSONWhitespace(rawParams)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: expected JSON object"}}, false
	}
	fields, err := parseObjectNoDuplicateKeys(trimmed)
	if err != nil {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: " + err.Error()}}, false
	}
	if rawMeta, ok := fields["_meta"]; ok {
		if err := validateMetaObject(rawMeta); err != nil {
			return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: " + err.Error()}}, false
		}
	}
	rawProto, okProto := fields["protocolVersion"]
	var protoReq string
	if !okProto || decodeStrictStringToken(rawProto, &protoReq) != nil || strings.TrimSpace(protoReq) == "" {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: protocolVersion must be a non-empty string"}}, false
	}
	rawCaps, okCaps := fields["capabilities"]
	trimmedCaps := trimJSONWhitespace(rawCaps)
	if !okCaps || len(trimmedCaps) == 0 || trimmedCaps[0] != '{' {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: capabilities must be a JSON object"}}, false
	}
	if err := validateNoDuplicateKeysRecursive(trimmedCaps, 0); err != nil {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: capabilities: " + err.Error()}}, false
	}
	rawClient, okClient := fields["clientInfo"]
	trimmedClient := trimJSONWhitespace(rawClient)
	if !okClient || len(trimmedClient) == 0 || trimmedClient[0] != '{' {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: clientInfo must be a JSON object"}}, false
	}
	if err := validateNoDuplicateKeysRecursive(trimmedClient, 0); err != nil {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: clientInfo: " + err.Error()}}, false
	}
	clientFields, err := parseObjectNoDuplicateKeys(trimmedClient)
	if err != nil {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: clientInfo: " + err.Error()}}, false
	}
	var clientName string
	if rn, ok := clientFields["name"]; !ok || decodeStrictStringToken(rn, &clientName) != nil || strings.TrimSpace(clientName) == "" {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: clientInfo.name must be a non-empty string"}}, false
	}
	var clientVer string
	if rv, ok := clientFields["version"]; !ok || decodeStrictStringToken(rv, &clientVer) != nil || strings.TrimSpace(clientVer) == "" {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: clientInfo.version must be a non-empty string"}}, false
	}

	proto := defaultProtocolVersion
	if supportedProtocolVersions[protoReq] {
		proto = protoReq
	}
	return rpcResponse{
		JSONRPC: "2.0",
		ID:      id,
		Result: map[string]any{
			"protocolVersion": proto,
			"capabilities":    map[string]any{"tools": map[string]any{}},
			"serverInfo":      map[string]any{"name": "digital-csic-cli", "version": version},
		},
	}, true
}

func listTools() []toolDefinition {
	ro := toolAnnotations{
		ReadOnlyHint:    true,
		DestructiveHint: false,
		IdempotentHint:  true,
		OpenWorldHint:   true,
	}

	return []toolDefinition{
		{
			Name:        "csic_search",
			Description: "Search Spain's Digital.CSIC open-science institutional repository via its public OpenSearch Atom XML endpoint (/open-search/). Compensates for Digital.CSIC's verified rpp-1 pagination quirk by requesting rpp=limit+1 (capped at 100) and reporting requested_limit, requested_rpp, returned, and optional total_results transparently.",
			InputSchema: map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"required":             []string{"query"},
				"properties": map[string]any{
					"query": map[string]any{"type": "string", "minLength": 1, "maxLength": 500, "description": "Full-text search query."},
					"start": map[string]any{"type": "integer", "minimum": 1, "maximum": 100000, "description": "1-based start offset (default 1)."},
					"limit": map[string]any{"type": "integer", "minimum": 1, "maximum": 100, "description": "Maximum entries to return (default 10, max 100)."},
				},
			},
			Annotations: ro,
		},
		{
			Name:        "csic_get_record",
			Description: "Retrieve full bibliographic and open-access rights metadata for a single Digital.CSIC item via OAI-PMH 2.0 GetRecord (/dspace-oai/request). Accepts short handle (10261/1399), handle URL (https://hdl.handle.net/10261/1399), repository URL (https://digital.csic.es/handle/10261/1399), or OAI identifier (oai:digital.csic.es:10261/1399).",
			InputSchema: map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"required":             []string{"id"},
				"properties": map[string]any{
					"id":              map[string]any{"type": "string", "minLength": 1, "maxLength": 256, "description": "Digital.CSIC handle, handle URL, repository URL, or OAI identifier."},
					"metadata_prefix": map[string]any{"type": "string", "enum": csic.ValidMetadataPrefixes, "description": "OAI-PMH metadataPrefix: oai_dc (default) or datacite."},
				},
			},
			Annotations: ro,
		},
		{
			Name:        "csic_recent",
			Description: "Fetch recently deposited items from Digital.CSIC's public site-wide RSS 2.0 feed (/feed/rss_2.0/site) with optional accent-insensitive filtering.",
			InputSchema: map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"search": map[string]any{"type": "string", "minLength": 1, "maxLength": 256, "description": "Optional accent-insensitive title, author, handle, or description filter."},
					"limit":  map[string]any{"type": "integer", "minimum": 0, "maximum": 500, "description": "Maximum items to return (default 20; 0 returns all items in feed)."},
				},
			},
			Annotations: ro,
		},
		{
			Name:        "csic_list_sets",
			Description: "List one single OAI-PMH ListSets page of CSIC institutes, communities (com_*), and collections (col_*). Never auto-paginates (respects Crawl-delay: 3); pass next_resumption_token in a subsequent call to fetch the next page.",
			InputSchema: map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"resumption_token": map[string]any{"type": "string", "minLength": 1, "maxLength": 512, "description": "Optional OAI-PMH resumptionToken returned by a previous call."},
					"search":           map[string]any{"type": "string", "minLength": 1, "maxLength": 256, "description": "Optional accent-insensitive filter applied to the current page only."},
				},
			},
			Annotations: ro,
		},
		{
			Name:        "csic_harvest_records",
			Description: "Harvest a single bounded OAI-PMH 2.0 ListRecords page (up to 100 records) without auto-pagination (respecting robots.txt Crawl-delay: 3). Per OAI-PMH 2.0, resumption_token is exclusive and cannot be combined with metadata_prefix, set, from, or until.",
			InputSchema: map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"metadata_prefix":  map[string]any{"type": "string", "enum": csic.ValidMetadataPrefixes, "description": "OAI-PMH metadataPrefix: oai_dc (default) or datacite. Forbidden when resumption_token is set."},
					"set":              map[string]any{"type": "string", "minLength": 1, "maxLength": 128, "description": "Optional OAI-PMH setSpec (e.g. com_10261_25). Forbidden when resumption_token is set."},
					"from":             map[string]any{"type": "string", "minLength": 10, "maxLength": 20, "description": "Optional OAI-PMH start date (YYYY-MM-DD or YYYY-MM-DDTHH:MM:SSZ). Forbidden when resumption_token is set."},
					"until":            map[string]any{"type": "string", "minLength": 10, "maxLength": 20, "description": "Optional OAI-PMH end date (YYYY-MM-DD or YYYY-MM-DDTHH:MM:SSZ). Forbidden when resumption_token is set."},
					"resumption_token": map[string]any{"type": "string", "minLength": 1, "maxLength": 512, "description": "Exclusive OAI-PMH resumptionToken for fetching the next page."},
					"limit":            map[string]any{"type": "integer", "minimum": 0, "maximum": 100, "description": "Optional client-side cap on records returned from this single page (0 = all in page)."},
				},
			},
			Annotations: ro,
		},
	}
}

func parseStrictArgs(raw json.RawMessage, allowed map[string]bool) (map[string]json.RawMessage, error) {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 {
		return map[string]json.RawMessage{}, nil
	}
	if trimmed[0] != '{' {
		return nil, errors.New("arguments must be a JSON object")
	}
	fields, err := parseObjectNoDuplicateKeys(trimmed)
	if err != nil {
		return nil, err
	}
	for k, v := range fields {
		if !allowed[k] {
			return nil, fmt.Errorf("unknown argument %q", k)
		}
		if bytes.Equal(trimJSONWhitespace(v), []byte("null")) {
			return nil, fmt.Errorf("argument %q must not be null", k)
		}
	}
	return fields, nil
}

func decodeString(raw json.RawMessage, name string) (string, error) {
	var s string
	if err := decodeStrictStringToken(raw, &s); err != nil {
		return "", fmt.Errorf("argument %q must be a valid string", name)
	}
	return s, nil
}

func decodeIntegral(raw json.RawMessage, name string, minVal, maxVal int) (int, error) {
	trimmed := trimJSONWhitespace(raw)
	n, err := csic.ParseExactJSONInt64(trimmed)
	if err != nil {
		return 0, fmt.Errorf("argument %q must be an integer", name)
	}
	if n < int64(minVal) || n > int64(maxVal) {
		return 0, fmt.Errorf("argument %q must be an integer between %d and %d", name, minVal, maxVal)
	}
	return int(n), nil
}

func decodeRequiredNonBlank(fields map[string]json.RawMessage, name string) (string, error) {
	raw, ok := fields[name]
	if !ok {
		return "", fmt.Errorf("%s is required", name)
	}
	s, err := decodeString(raw, name)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(s) == "" {
		return "", fmt.Errorf("%s must not be blank", name)
	}
	return s, nil
}

func invalidParamsError(id json.RawMessage, msg string) rpcResponse {
	return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid arguments: " + msg}}
}

func toolJSONResponse(id json.RawMessage, payload any, isError bool) rpcResponse {
	b, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32603, Message: "failed to encode tool response"}}
	}
	return rpcResponse{
		JSONRPC: "2.0",
		ID:      id,
		Result: toolCallResult{
			Content: []toolContent{{Type: "text", Text: string(b)}},
			IsError: isError,
		},
	}
}

func mapDomainError(id json.RawMessage, err error) rpcResponse {
	var valErr *csic.ValidationError
	if errors.As(err, &valErr) {
		return toolJSONResponse(id, map[string]any{
			"error": map[string]any{
				"code":    "invalid_arguments",
				"message": valErr.Message,
			},
		}, true)
	}
	var nfErr *csic.NotFoundError
	if errors.As(err, &nfErr) {
		return toolJSONResponse(id, map[string]any{
			"error": map[string]any{
				"code":    "not_found",
				"message": nfErr.Message,
			},
		}, true)
	}
	var upErr *csic.UpstreamError
	if errors.As(err, &upErr) {
		code := "upstream_error"
		if upErr.Blocked {
			code = "rate_limited"
		}
		return toolJSONResponse(id, map[string]any{
			"error": map[string]any{
				"code":        code,
				"message":     upErr.Error(),
				"status_code": upErr.StatusCode,
				"retry_after": upErr.RetryAfter,
			},
		}, true)
	}
	return toolJSONResponse(id, map[string]any{
		"error": map[string]any{
			"code":    "internal_error",
			"message": err.Error(),
		},
	}, true)
}

func decodeSearchArgs(rawArgs json.RawMessage) (csic.SearchOptions, error) {
	fields, err := parseStrictArgs(rawArgs, map[string]bool{"query": true, "start": true, "limit": true})
	if err != nil {
		return csic.SearchOptions{}, err
	}
	query, err := decodeRequiredNonBlank(fields, "query")
	if err != nil {
		return csic.SearchOptions{}, err
	}
	opts := csic.SearchOptions{
		Query: query,
		Start: 1,
		Limit: 10,
	}
	if r, ok := fields["start"]; ok {
		opts.Start, err = decodeIntegral(r, "start", 1, 100000)
		if err != nil {
			return opts, err
		}
	}
	if r, ok := fields["limit"]; ok {
		opts.Limit, err = decodeIntegral(r, "limit", 1, 100)
		if err != nil {
			return opts, err
		}
	}
	return csic.ValidateSearchOptions(opts)
}

func decodeRecordArgs(rawArgs json.RawMessage) (csic.RecordOptions, error) {
	fields, err := parseStrictArgs(rawArgs, map[string]bool{"id": true, "metadata_prefix": true})
	if err != nil {
		return csic.RecordOptions{}, err
	}
	id, err := decodeRequiredNonBlank(fields, "id")
	if err != nil {
		return csic.RecordOptions{}, err
	}
	opts := csic.RecordOptions{
		ID:             id,
		MetadataPrefix: csic.PrefixOAIDC,
	}
	if r, ok := fields["metadata_prefix"]; ok {
		p, err := decodeString(r, "metadata_prefix")
		if err != nil {
			return opts, err
		}
		if !allowedMetadataPrefixes[p] {
			return opts, fmt.Errorf("metadata_prefix must be one of %s", strings.Join(csic.ValidMetadataPrefixes, ", "))
		}
		opts.MetadataPrefix = p
	}
	opts, _, _, err = csic.ValidateRecordOptions(opts)
	return opts, err
}

func decodeRecentArgs(rawArgs json.RawMessage) (csic.RecentOptions, error) {
	fields, err := parseStrictArgs(rawArgs, map[string]bool{"search": true, "limit": true})
	if err != nil {
		return csic.RecentOptions{}, err
	}
	opts := csic.RecentOptions{Limit: 20}
	if r, ok := fields["search"]; ok {
		s, err := decodeString(r, "search")
		if err != nil {
			return opts, err
		}
		if strings.TrimSpace(s) == "" {
			return opts, errors.New("search must not be blank")
		}
		opts.Search = s
	}
	if r, ok := fields["limit"]; ok {
		opts.Limit, err = decodeIntegral(r, "limit", 0, 500)
		if err != nil {
			return opts, err
		}
	}
	return csic.ValidateRecentOptions(opts)
}

func decodeSetsArgs(rawArgs json.RawMessage) (csic.SetsOptions, error) {
	fields, err := parseStrictArgs(rawArgs, map[string]bool{"resumption_token": true, "search": true})
	if err != nil {
		return csic.SetsOptions{}, err
	}
	var opts csic.SetsOptions
	if r, ok := fields["resumption_token"]; ok {
		s, err := decodeString(r, "resumption_token")
		if err != nil {
			return opts, err
		}
		if strings.TrimSpace(s) == "" {
			return opts, errors.New("resumption_token must not be blank")
		}
		opts.ResumptionToken = s
	}
	if r, ok := fields["search"]; ok {
		s, err := decodeString(r, "search")
		if err != nil {
			return opts, err
		}
		if strings.TrimSpace(s) == "" {
			return opts, errors.New("search must not be blank")
		}
		opts.Search = s
	}
	return csic.ValidateSetsOptions(opts)
}

func decodeHarvestArgs(rawArgs json.RawMessage) (csic.HarvestOptions, error) {
	allowed := map[string]bool{
		"metadata_prefix":  true,
		"set":              true,
		"from":             true,
		"until":            true,
		"resumption_token": true,
		"limit":            true,
	}
	fields, err := parseStrictArgs(rawArgs, allowed)
	if err != nil {
		return csic.HarvestOptions{}, err
	}
	var opts csic.HarvestOptions
	if r, ok := fields["metadata_prefix"]; ok {
		p, err := decodeString(r, "metadata_prefix")
		if err != nil {
			return opts, err
		}
		if !allowedMetadataPrefixes[p] {
			return opts, fmt.Errorf("metadata_prefix must be one of %s", strings.Join(csic.ValidMetadataPrefixes, ", "))
		}
		opts.MetadataPrefix = p
		opts.MetadataPrefixExplicit = true
	}
	if r, ok := fields["set"]; ok {
		s, err := decodeString(r, "set")
		if err != nil {
			return opts, err
		}
		if strings.TrimSpace(s) == "" {
			return opts, errors.New("set must not be blank")
		}
		opts.Set = s
	}
	if r, ok := fields["from"]; ok {
		s, err := decodeString(r, "from")
		if err != nil {
			return opts, err
		}
		if strings.TrimSpace(s) == "" {
			return opts, errors.New("from must not be blank")
		}
		opts.From = s
	}
	if r, ok := fields["until"]; ok {
		s, err := decodeString(r, "until")
		if err != nil {
			return opts, err
		}
		if strings.TrimSpace(s) == "" {
			return opts, errors.New("until must not be blank")
		}
		opts.Until = s
	}
	if r, ok := fields["resumption_token"]; ok {
		s, err := decodeString(r, "resumption_token")
		if err != nil {
			return opts, err
		}
		if strings.TrimSpace(s) == "" {
			return opts, errors.New("resumption_token must not be blank")
		}
		opts.ResumptionToken = s
	}
	if r, ok := fields["limit"]; ok {
		opts.Limit, err = decodeIntegral(r, "limit", 0, 100)
		if err != nil {
			return opts, err
		}
	}
	return csic.ValidateHarvestOptions(opts)
}

func handleToolCall(ctx context.Context, client *csic.Client, id json.RawMessage, rawParams json.RawMessage) rpcResponse {
	trimmed := trimJSONWhitespace(rawParams)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid tools/call params: expected JSON object"}}
	}
	topFields, err := parseObjectNoDuplicateKeys(trimmed)
	if err != nil {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid tools/call params: " + err.Error()}}
	}
	for k, v := range topFields {
		switch k {
		case "name", "arguments":
		case "_meta":
			if err := validateMetaObject(v); err != nil {
				return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid tools/call params: " + err.Error()}}
			}
		default:
			return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: fmt.Sprintf("invalid tools/call params: unknown field %q", k)}}
		}
	}
	rawName, okName := topFields["name"]
	var toolName string
	if !okName || decodeStrictStringToken(rawName, &toolName) != nil || strings.TrimSpace(toolName) == "" {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid tools/call params: name must be a non-empty string"}}
	}
	rawArgs := topFields["arguments"]

	switch toolName {
	case "csic_search":
		opts, err := decodeSearchArgs(rawArgs)
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		res, err := client.Search(ctx, opts)
		if err != nil {
			return mapDomainError(id, err)
		}
		return toolJSONResponse(id, res, false)

	case "csic_get_record":
		opts, err := decodeRecordArgs(rawArgs)
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		res, err := client.Record(ctx, opts)
		if err != nil {
			return mapDomainError(id, err)
		}
		return toolJSONResponse(id, res, false)

	case "csic_recent":
		opts, err := decodeRecentArgs(rawArgs)
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		res, err := client.Recent(ctx, opts)
		if err != nil {
			return mapDomainError(id, err)
		}
		return toolJSONResponse(id, res, false)

	case "csic_list_sets":
		opts, err := decodeSetsArgs(rawArgs)
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		res, err := client.Sets(ctx, opts)
		if err != nil {
			return mapDomainError(id, err)
		}
		return toolJSONResponse(id, res, false)

	case "csic_harvest_records":
		opts, err := decodeHarvestArgs(rawArgs)
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		res, err := client.Harvest(ctx, opts)
		if err != nil {
			return mapDomainError(id, err)
		}
		return toolJSONResponse(id, res, false)

	default:
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: fmt.Sprintf("unknown tool: %s", toolName)}}
	}
}
