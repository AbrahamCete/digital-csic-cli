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
	maxFrameBytes               = 10 << 20 // 10 MiB per JSON-RPC input line
	defaultMaxResponseFrame     = 4 << 20  // 4 MiB per serialized JSON-RPC output frame
	defaultMaxQueuedBytes       = 8 << 20  // 8 MiB cumulative queued output byte budget
	maxConcurrentToolCalls      = 4
	maxInflightToolCalls        = 16
	defaultToolTimeout          = 25 * time.Second
	eofDrainTimeout             = 5 * time.Second
	defaultWriteStallTimeout    = 5 * time.Second
	defaultWriteShutdownTimeout = 150 * time.Millisecond
	writerQueueCapacity         = maxInflightToolCalls + 16
	maxJSONValidationDepth      = 64
	maxErrorMessageRunes        = 512
)

var errWriteStalled = errors.New("stdout writer stalled: backpressure timeout")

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

type queuedFrame struct {
	payload []byte
	idKey   string
	token   uint64
}

type serveOptions struct {
	toolTimeout          time.Duration
	eofDrainTimeout      time.Duration
	writeStallTimeout    time.Duration
	writeShutdownTimeout time.Duration
	maxResponseFrame     int
	maxQueuedBytes       int
}

func defaultServeOptions() serveOptions {
	return serveOptions{
		toolTimeout:          defaultToolTimeout,
		eofDrainTimeout:      eofDrainTimeout,
		writeStallTimeout:    defaultWriteStallTimeout,
		writeShutdownTimeout: defaultWriteShutdownTimeout,
		maxResponseFrame:     defaultMaxResponseFrame,
		maxQueuedBytes:       defaultMaxQueuedBytes,
	}
}

type byteQueueBudget struct {
	mu      sync.Mutex
	max     int
	used    int
	changed chan struct{}
}

func newByteQueueBudget(max int) *byteQueueBudget {
	return &byteQueueBudget{
		max:     max,
		changed: make(chan struct{}),
	}
}

func (b *byteQueueBudget) acquire(ctx context.Context, writerDone <-chan struct{}, stallC <-chan time.Time, n int) error {
	if n <= 0 || b.max <= 0 {
		return nil
	}
	if n > b.max {
		return errors.New("serialized frame exceeds output queue byte budget")
	}
	for {
		b.mu.Lock()
		if b.used+n <= b.max {
			b.used += n
			b.mu.Unlock()
			return nil
		}
		ch := b.changed
		b.mu.Unlock()

		select {
		case <-ch:
		case <-writerDone:
			return io.ErrClosedPipe
		case <-ctx.Done():
			return ctx.Err()
		case <-stallC:
			return errWriteStalled
		}
	}
}

func (b *byteQueueBudget) release(n int) {
	if n <= 0 || b.max <= 0 {
		return
	}
	b.mu.Lock()
	b.used -= n
	if b.used < 0 {
		b.used = 0
	}
	close(b.changed)
	b.changed = make(chan struct{})
	b.mu.Unlock()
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
	if opts.writeStallTimeout <= 0 {
		opts.writeStallTimeout = opts.eofDrainTimeout
	}
	if opts.writeShutdownTimeout <= 0 {
		opts.writeShutdownTimeout = defaultWriteShutdownTimeout
	}
	if opts.maxResponseFrame <= 0 {
		opts.maxResponseFrame = defaultMaxResponseFrame
	}
	if opts.maxQueuedBytes <= 0 {
		opts.maxQueuedBytes = defaultMaxQueuedBytes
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

	var inflightMu sync.Mutex
	inflight := map[string]inflightEntry{}
	activeToolCalls := 0
	var tokenSeq atomic.Uint64

	releaseID := func(idKey string, tok uint64) {
		if idKey == "" {
			return
		}
		inflightMu.Lock()
		if cur, exists := inflight[idKey]; exists && cur.token == tok {
			delete(inflight, idKey)
		}
		inflightMu.Unlock()
	}

	budget := newByteQueueBudget(opts.maxQueuedBytes)
	outCh := make(chan queuedFrame, writerQueueCapacity)
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		for frame := range outCh {
			_, err := stdout.Write(frame.payload)
			budget.release(len(frame.payload))
			releaseID(frame.idKey, frame.token)
			if err != nil {
				setWriteErr(err)
				sessionCancel()
				return
			}
		}
	}()

	stdinEOF := make(chan struct{})
	events := make(chan readEvent, 1)
	go readFrames(sessionCtx, stdin, events, stdinEOF)

	encodeFrame := func(resp rpcResponse) ([]byte, error) {
		if resp.Error != nil {
			resp.Error.Message = capErrorMessage(resp.Error.Message)
		}
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(resp); err != nil {
			return nil, err
		}
		payload := escapeJSONDisplayControls(buf.Bytes())
		if len(payload) > opts.maxResponseFrame {
			fallback := toolJSONResponse(resp.ID, map[string]any{
				"error": map[string]any{
					"code":    "response_too_large",
					"message": fmt.Sprintf("tool response exceeded %d-byte frame limit", opts.maxResponseFrame),
				},
			}, true)
			buf.Reset()
			enc2 := json.NewEncoder(&buf)
			enc2.SetEscapeHTML(false)
			if err := enc2.Encode(fallback); err != nil {
				return nil, err
			}
			payload = escapeJSONDisplayControls(buf.Bytes())
		}
		return payload, nil
	}

	// sendTracked serializes resp, enforces per-frame and cumulative byte budgets,
	// and enqueues onto outCh with a finite backpressure stall timeout independent of stdinEOF.
	// On success, ownership of (idKey, tok) transfers to the writer goroutine until stdout.Write finishes.
	sendTracked := func(resp rpcResponse, idKey string, tok uint64) error {
		if err := getWriteErr(); err != nil {
			releaseID(idKey, tok)
			return err
		}
		payload, err := encodeFrame(resp)
		if err != nil {
			releaseID(idKey, tok)
			return err
		}

		stallTimer := time.NewTimer(opts.writeStallTimeout)
		defer stallTimer.Stop()

		if err := budget.acquire(sessionCtx, writerDone, stallTimer.C, len(payload)); err != nil {
			releaseID(idKey, tok)
			if errors.Is(err, errWriteStalled) {
				setWriteErr(err)
				sessionCancel()
				return err
			}
			if werr := getWriteErr(); werr != nil {
				return werr
			}
			return err
		}

		frame := queuedFrame{payload: payload, idKey: idKey, token: tok}
		select {
		case outCh <- frame:
			return nil
		case <-writerDone:
			budget.release(len(payload))
			releaseID(idKey, tok)
			if err := getWriteErr(); err != nil {
				return err
			}
			return io.ErrClosedPipe
		case <-sessionCtx.Done():
			budget.release(len(payload))
			releaseID(idKey, tok)
			return getWriteErr()
		case <-stallTimer.C:
			budget.release(len(payload))
			releaseID(idKey, tok)
			setWriteErr(errWriteStalled)
			sessionCancel()
			return errWriteStalled
		}
	}

	// sendSync sends a synchronous response for a valid request idKey, holding the ID in inflight
	// until the writer goroutine actually completes stdout.Write.
	sendSync := func(resp rpcResponse, idKey string) error {
		if idKey == "" {
			return sendTracked(resp, "", 0)
		}
		tok := tokenSeq.Add(1)
		inflightMu.Lock()
		if _, dup := inflight[idKey]; dup {
			inflightMu.Unlock()
			return sendTracked(rpcResponse{
				JSONRPC: "2.0",
				ID:      resp.ID,
				Error:   &rpcError{Code: -32600, Message: "invalid request: duplicate in-flight request id"},
			}, "", 0)
		}
		inflight[idKey] = inflightEntry{token: tok}
		inflightMu.Unlock()
		return sendTracked(resp, idKey, tok)
	}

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
		if getWriteErr() != nil {
			drain = 0
		}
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
		if drain > 0 && sessionCtx.Err() == nil && getWriteErr() == nil {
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
			if err := sendTracked(rpcResponse{
				JSONRPC: "2.0",
				ID:      json.RawMessage("null"),
				Error:   &rpcError{Code: -32600, Message: fmt.Sprintf("invalid request: frame exceeds %d-byte limit", maxFrameBytes)},
			}, "", 0); err != nil {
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
			if err := sendTracked(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32700, Message: "parse error: invalid UTF-8"}}, "", 0); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}
		if !json.Valid(trimmed) {
			if err := sendTracked(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32700, Message: "parse error: malformed JSON"}}, "", 0); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}
		if trimmed[0] != '{' {
			if err := sendTracked(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: expected JSON object"}}, "", 0); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}

		raw, err := parseObjectNoDuplicateKeys(trimmed)
		if err != nil {
			if serr := sendTracked(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: " + err.Error()}}, "", 0); serr != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return serr
			}
			continue
		}
		var extErr error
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
			if serr := sendTracked(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: " + extErr.Error()}}, "", 0); serr != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return serr
			}
			continue
		}

		var jrpc string
		if rawJrpc, ok := raw["jsonrpc"]; !ok || decodeStrictStringToken(rawJrpc, &jrpc) != nil || jrpc != "2.0" {
			if err := sendTracked(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: jsonrpc must be \"2.0\""}}, "", 0); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}
		var method string
		if rawMethod, ok := raw["method"]; !ok || decodeStrictStringToken(rawMethod, &method) != nil || strings.TrimSpace(method) == "" {
			if err := sendTracked(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: method must be a non-empty string"}}, "", 0); err != nil {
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
						if entry, exists := inflight[key]; exists && entry.cancel != nil {
							if entry.clientCanceled != nil {
								entry.clientCanceled.Store(true)
							}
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
			if err := sendTracked(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: id must be a valid string or integer"}}, "", 0); err != nil {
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
			if err := sendTracked(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32600, Message: "invalid request: duplicate in-flight request id"}}, "", 0); err != nil {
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
				if serr := sendSync(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32602, Message: "invalid params: " + err.Error()}}, idKey); serr != nil {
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
				if err := sendSync(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32600, Message: "invalid request: server already initialized"}}, idKey); err != nil {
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
			if err := sendSync(resp, idKey); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}

		case "ping":
			if hasParams {
				if err := validateEmptyObjectParams(params); err != nil {
					if serr := sendSync(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32602, Message: "invalid ping params: " + err.Error()}}, idKey); serr != nil {
						if werr := shutdown(0); werr != nil {
							return werr
						}
						return serr
					}
					continue
				}
			}
			if err := sendSync(rpcResponse{JSONRPC: "2.0", ID: idRaw, Result: map[string]any{}}, idKey); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}

		case "tools/list":
			if !initialized {
				if err := sendSync(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32600, Message: "invalid request: server not initialized"}}, idKey); err != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return err
				}
				continue
			}
			if hasParams {
				if err := validateToolsListParams(params); err != nil {
					if serr := sendSync(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32602, Message: "invalid tools/list params: " + err.Error()}}, idKey); serr != nil {
						if werr := shutdown(0); werr != nil {
							return werr
						}
						return serr
					}
					continue
				}
			}
			if err := sendSync(rpcResponse{JSONRPC: "2.0", ID: idRaw, Result: map[string]any{"tools": listTools()}}, idKey); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}

		case "tools/call":
			if !initialized {
				if err := sendSync(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32600, Message: "invalid request: server not initialized"}}, idKey); err != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return err
				}
				continue
			}
			if !hasParams {
				if err := sendSync(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32602, Message: "invalid tools/call params: missing params"}}, idKey); err != nil {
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
				if err := sendTracked(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32600, Message: "invalid request: duplicate in-flight request id"}}, "", 0); err != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return err
				}
				continue
			}
			if activeToolCalls >= maxInflightToolCalls {
				inflightMu.Unlock()
				cancel()
				if err := sendSync(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32000, Message: "server busy: too many concurrent tool calls"}}, idKey); err != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return err
				}
				continue
			}
			inflight[idKey] = inflightEntry{token: tok, cancel: cancel, clientCanceled: clientCanceled}
			activeToolCalls++
			inflightMu.Unlock()

			idCopy := append(json.RawMessage(nil), idRaw...)
			paramsCopy := append(json.RawMessage(nil), params...)

			wg.Add(1)
			go func() {
				defer wg.Done()
				transferred := false
				defer func() {
					cancel()
					inflightMu.Lock()
					activeToolCalls--
					if !transferred {
						if cur, exists := inflight[idKey]; exists && cur.token == tok {
							delete(inflight, idKey)
						}
					}
					inflightMu.Unlock()
				}()

				select {
				case sem <- struct{}{}:
					defer func() { <-sem }()
				case <-reqCtx.Done():
					if !clientCanceled.Load() && sessionCtx.Err() == nil && errors.Is(reqCtx.Err(), context.DeadlineExceeded) {
						if err := sendTracked(toolJSONResponse(idCopy, map[string]any{
							"error": map[string]any{
								"code":    "timeout",
								"message": "tool call timed out waiting for execution slot",
							},
						}, true), idKey, tok); err == nil {
							transferred = true
						}
					}
					return
				}

				resp := handleToolCall(reqCtx, client, idCopy, paramsCopy)
				if clientCanceled.Load() || sessionCtx.Err() != nil {
					return
				}
				if errors.Is(reqCtx.Err(), context.DeadlineExceeded) {
					if err := sendTracked(toolJSONResponse(idCopy, map[string]any{
						"error": map[string]any{
							"code":    "timeout",
							"message": "tool call timed out",
						},
					}, true), idKey, tok); err == nil {
						transferred = true
					}
					return
				}
				if reqCtx.Err() != nil {
					return
				}
				if err := sendTracked(resp, idKey, tok); err == nil {
					transferred = true
				}
			}()

		default:
			if err := sendSync(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32601, Message: fmt.Sprintf("method not found: %s", sanitizeDisplayText(method, 64))}}, idKey); err != nil {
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

func escapeJSONDisplayControls(raw []byte) []byte {
	var out bytes.Buffer
	out.Grow(len(raw))
	for i := 0; i < len(raw); {
		r, size := utf8.DecodeRune(raw[i:])
		if shouldEscapeDisplayRune(r) {
			fmt.Fprintf(&out, "\\u%04x", r)
		} else {
			out.Write(raw[i : i+size])
		}
		i += size
	}
	return out.Bytes()
}

func shouldEscapeDisplayRune(r rune) bool {
	return r == 0x7f ||
		(r >= 0x80 && r <= 0x9f) ||
		r == 0x061c ||
		r == 0x200e || r == 0x200f ||
		(r >= 0x202a && r <= 0x202e) ||
		(r >= 0x2066 && r <= 0x2069) ||
		r == 0x2028 || r == 0x2029
}

func sanitizeDisplayText(s string, maxRunes int) string {
	var b strings.Builder
	count := 0
	for _, r := range s {
		if r < 0x20 || shouldEscapeDisplayRune(r) {
			continue
		}
		if maxRunes > 0 && count >= maxRunes {
			b.WriteString("...")
			break
		}
		b.WriteRune(r)
		count++
	}
	return b.String()
}

func capErrorMessage(msg string) string {
	s := strings.TrimSpace(msg)
	if utf8.RuneCountInString(s) <= maxErrorMessageRunes {
		return s
	}
	r := []rune(s)
	return string(r[:maxErrorMessageRunes]) + "..."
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

// validateNoDuplicateKeysRecursive performs a single-pass streaming scan over raw JSON bytes
// without copying nested subtrees per level, rejecting duplicate object keys and excessive nesting depth.
func validateNoDuplicateKeysRecursive(raw []byte, startDepth int) error {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 {
		return errors.New("empty JSON value")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	if err := validateJSONValueStream(dec, startDepth); err != nil {
		return err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return errors.New("unexpected trailing JSON tokens")
	}
	return nil
}

func validateJSONValueStream(dec *json.Decoder, depth int) error {
	if depth > maxJSONValidationDepth {
		return errors.New("JSON nesting depth exceeded")
	}
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	delim, ok := tok.(json.Delim)
	if !ok {
		return nil
	}
	switch delim {
	case '{':
		seen := make(map[string]struct{})
		for dec.More() {
			keyTok, err := dec.Token()
			if err != nil {
				return err
			}
			key, ok := keyTok.(string)
			if !ok {
				return errors.New("expected string key")
			}
			if _, exists := seen[key]; exists {
				return fmt.Errorf("duplicate key %q", sanitizeDisplayText(key, 64))
			}
			seen[key] = struct{}{}
			if err := validateJSONValueStream(dec, depth+1); err != nil {
				return err
			}
		}
		endTok, err := dec.Token()
		if err != nil {
			return err
		}
		if endDelim, ok := endTok.(json.Delim); !ok || endDelim != '}' {
			return errors.New("unterminated JSON object")
		}
		return nil
	case '[':
		for dec.More() {
			if err := validateJSONValueStream(dec, depth+1); err != nil {
				return err
			}
		}
		endTok, err := dec.Token()
		if err != nil {
			return err
		}
		if endDelim, ok := endTok.(json.Delim); !ok || endDelim != ']' {
			return errors.New("unterminated JSON array")
		}
		return nil
	default:
		return errors.New("unexpected JSON delimiter")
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
			return fmt.Errorf("unexpected parameter %q", sanitizeDisplayText(k, 64))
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
			// This server returns all tools in a single page and never issues cursors.
			return errors.New("invalid or unsupported cursor")
		default:
			return fmt.Errorf("unexpected parameter %q", sanitizeDisplayText(k, 64))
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
			Description: "Search Spain's Digital.CSIC open-science institutional repository via its public OpenSearch Atom XML endpoint (/open-search/). Maps logical start=1 to wire start=0 so the first match is not dropped, forwards start > 1 directly, and reports start, wire_start, start_index, requested_limit, requested_rpp, upstream_count, returned, and optional total_results separately without auto-crawling (upstream may return short or overlapping pages).",
			InputSchema: map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"required":             []string{"query"},
				"properties": map[string]any{
					"query": map[string]any{"type": "string", "minLength": 1, "maxLength": 500, "description": "Full-text search query (up to 500 Unicode characters)."},
					"start": map[string]any{"type": "integer", "minimum": 1, "maximum": 100000, "description": "Logical 1-based start offset (default 1; start=1 maps to wire start=0)."},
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
			Description: "List one single OAI-PMH ListSets page of CSIC institutes, communities (com_*), and collections (col_*). Never auto-paginates; within this MCP server process outbound requests to the same origin are paced to >= 3s apart (robots.txt Crawl-delay: 3). Pass next_resumption_token in a subsequent call to fetch the next page.",
			InputSchema: map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"resumption_token": map[string]any{"type": "string", "minLength": 1, "maxLength": 512, "description": "Optional opaque OAI-PMH resumptionToken returned by a previous call."},
					"search":           map[string]any{"type": "string", "minLength": 1, "maxLength": 256, "description": "Optional accent-insensitive filter applied to the current page only."},
				},
			},
			Annotations: ro,
		},
		{
			Name:        "csic_harvest_records",
			Description: "Harvest a single bounded OAI-PMH 2.0 ListRecords page (up to 100 records) without auto-pagination; outbound requests within this MCP server process are paced to >= 3s apart (robots.txt Crawl-delay: 3). Per OAI-PMH 2.0, resumption_token is exclusive and cannot be combined with metadata_prefix, set, from, or until.",
			InputSchema: map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"metadata_prefix":  map[string]any{"type": "string", "enum": csic.ValidMetadataPrefixes, "description": "OAI-PMH metadataPrefix: oai_dc (default) or datacite. Forbidden when resumption_token is set."},
					"set":              map[string]any{"type": "string", "minLength": 1, "maxLength": 128, "description": "Optional OAI-PMH setSpec (e.g. com_10261_25). Forbidden when resumption_token is set."},
					"from":             map[string]any{"type": "string", "minLength": 10, "maxLength": 20, "description": "Optional OAI-PMH start date (YYYY-MM-DD or YYYY-MM-DDTHH:MM:SSZ). Forbidden when resumption_token is set."},
					"until":            map[string]any{"type": "string", "minLength": 10, "maxLength": 20, "description": "Optional OAI-PMH end date (YYYY-MM-DD or YYYY-MM-DDTHH:MM:SSZ). Forbidden when resumption_token is set."},
					"resumption_token": map[string]any{"type": "string", "minLength": 1, "maxLength": 512, "description": "Exclusive opaque OAI-PMH resumptionToken for fetching the next page."},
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
			return nil, fmt.Errorf("unknown argument %q", sanitizeDisplayText(k, 64))
		}
		if bytes.Equal(trimJSONWhitespace(v), []byte("null")) {
			return nil, fmt.Errorf("argument %q must not be null", sanitizeDisplayText(k, 64))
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
	return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid arguments: " + capErrorMessage(msg)}}
}

// toolJSONResponse serializes tool payloads using compact JSON to prevent nested
// pretty-printing amplification inside JSON-RPC text frames.
func toolJSONResponse(id json.RawMessage, payload any, isError bool) rpcResponse {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(payload); err != nil {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32603, Message: "failed to encode tool response"}}
	}
	text := strings.TrimSuffix(buf.String(), "\n")
	return rpcResponse{
		JSONRPC: "2.0",
		ID:      id,
		Result: toolCallResult{
			Content: []toolContent{{Type: "text", Text: text}},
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
				"message": capErrorMessage(valErr.Message),
			},
		}, true)
	}
	var nfErr *csic.NotFoundError
	if errors.As(err, &nfErr) {
		return toolJSONResponse(id, map[string]any{
			"error": map[string]any{
				"code":    "not_found",
				"message": capErrorMessage(nfErr.Message),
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
				"message":     capErrorMessage(upErr.Error()),
				"status_code": upErr.StatusCode,
				"retry_after": upErr.RetryAfter,
			},
		}, true)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return toolJSONResponse(id, map[string]any{
			"error": map[string]any{
				"code":    "timeout",
				"message": "upstream request timed out",
			},
		}, true)
	}
	return toolJSONResponse(id, map[string]any{
		"error": map[string]any{
			"code":    "internal_error",
			"message": capErrorMessage(err.Error()),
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
			return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: fmt.Sprintf("invalid tools/call params: unknown field %q", sanitizeDisplayText(k, 64))}}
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
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: fmt.Sprintf("unknown tool: %s", sanitizeDisplayText(toolName, 64))}}
	}
}
