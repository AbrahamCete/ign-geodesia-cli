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

	"github.com/AbrahamCete/ign-geodesia-cli/internal/geodesia"
)

const (
	defaultProtocolVersion      = "2025-06-18"
	maxFrameBytes               = 10 << 20 // 10 MiB JSON payload per line (excluding trailing LF/CRLF)
	maxConcurrentToolCalls      = 4
	maxInflightToolCalls        = 16
	defaultToolTimeout          = 25 * time.Second
	eofDrainTimeout             = 5 * time.Second
	defaultWriteShutdownTimeout = 150 * time.Millisecond
	writerQueueCapacity         = maxInflightToolCalls + 16
	defaultMaxToolResponseBytes = 2 << 20 // 2 MiB compact per-frame budget
	defaultMaxQueuedOutputBytes = 8 << 20 // 8 MiB aggregate queued output byte budget
	maxJSONValidationDepth      = 64
)

var supportedProtocolVersions = map[string]bool{
	"2024-11-05": true,
	"2025-06-18": true,
}

var mcpAllowedNetworks = map[string]bool{
	geodesia.CollectionERGNSS:      true,
	geodesia.CollectionREGENTE:     true,
	geodesia.CollectionROI:         true,
	geodesia.CollectionREDNAP:      true,
	geodesia.CollectionMareografos: true,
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
	maxToolResponseBytes int
	maxQueuedOutputBytes int
}

func defaultServeOptions() serveOptions {
	return serveOptions{
		toolTimeout:          defaultToolTimeout,
		eofDrainTimeout:      eofDrainTimeout,
		writeShutdownTimeout: defaultWriteShutdownTimeout,
		maxToolResponseBytes: defaultMaxToolResponseBytes,
		maxQueuedOutputBytes: defaultMaxQueuedOutputBytes,
	}
}

type outboundFrame struct {
	payload []byte
	onDone  func()
}

type outboundQueue struct {
	mu       sync.Mutex
	maxCount int
	maxBytes int
	frames   []outboundFrame
	bytes    int
	closed   bool
	spaceCh  chan struct{}
	itemCh   chan struct{}
}

func newOutboundQueue(maxCount, maxBytes int) *outboundQueue {
	return &outboundQueue{
		maxCount: maxCount,
		maxBytes: maxBytes,
		spaceCh:  make(chan struct{}),
		itemCh:   make(chan struct{}),
	}
}

func (q *outboundQueue) push(ctx context.Context, stallTimeout time.Duration, f outboundFrame) error {
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()

	for {
		q.mu.Lock()
		if q.closed {
			q.mu.Unlock()
			return io.ErrClosedPipe
		}
		if len(q.frames) == 0 || (len(q.frames) < q.maxCount && q.bytes+len(f.payload) <= q.maxBytes) {
			q.frames = append(q.frames, f)
			q.bytes += len(f.payload)
			close(q.itemCh)
			q.itemCh = make(chan struct{})
			q.mu.Unlock()
			return nil
		}
		waitCh := q.spaceCh
		q.mu.Unlock()

		if timer == nil {
			timer = time.NewTimer(stallTimeout)
		}
		select {
		case <-waitCh:
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return errors.New("stdout write backpressure timed out")
		}
	}
}

func (q *outboundQueue) pop() (outboundFrame, bool) {
	for {
		q.mu.Lock()
		if len(q.frames) > 0 {
			f := q.frames[0]
			q.frames[0] = outboundFrame{}
			q.frames = q.frames[1:]
			q.bytes -= len(f.payload)
			close(q.spaceCh)
			q.spaceCh = make(chan struct{})
			q.mu.Unlock()
			return f, true
		}
		if q.closed {
			q.mu.Unlock()
			return outboundFrame{}, false
		}
		waitCh := q.itemCh
		q.mu.Unlock()
		<-waitCh
	}
}

func (q *outboundQueue) close() {
	q.mu.Lock()
	if !q.closed {
		q.closed = true
		close(q.spaceCh)
		q.spaceCh = make(chan struct{})
		close(q.itemCh)
		q.itemCh = make(chan struct{})
	}
	q.mu.Unlock()
}

func (q *outboundQueue) drainOnAbort() {
	q.mu.Lock()
	if !q.closed {
		q.closed = true
		close(q.spaceCh)
		q.spaceCh = make(chan struct{})
		close(q.itemCh)
		q.itemCh = make(chan struct{})
	}
	rem := q.frames
	q.frames = nil
	q.bytes = 0
	q.mu.Unlock()

	for _, f := range rem {
		if f.onDone != nil {
			f.onDone()
		}
	}
}

// ServeStdio runs a strictly read-only MCP JSON-RPC 2.0 server over stdin/stdout.
func ServeStdio(ctx context.Context, client *geodesia.Client, version string, stdin io.Reader, stdout io.Writer) error {
	return serveStdio(ctx, client, version, stdin, stdout, defaultServeOptions())
}

func serveStdio(ctx context.Context, client *geodesia.Client, version string, stdin io.Reader, stdout io.Writer, opts serveOptions) error {
	if client == nil {
		client = geodesia.NewClient()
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
	if opts.maxToolResponseBytes <= 0 {
		opts.maxToolResponseBytes = defaultMaxToolResponseBytes
	}
	if opts.maxQueuedOutputBytes <= 0 {
		opts.maxQueuedOutputBytes = defaultMaxQueuedOutputBytes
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

	outQ := newOutboundQueue(writerQueueCapacity, opts.maxQueuedOutputBytes)
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		for {
			frame, ok := outQ.pop()
			if !ok {
				return
			}
			_, err := stdout.Write(frame.payload)
			if frame.onDone != nil {
				frame.onDone()
			}
			if err != nil {
				setWriteErr(err)
				sessionCancel()
				outQ.drainOnAbort()
				return
			}
		}
	}()

	sendFrame := func(resp rpcResponse, onDone func()) error {
		if err := getWriteErr(); err != nil {
			return err
		}
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(resp); err != nil {
			return err
		}
		payload := geodesia.EscapeJSONDisplayControls(buf.Bytes())
		err := outQ.push(sessionCtx, opts.eofDrainTimeout, outboundFrame{
			payload: payload,
			onDone:  onDone,
		})
		if err != nil {
			if werr := getWriteErr(); werr != nil {
				return werr
			}
			if sessionCtx.Err() == nil {
				setWriteErr(err)
				sessionCancel()
				return err
			}
			return nil
		}
		return nil
	}

	send := func(resp rpcResponse) error {
		return sendFrame(resp, nil)
	}

	events := make(chan readEvent, 1)
	go readFrames(sessionCtx, stdin, events)

	var inflightMu sync.Mutex
	inflight := map[string]inflightEntry{}
	var tokenSeq atomic.Uint64
	sem := make(chan struct{}, maxConcurrentToolCalls)
	var wg sync.WaitGroup
	initialized := false

	waitWorkers := func(drain time.Duration) {
		done := make(chan struct{})
		go func() {
			wg.Wait()
			close(done)
		}()
		if drain <= 0 {
			sessionCancel()
			<-done
			return
		}
		timer := time.NewTimer(drain)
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

	shutdown := func(eofDrain time.Duration) error {
		waitWorkers(eofDrain)
		outQ.close()

		if eofDrain > 0 && ctx.Err() == nil && getWriteErr() == nil {
			flushTimer := time.NewTimer(eofDrain)
			defer flushTimer.Stop()
			select {
			case <-writerDone:
				return getWriteErr()
			case <-ctx.Done():
			case <-flushTimer.C:
				sessionCancel()
				outQ.drainOnAbort()
				if werr := getWriteErr(); werr != nil {
					return werr
				}
				return errors.New("stdout flush timed out during EOF shutdown")
			}
		}

		timer := time.NewTimer(opts.writeShutdownTimeout)
		defer timer.Stop()
		select {
		case <-writerDone:
		case <-timer.C:
			outQ.drainOnAbort()
		}
		return getWriteErr()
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
		if geodesia.HasUnpairedSurrogateEscape(trimmed) {
			if err := send(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: unpaired UTF-16 surrogate escape"}}); err != nil {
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
		if _, hasResult := raw["result"]; hasResult {
			if err := send(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: conflicting JSON-RPC envelope fields (unexpected result)"}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}
		if _, hasErr := raw["error"]; hasErr {
			if err := send(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: conflicting JSON-RPC envelope fields (unexpected error)"}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}
		var extErr error
		for k, v := range raw {
			if k == "jsonrpc" || k == "method" || k == "id" || k == "params" {
				continue
			}
			if err := validateJSONStreaming(sessionCtx, v, maxJSONValidationDepth); err != nil {
				if sessionCtx.Err() != nil {
					return shutdown(0)
				}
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
		if rawJrpc, ok := raw["jsonrpc"]; !ok || geodesia.HasUnpairedSurrogateEscape(rawJrpc) || json.Unmarshal(rawJrpc, &jrpc) != nil || jrpc != "2.0" {
			if err := send(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: jsonrpc must be \"2.0\""}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}
		var method string
		if rawMethod, ok := raw["method"]; !ok || geodesia.HasUnpairedSurrogateEscape(rawMethod) || json.Unmarshal(rawMethod, &method) != nil || strings.TrimSpace(method) == "" {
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
					if err := validateJSONStreaming(sessionCtx, p, maxJSONValidationDepth); err == nil {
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
			}
			continue
		}

		idKey, validID := canonicalRequestID(idRaw)
		if !validID {
			if err := send(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: id must be a string or integer"}}); err != nil {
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
			if err := validateJSONStreaming(sessionCtx, params, maxJSONValidationDepth); err != nil {
				if sessionCtx.Err() != nil {
					return shutdown(0)
				}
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
				var releaseOnce sync.Once
				releaseID := func() {
					releaseOnce.Do(func() {
						inflightMu.Lock()
						if cur, exists := inflight[idKey]; exists && cur.token == tok {
							delete(inflight, idKey)
						}
						inflightMu.Unlock()
					})
				}
				enqueued := false
				defer func() {
					cancel()
					if !enqueued {
						releaseID()
					}
				}()

				select {
				case sem <- struct{}{}:
					defer func() { <-sem }()
				case <-reqCtx.Done():
					if !clientCanceled.Load() && sessionCtx.Err() == nil && errors.Is(reqCtx.Err(), context.DeadlineExceeded) {
						resp := toolJSONResponseBudget(idCopy, map[string]any{
							"error": map[string]any{
								"code":    "timeout",
								"message": "tool call timed out waiting for execution slot",
							},
						}, true, opts.maxToolResponseBytes)
						if err := sendFrame(resp, releaseID); err == nil {
							enqueued = true
						}
					}
					return
				}

				resp := handleToolCall(reqCtx, client, idCopy, paramsCopy, opts.maxToolResponseBytes)
				if clientCanceled.Load() || sessionCtx.Err() != nil {
					return
				}
				if errors.Is(reqCtx.Err(), context.DeadlineExceeded) {
					timeoutResp := toolJSONResponseBudget(idCopy, map[string]any{
						"error": map[string]any{
							"code":    "timeout",
							"message": "tool call timed out",
						},
					}, true, opts.maxToolResponseBytes)
					if err := sendFrame(timeoutResp, releaseID); err == nil {
						enqueued = true
					}
					return
				}
				if reqCtx.Err() != nil {
					return
				}
				if err := sendFrame(resp, releaseID); err == nil {
					enqueued = true
				}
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

func readFrames(ctx context.Context, r io.Reader, out chan<- readEvent) {
	defer close(out)
	br := bufio.NewReaderSize(r, 64*1024)
	var buf bytes.Buffer

	for {
		buf.Reset()
		tooLarge := false
		for {
			chunk, err := br.ReadSlice('\n')
			if errors.Is(err, bufio.ErrBufferFull) {
				if !tooLarge {
					if buf.Len()+len(chunk) > maxFrameBytes+2 {
						tooLarge = true
						buf.Reset()
					} else {
						buf.Write(chunk)
					}
				}
				continue
			}
			if err != nil {
				if !tooLarge {
					if buf.Len()+len(chunk) > maxFrameBytes {
						tooLarge = true
						buf.Reset()
					} else {
						buf.Write(chunk)
					}
				}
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

			if !tooLarge {
				if len(chunk) > 0 && chunk[len(chunk)-1] == '\n' {
					chunk = chunk[:len(chunk)-1]
				}
				if buf.Len()+len(chunk) > maxFrameBytes+1 {
					tooLarge = true
					buf.Reset()
				} else {
					buf.Write(chunk)
					b := buf.Bytes()
					if len(b) > 0 && b[len(b)-1] == '\r' {
						buf.Truncate(len(b) - 1)
					}
					if buf.Len() > maxFrameBytes {
						tooLarge = true
						buf.Reset()
					}
				}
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

func canonicalRequestID(raw json.RawMessage) (string, bool) {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return "", false
	}
	if trimmed[0] == '"' {
		if geodesia.HasUnpairedSurrogateEscape(trimmed) {
			return "", false
		}
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return "", false
		}
		return "s:" + s, true
	}
	if (trimmed[0] >= '0' && trimmed[0] <= '9') || trimmed[0] == '-' {
		n, err := geodesia.ParseExactJSONInt64(trimmed)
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
			if _, err := decodeString(v, "reason"); err != nil {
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

type jsonContainerFrame struct {
	kind      byte
	expectKey bool
	seenKeys  map[string]struct{}
}

func validateJSONStreaming(ctx context.Context, raw []byte, maxDepth int) error {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 {
		return errors.New("empty JSON value")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()

	var stack []jsonContainerFrame
	tokensSeen := 0
	sawRoot := false

	for {
		if ctx != nil && tokensSeen&0xff == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		tok, err := dec.Token()
		if errors.Is(err, io.EOF) {
			if !sawRoot || len(stack) != 0 {
				return errors.New("unexpected EOF in JSON value")
			}
			return nil
		}
		if err != nil {
			return err
		}
		tokensSeen++

		if delim, ok := tok.(json.Delim); ok {
			switch delim {
			case '{':
				if len(stack) >= maxDepth {
					return errors.New("JSON nesting depth exceeded")
				}
				sawRoot = true
				stack = append(stack, jsonContainerFrame{
					kind:      '{',
					expectKey: true,
					seenKeys:  make(map[string]struct{}),
				})
			case '[':
				if len(stack) >= maxDepth {
					return errors.New("JSON nesting depth exceeded")
				}
				sawRoot = true
				stack = append(stack, jsonContainerFrame{kind: '['})
			case '}':
				if len(stack) == 0 || stack[len(stack)-1].kind != '{' {
					return errors.New("mismatched closing brace")
				}
				stack = stack[:len(stack)-1]
				if len(stack) > 0 && stack[len(stack)-1].kind == '{' {
					stack[len(stack)-1].expectKey = true
				}
			case ']':
				if len(stack) == 0 || stack[len(stack)-1].kind != '[' {
					return errors.New("mismatched closing bracket")
				}
				stack = stack[:len(stack)-1]
				if len(stack) > 0 && stack[len(stack)-1].kind == '{' {
					stack[len(stack)-1].expectKey = true
				}
			default:
				return fmt.Errorf("unexpected JSON delimiter %q", delim)
			}
			continue
		}

		sawRoot = true
		if len(stack) > 0 && stack[len(stack)-1].kind == '{' {
			top := &stack[len(stack)-1]
			if top.expectKey {
				key, ok := tok.(string)
				if !ok {
					return errors.New("expected string key")
				}
				if _, dup := top.seenKeys[key]; dup {
					return fmt.Errorf("duplicate key %q", key)
				}
				top.seenKeys[key] = struct{}{}
				top.expectKey = false
			} else {
				top.expectKey = true
			}
		}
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
	if v, ok := fields["progressToken"]; ok && !isValidProgressToken(v) {
		return errors.New("_meta.progressToken must be a string or integer")
	}
	return nil
}

func isValidProgressToken(raw json.RawMessage) bool {
	tv := trimJSONWhitespace(raw)
	if len(tv) == 0 {
		return false
	}
	if tv[0] == '"' {
		if geodesia.HasUnpairedSurrogateEscape(tv) {
			return false
		}
		var s string
		return json.Unmarshal(tv, &s) == nil
	}
	if (tv[0] >= '0' && tv[0] <= '9') || tv[0] == '-' {
		_, err := geodesia.ParseExactJSONInt64(tv)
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
			s, err := decodeString(v, "cursor")
			if err != nil {
				return errors.New("cursor must be a string")
			}
			if s != "" {
				return errors.New("invalid cursor: tools/list does not support pagination")
			}
		default:
			return fmt.Errorf("unexpected parameter %q", k)
		}
	}
	return nil
}

func validateClientCapabilities(raw json.RawMessage) error {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return errors.New("capabilities must be a JSON object")
	}
	fields, err := parseObjectNoDuplicateKeys(trimmed)
	if err != nil {
		return err
	}
	if rawRoots, ok := fields["roots"]; ok {
		tr := trimJSONWhitespace(rawRoots)
		if len(tr) == 0 || tr[0] != '{' {
			return errors.New("capabilities.roots must be a JSON object")
		}
		rootsFields, err := parseObjectNoDuplicateKeys(tr)
		if err != nil {
			return fmt.Errorf("capabilities.roots: %w", err)
		}
		if rawLC, okLC := rootsFields["listChanged"]; okLC {
			tlc := trimJSONWhitespace(rawLC)
			if !bytes.Equal(tlc, []byte("true")) && !bytes.Equal(tlc, []byte("false")) {
				return errors.New("capabilities.roots.listChanged must be a boolean")
			}
		}
	}
	for _, key := range []string{"sampling", "elicitation", "experimental"} {
		if rawVal, ok := fields[key]; ok {
			tv := trimJSONWhitespace(rawVal)
			if len(tv) == 0 || tv[0] != '{' {
				return fmt.Errorf("capabilities.%s must be a JSON object", key)
			}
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
	if !okProto {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: protocolVersion must be a non-empty string"}}, false
	}
	protoReq, err := decodeString(rawProto, "protocolVersion")
	if err != nil || strings.TrimSpace(protoReq) == "" {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: protocolVersion must be a non-empty string"}}, false
	}
	rawCaps, okCaps := fields["capabilities"]
	if !okCaps {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: capabilities must be a JSON object"}}, false
	}
	if err := validateClientCapabilities(rawCaps); err != nil {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: " + err.Error()}}, false
	}
	rawClient, okClient := fields["clientInfo"]
	trimmedClient := trimJSONWhitespace(rawClient)
	if !okClient || len(trimmedClient) == 0 || trimmedClient[0] != '{' {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: clientInfo must be a JSON object"}}, false
	}
	clientFields, err := parseObjectNoDuplicateKeys(trimmedClient)
	if err != nil {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: clientInfo: " + err.Error()}}, false
	}
	rn, okN := clientFields["name"]
	if !okN {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: clientInfo.name must be a non-empty string"}}, false
	}
	clientName, err := decodeString(rn, "clientInfo.name")
	if err != nil || strings.TrimSpace(clientName) == "" {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: clientInfo.name must be a non-empty string"}}, false
	}
	rv, okV := clientFields["version"]
	if !okV {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: clientInfo.version must be a non-empty string"}}, false
	}
	clientVer, err := decodeString(rv, "clientInfo.version")
	if err != nil || strings.TrimSpace(clientVer) == "" {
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
			"serverInfo":      map[string]any{"name": "ign-geodesia-cli", "version": version},
		},
	}, true
}

func bboxSchemaProp(maxSpanDeg float64) map[string]any {
	return map[string]any{
		"type":        "array",
		"minItems":    4,
		"maxItems":    4,
		"items":       map[string]any{"type": "number"},
		"description": fmt.Sprintf("CRS84 bounding box [minLon, minLat, maxLon, maxLat] within Spain/FIR bounds (lon [-20, 6], lat [26, 45.5]) and max span %.1f° x %.1f°.", maxSpanDeg, maxSpanDeg),
	}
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
			Name:        "ign_list_networks",
			Description: "List supported Spain IGN OGC API Features collections (red_ergnss, red_regente, red_roi, red_nap, red_mareografos, namedplace; CC-BY 4.0). Strictly excludes administrativeunit, administrativeboundary, and nuc.",
			InputSchema: map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties":           map[string]any{},
			},
			Annotations: ro,
		},
		{
			Name:        "ign_geodetic_stations",
			Description: "Query Spain IGN geodetic stations, vertices, benchmarks, or tide gauges by exact id, spatial bbox, lat+lon+radius_km (sorted by Haversine distance), or bounded page (limit 1..200).",
			InputSchema: map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"required":             []string{"network"},
				"properties": map[string]any{
					"network":       map[string]any{"type": "string", "enum": geodesia.GeodeticNetworks, "description": "Target IGN geodetic collection."},
					"id":            map[string]any{"type": "string", "description": "Exact station/vertex/benchmark ID (e.g. ACOR, 55901, 12). Mutually exclusive with spatial/province/offset."},
					"bbox":          bboxSchemaProp(geodesia.MaxStationBBoxSpanDeg),
					"lat":           map[string]any{"type": "number", "minimum": geodesia.SpainMinLat, "maximum": geodesia.SpainMaxLat, "description": "WGS84 latitude in Spain [26.0, 45.5]. Must be paired with lon."},
					"lon":           map[string]any{"type": "number", "minimum": geodesia.SpainMinLon, "maximum": geodesia.SpainMaxLon, "description": "WGS84 longitude in Spain [-20.0, 6.0]. Must be paired with lat."},
					"radius_km":     map[string]any{"type": "number", "minimum": geodesia.MinStationRadiusKM, "maximum": geodesia.MaxStationRadiusKM, "description": "Search radius in kilometers around lat/lon (0.1..250, default 25)."},
					"province":      map[string]any{"type": "string", "description": "Optional client-side accent-insensitive province filter (not supported on red_mareografos)."},
					"limit":         map[string]any{"type": "integer", "minimum": geodesia.MinLimit, "maximum": geodesia.MaxLimit, "description": "Maximum items to return (1..200, default 50)."},
					"offset":        map[string]any{"type": "integer", "minimum": 0, "maximum": geodesia.MaxOffset, "description": "Pagination offset (0..100000)."},
					"skip_geometry": map[string]any{"type": "boolean", "description": "Pass skipGeometry=true upstream (falls back to ETRS89/WGS84 property coordinates)."},
				},
			},
			Annotations: ro,
		},
		{
			Name:        "ign_tide_gauges",
			Description: "List or look up Spain IGN tide gauges (red_mareografos) by optional exact id, bbox, or lat+lon+radius_km.",
			InputSchema: map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"id":            map[string]any{"type": "string", "description": "Exact tide gauge ID (e.g. ACOR1, ALAC1)."},
					"bbox":          bboxSchemaProp(geodesia.MaxStationBBoxSpanDeg),
					"lat":           map[string]any{"type": "number", "minimum": geodesia.SpainMinLat, "maximum": geodesia.SpainMaxLat, "description": "WGS84 latitude in Spain [26.0, 45.5]."},
					"lon":           map[string]any{"type": "number", "minimum": geodesia.SpainMinLon, "maximum": geodesia.SpainMaxLon, "description": "WGS84 longitude in Spain [-20.0, 6.0]."},
					"radius_km":     map[string]any{"type": "number", "minimum": geodesia.MinStationRadiusKM, "maximum": geodesia.MaxStationRadiusKM, "description": "Search radius in kilometers (0.1..250, default 100)."},
					"limit":         map[string]any{"type": "integer", "minimum": geodesia.MinLimit, "maximum": geodesia.MaxLimit, "description": "Maximum tide gauges to return (1..200, default 20)."},
					"offset":        map[string]any{"type": "integer", "minimum": 0, "maximum": geodesia.MaxOffset, "description": "Pagination offset (0..100000)."},
					"skip_geometry": map[string]any{"type": "boolean", "description": "Pass skipGeometry=true upstream."},
				},
			},
			Annotations: ro,
		},
		{
			Name:        "ign_search_toponyms",
			Description: "Search Spain's NGBE geographic place names (1.19M toponyms) by text via the official IGN NGBE viewer endpoint (POST https://visualizadores.ign.es/api/NGBE) with strict safe literal escaping.",
			InputSchema: map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"required":             []string{"query"},
				"properties": map[string]any{
					"query":    map[string]any{"type": "string", "minLength": 1, "maxLength": geodesia.MaxQueryRunes, "description": "Place-name search text (e.g. 'Cabo Ortegal', 'Sierra Nevada')."},
					"province": map[string]any{"type": "string", "description": "Optional client-side accent-insensitive province filter."},
					"page":     map[string]any{"type": "integer", "minimum": geodesia.MinPage, "maximum": geodesia.MaxPage, "description": "NGBE search result page (1..1000, default 1)."},
					"limit":    map[string]any{"type": "integer", "minimum": geodesia.MinLimit, "maximum": geodesia.MaxLimit, "description": "Maximum toponyms to return from page (1..200, default 20)."},
				},
			},
			Annotations: ro,
		},
		{
			Name:        "ign_nearby_toponyms",
			Description: "Find NGBE geographic place names (namedplace) near a coordinate (lat+lon+radius_m, sorted by exact Haversine distance) or within a bounded CRS84 bbox via OGC API Features.",
			InputSchema: map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"bbox":     bboxSchemaProp(geodesia.MaxToponymBBoxSpanDeg),
					"lat":      map[string]any{"type": "number", "minimum": geodesia.SpainMinLat, "maximum": geodesia.SpainMaxLat, "description": "WGS84 latitude in Spain [26.0, 45.5]. Must be paired with lon."},
					"lon":      map[string]any{"type": "number", "minimum": geodesia.SpainMinLon, "maximum": geodesia.SpainMaxLon, "description": "WGS84 longitude in Spain [-20.0, 6.0]. Must be paired with lat."},
					"radius_m": map[string]any{"type": "number", "minimum": geodesia.MinToponymRadiusM, "maximum": geodesia.MaxToponymRadiusM, "description": "Search radius in meters around lat/lon (10..25000, default 1000)."},
					"limit":    map[string]any{"type": "integer", "minimum": geodesia.MinLimit, "maximum": geodesia.MaxLimit, "description": "Maximum toponyms to return (1..200, default 20)."},
					"offset":   map[string]any{"type": "integer", "minimum": 0, "maximum": geodesia.MaxOffset, "description": "Pagination offset (0..100000)."},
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
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || trimmed[0] != '"' {
		return "", fmt.Errorf("argument %q must be a string", name)
	}
	if geodesia.HasUnpairedSurrogateEscape(trimmed) {
		return "", fmt.Errorf("argument %q contains an unpaired UTF-16 surrogate escape", name)
	}
	var s string
	if err := json.Unmarshal(trimmed, &s); err != nil {
		return "", fmt.Errorf("argument %q must be a string", name)
	}
	return s, nil
}

func decodeBool(raw json.RawMessage, name string) (bool, error) {
	trimmed := trimJSONWhitespace(raw)
	if bytes.Equal(trimmed, []byte("true")) {
		return true, nil
	}
	if bytes.Equal(trimmed, []byte("false")) {
		return false, nil
	}
	return false, fmt.Errorf("argument %q must be a boolean", name)
}

func decodeIntRange(raw json.RawMessage, name string, minVal, maxVal int) (int, error) {
	trimmed := trimJSONWhitespace(raw)
	n, err := geodesia.ParseExactJSONInt64(trimmed)
	if err != nil {
		return 0, fmt.Errorf("argument %q must be an integer", name)
	}
	if n < int64(minVal) || n > int64(maxVal) {
		return 0, fmt.Errorf("argument %q must be an integer between %d and %d", name, minVal, maxVal)
	}
	return int(n), nil
}

func decodeFloat(raw json.RawMessage, name string) (float64, error) {
	trimmed := trimJSONWhitespace(raw)
	v, err := geodesia.ParseExactJSONFloat64(trimmed)
	if err != nil {
		return 0, fmt.Errorf("argument %q must be a finite number: %s", name, err.Error())
	}
	return v, nil
}

func decodeBBoxArg(raw json.RawMessage, maxSpanDeg float64) (*geodesia.BBox, error) {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || trimmed[0] != '[' {
		return nil, errors.New("argument \"bbox\" must be a 4-number array [minLon, minLat, maxLon, maxLat]")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	tok, err := dec.Token()
	if err != nil {
		return nil, errors.New("argument \"bbox\" must be a 4-number array [minLon, minLat, maxLon, maxLat]")
	}
	if d, ok := tok.(json.Delim); !ok || d != '[' {
		return nil, errors.New("argument \"bbox\" must be a 4-number array [minLon, minLat, maxLon, maxLat]")
	}
	var parts [4][]byte
	count := 0
	for dec.More() {
		if count >= 4 {
			return nil, errors.New("argument \"bbox\" must contain exactly 4 numbers [minLon, minLat, maxLon, maxLat]")
		}
		var elem json.RawMessage
		if err := dec.Decode(&elem); err != nil {
			return nil, errors.New("argument \"bbox\" must be a 4-number array [minLon, minLat, maxLon, maxLat]")
		}
		parts[count] = trimJSONWhitespace(elem)
		count++
	}
	endTok, err := dec.Token()
	if err != nil {
		return nil, errors.New("argument \"bbox\" must be a 4-number array [minLon, minLat, maxLon, maxLat]")
	}
	if d, ok := endTok.(json.Delim); !ok || d != ']' {
		return nil, errors.New("argument \"bbox\" must be a 4-number array [minLon, minLat, maxLon, maxLat]")
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return nil, errors.New("argument \"bbox\" had unexpected trailing tokens")
	}
	if count != 4 {
		return nil, errors.New("argument \"bbox\" must contain exactly 4 numbers [minLon, minLat, maxLon, maxLat]")
	}
	b, err := geodesia.ParseBBoxDecimals(parts, maxSpanDeg)
	if err != nil {
		return nil, err
	}
	return &b, nil
}

func decodeStationSpatialArgs(fields map[string]json.RawMessage, allowProvince bool) (geodesia.StationQuery, error) {
	var q geodesia.StationQuery
	if r, ok := fields["id"]; ok {
		s, err := decodeString(r, "id")
		if err != nil {
			return q, err
		}
		q.ID = s
	}
	if r, ok := fields["bbox"]; ok {
		b, err := decodeBBoxArg(r, geodesia.MaxStationBBoxSpanDeg)
		if err != nil {
			return q, err
		}
		q.BBox = b
	}
	latRaw, hasLat := fields["lat"]
	lonRaw, hasLon := fields["lon"]
	if hasLat && hasLon {
		lat, lon, err := geodesia.ValidateSpainCoordDecimals(trimJSONWhitespace(latRaw), trimJSONWhitespace(lonRaw))
		if err != nil {
			return q, err
		}
		q.Lat = &lat
		q.Lon = &lon
	} else {
		if hasLat {
			v, err := decodeFloat(latRaw, "lat")
			if err != nil {
				return q, err
			}
			q.Lat = &v
		}
		if hasLon {
			v, err := decodeFloat(lonRaw, "lon")
			if err != nil {
				return q, err
			}
			q.Lon = &v
		}
	}
	if r, ok := fields["radius_km"]; ok {
		v, err := geodesia.ValidateStationRadiusKMDecimal(trimJSONWhitespace(r))
		if err != nil {
			return q, err
		}
		q.RadiusKM = &v
	}
	if allowProvince {
		if r, ok := fields["province"]; ok {
			s, err := decodeString(r, "province")
			if err != nil {
				return q, err
			}
			q.Province = s
		}
	}
	if r, ok := fields["limit"]; ok {
		v, err := decodeIntRange(r, "limit", geodesia.MinLimit, geodesia.MaxLimit)
		if err != nil {
			return q, err
		}
		q.Limit = v
	}
	if r, ok := fields["offset"]; ok {
		v, err := decodeIntRange(r, "offset", 0, geodesia.MaxOffset)
		if err != nil {
			return q, err
		}
		q.Offset = v
	}
	if r, ok := fields["skip_geometry"]; ok {
		v, err := decodeBool(r, "skip_geometry")
		if err != nil {
			return q, err
		}
		q.SkipGeometry = v
	}
	return q, nil
}

func invalidParamsError(id json.RawMessage, msg string) rpcResponse {
	return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid arguments: " + msg}}
}

func toolJSONResponse(id json.RawMessage, payload any, isError bool) rpcResponse {
	return toolJSONResponseBudget(id, payload, isError, defaultMaxToolResponseBytes)
}

func toolJSONResponseBudget(id json.RawMessage, payload any, isError bool, maxBytes int) rpcResponse {
	b, err := json.Marshal(payload)
	if err != nil {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32603, Message: "failed to encode tool response"}}
	}
	resp := rpcResponse{
		JSONRPC: "2.0",
		ID:      id,
		Result: toolCallResult{
			Content: []toolContent{{Type: "text", Text: string(b)}},
			IsError: isError,
		},
	}
	if !isError && maxBytes > 0 {
		if envBytes, merr := json.Marshal(resp); merr == nil {
			escapedLen := len(geodesia.EscapeJSONDisplayControls(envBytes))
			if escapedLen > maxBytes {
				errPayload, _ := json.Marshal(map[string]any{
					"error": map[string]any{
						"code":    "response_too_large",
						"message": fmt.Sprintf("tool response exceeded the %d-byte MCP output budget; narrow the bbox or reduce limit", maxBytes),
					},
				})
				return rpcResponse{
					JSONRPC: "2.0",
					ID:      id,
					Result: toolCallResult{
						Content: []toolContent{{Type: "text", Text: string(errPayload)}},
						IsError: true,
					},
				}
			}
		}
	}
	return resp
}

func mapDomainError(id json.RawMessage, err error) rpcResponse {
	var valErr *geodesia.ValidationError
	if errors.As(err, &valErr) {
		return invalidParamsError(id, valErr.Message)
	}
	var nfErr *geodesia.NotFoundError
	if errors.As(err, &nfErr) {
		return toolJSONResponse(id, map[string]any{
			"error": map[string]any{
				"code":    "not_found",
				"message": nfErr.Message,
			},
		}, true)
	}
	var upErr *geodesia.UpstreamError
	if errors.As(err, &upErr) {
		code := "upstream_error"
		if upErr.Blocked {
			code = "rate_limited"
		}
		errObj := map[string]any{
			"code":    code,
			"message": upErr.Error(),
		}
		if upErr.StatusCode > 0 {
			errObj["status_code"] = upErr.StatusCode
		}
		if upErr.RetryAfter != "" {
			errObj["retry_after"] = upErr.RetryAfter
		}
		return toolJSONResponse(id, map[string]any{
			"error": errObj,
		}, true)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return toolJSONResponse(id, map[string]any{
			"error": map[string]any{
				"code":    "timeout",
				"message": "request timed out",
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

func handleToolCall(ctx context.Context, client *geodesia.Client, id json.RawMessage, rawParams json.RawMessage, maxResponseBytes int) rpcResponse {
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
	if !okName {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid tools/call params: name must be a non-empty string"}}
	}
	toolName, err := decodeString(rawName, "name")
	if err != nil || strings.TrimSpace(toolName) == "" {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid tools/call params: name must be a non-empty string"}}
	}
	rawArgs := topFields["arguments"]

	switch toolName {
	case "ign_list_networks":
		if _, err := parseStrictArgs(rawArgs, map[string]bool{}); err != nil {
			return invalidParamsError(id, err.Error())
		}
		res, err := client.Networks(ctx)
		if err != nil {
			return mapDomainError(id, err)
		}
		return toolJSONResponseBudget(id, res, false, maxResponseBytes)

	case "ign_geodetic_stations":
		allowed := map[string]bool{
			"network": true, "id": true, "bbox": true, "lat": true, "lon": true,
			"radius_km": true, "province": true, "limit": true, "offset": true, "skip_geometry": true,
		}
		fields, err := parseStrictArgs(rawArgs, allowed)
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		rawNet, okNet := fields["network"]
		if !okNet {
			return invalidParamsError(id, "network is required")
		}
		network, err := decodeString(rawNet, "network")
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		if !mcpAllowedNetworks[network] {
			return invalidParamsError(id, fmt.Sprintf("network must be one of %s", strings.Join(geodesia.GeodeticNetworks, ", ")))
		}
		q, err := decodeStationSpatialArgs(fields, true)
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		q.Network = network
		if _, _, _, _, _, err := geodesia.ValidateStationQuery(q, true); err != nil {
			return mapDomainError(id, err)
		}
		res, err := client.Stations(ctx, q, true)
		if err != nil {
			return mapDomainError(id, err)
		}
		return toolJSONResponseBudget(id, res, false, maxResponseBytes)

	case "ign_tide_gauges":
		allowed := map[string]bool{
			"id": true, "bbox": true, "lat": true, "lon": true,
			"radius_km": true, "limit": true, "offset": true, "skip_geometry": true,
		}
		fields, err := parseStrictArgs(rawArgs, allowed)
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		q, err := decodeStationSpatialArgs(fields, false)
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		q.Network = geodesia.CollectionMareografos
		if _, _, _, _, _, err := geodesia.ValidateStationQuery(q, true); err != nil {
			return mapDomainError(id, err)
		}
		res, err := client.TideGauges(ctx, geodesia.TideGaugeQuery{
			ID:           q.ID,
			BBox:         q.BBox,
			Lat:          q.Lat,
			Lon:          q.Lon,
			RadiusKM:     q.RadiusKM,
			Limit:        q.Limit,
			Offset:       q.Offset,
			SkipGeometry: q.SkipGeometry,
		})
		if err != nil {
			return mapDomainError(id, err)
		}
		return toolJSONResponseBudget(id, res, false, maxResponseBytes)

	case "ign_search_toponyms":
		allowed := map[string]bool{
			"query": true, "province": true, "page": true, "limit": true,
		}
		fields, err := parseStrictArgs(rawArgs, allowed)
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		rawQ, okQ := fields["query"]
		if !okQ {
			return invalidParamsError(id, "query is required")
		}
		queryStr, err := decodeString(rawQ, "query")
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		q := geodesia.ToponymSearchQuery{Query: queryStr}
		if r, ok := fields["province"]; ok {
			s, err := decodeString(r, "province")
			if err != nil {
				return invalidParamsError(id, err.Error())
			}
			q.Province = s
		}
		if r, ok := fields["page"]; ok {
			v, err := decodeIntRange(r, "page", geodesia.MinPage, geodesia.MaxPage)
			if err != nil {
				return invalidParamsError(id, err.Error())
			}
			q.Page = v
		}
		if r, ok := fields["limit"]; ok {
			v, err := decodeIntRange(r, "limit", geodesia.MinLimit, geodesia.MaxLimit)
			if err != nil {
				return invalidParamsError(id, err.Error())
			}
			q.Limit = v
		}
		if _, _, _, _, _, _, err := geodesia.ValidateToponymSearchQuery(q); err != nil {
			return mapDomainError(id, err)
		}
		res, err := client.SearchToponyms(ctx, q)
		if err != nil {
			return mapDomainError(id, err)
		}
		return toolJSONResponseBudget(id, res, false, maxResponseBytes)

	case "ign_nearby_toponyms":
		allowed := map[string]bool{
			"bbox": true, "lat": true, "lon": true, "radius_m": true, "limit": true, "offset": true,
		}
		fields, err := parseStrictArgs(rawArgs, allowed)
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		var q geodesia.NearbyToponymsQuery
		if r, ok := fields["bbox"]; ok {
			b, err := decodeBBoxArg(r, geodesia.MaxToponymBBoxSpanDeg)
			if err != nil {
				return invalidParamsError(id, err.Error())
			}
			q.BBox = b
		}
		latRaw, hasLat := fields["lat"]
		lonRaw, hasLon := fields["lon"]
		if hasLat && hasLon {
			lat, lon, err := geodesia.ValidateSpainCoordDecimals(trimJSONWhitespace(latRaw), trimJSONWhitespace(lonRaw))
			if err != nil {
				return invalidParamsError(id, err.Error())
			}
			q.Lat = &lat
			q.Lon = &lon
		} else {
			if hasLat {
				v, err := decodeFloat(latRaw, "lat")
				if err != nil {
					return invalidParamsError(id, err.Error())
				}
				q.Lat = &v
			}
			if hasLon {
				v, err := decodeFloat(lonRaw, "lon")
				if err != nil {
					return invalidParamsError(id, err.Error())
				}
				q.Lon = &v
			}
		}
		if r, ok := fields["radius_m"]; ok {
			v, err := geodesia.ValidateToponymRadiusMDecimal(trimJSONWhitespace(r))
			if err != nil {
				return invalidParamsError(id, err.Error())
			}
			q.RadiusM = &v
		}
		if r, ok := fields["limit"]; ok {
			v, err := decodeIntRange(r, "limit", geodesia.MinLimit, geodesia.MaxLimit)
			if err != nil {
				return invalidParamsError(id, err.Error())
			}
			q.Limit = v
		}
		if r, ok := fields["offset"]; ok {
			v, err := decodeIntRange(r, "offset", 0, geodesia.MaxOffset)
			if err != nil {
				return invalidParamsError(id, err.Error())
			}
			q.Offset = v
		}
		if _, _, _, _, err := geodesia.ValidateNearbyToponymsQuery(q); err != nil {
			return mapDomainError(id, err)
		}
		res, err := client.NearbyToponyms(ctx, q)
		if err != nil {
			return mapDomainError(id, err)
		}
		return toolJSONResponseBudget(id, res, false, maxResponseBytes)

	default:
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: fmt.Sprintf("unknown tool: %s", toolName)}}
	}
}
