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
	maxFrameBytes               = 2 << 20 // 2 MiB JSON payload per line (excluding trailing LF/CRLF)
	maxRequestIDBytes           = 1024    // 1 KiB max raw JSON request ID size
	maxReflectedDiagLen         = 128     // Max reflected token length in error diagnostics
	maxConcurrentToolCalls      = 4
	maxInflightToolCalls        = 16
	defaultToolTimeout          = 25 * time.Second
	eofDrainTimeout             = 5 * time.Second
	defaultWriteShutdownTimeout = 150 * time.Millisecond
	writerQueueCapacity         = maxInflightToolCalls + 16
	maxActiveIDs                = writerQueueCapacity + maxInflightToolCalls
	defaultMaxToolResponseBytes = 2 << 20 // 2 MiB compact per-frame budget
	defaultMaxQueuedOutputBytes = 8 << 20 // 8 MiB aggregate queued output byte budget
	maxJSONValidationDepth      = 64
	maxMCPJSONTokens            = 65536
	maxMCPObjectKeys            = 512
)

var (
	errFrameBudgetExceeded = errors.New("serialized frame exceeded byte budget")

	mcpEnvelopeReservedKeys = map[string]bool{
		"jsonrpc": true,
		"id":      true,
		"method":  true,
		"params":  true,
		"result":  true,
		"error":   true,
	}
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
	isTool         bool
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
	if len(f.payload) > q.maxBytes {
		return errors.New("outbound frame exceeds aggregate queue byte budget")
	}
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
		if len(q.frames) < q.maxCount && q.bytes+len(f.payload) <= q.maxBytes {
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

	frameLimit := opts.maxToolResponseBytes
	if opts.maxQueuedOutputBytes > 0 && opts.maxQueuedOutputBytes < frameLimit {
		frameLimit = opts.maxQueuedOutputBytes
	}

	sendFrame := func(resp rpcResponse, onDone func()) error {
		if err := getWriteErr(); err != nil {
			return err
		}
		payload, err := encodeBoundedResponseLine(resp, frameLimit)
		if err != nil {
			return err
		}
		err = outQ.push(sessionCtx, opts.eofDrainTimeout, outboundFrame{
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
	inflightToolCount := 0
	var tokenSeq atomic.Uint64
	var eofExpired atomic.Bool
	sem := make(chan struct{}, maxConcurrentToolCalls)
	var wg sync.WaitGroup
	initialized := false

	waitWorkers := func(drain time.Duration) bool {
		done := make(chan struct{})
		go func() {
			wg.Wait()
			close(done)
		}()
		if drain <= 0 {
			sessionCancel()
			<-done
			return false
		}
		timer := time.NewTimer(drain)
		defer timer.Stop()
		select {
		case <-done:
			return false
		case <-ctx.Done():
			sessionCancel()
			<-done
			return false
		case <-timer.C:
			// EOF drain timer expired with active tool workers still running.
			// Cancel only active non-client-canceled tool contexts first so workers can emit
			// correlated timeout responses before closing the outbound queue.
			eofExpired.Store(true)
			inflightMu.Lock()
			hasIncomplete := false
			for _, entry := range inflight {
				if entry.isTool && entry.cancel != nil {
					if entry.clientCanceled == nil || !entry.clientCanceled.Load() {
						hasIncomplete = true
					}
					entry.cancel()
				}
			}
			inflightMu.Unlock()

			grace := opts.writeShutdownTimeout
			if grace < 250*time.Millisecond {
				grace = 250 * time.Millisecond
			}
			graceTimer := time.NewTimer(grace)
			defer graceTimer.Stop()
			select {
			case <-done:
			case <-graceTimer.C:
				sessionCancel()
				<-done
			}
			return hasIncomplete
		}
	}

	shutdown := func(eofDrain time.Duration) error {
		incompleteDrain := waitWorkers(eofDrain)
		outQ.close()

		if eofDrain > 0 && ctx.Err() == nil && getWriteErr() == nil {
			flushTimer := time.NewTimer(eofDrain)
			defer flushTimer.Stop()
			select {
			case <-writerDone:
				if werr := getWriteErr(); werr != nil {
					return werr
				}
				if incompleteDrain {
					return errors.New("stdin EOF drain timed out with incomplete in-flight tool calls")
				}
				return nil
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
		if werr := getWriteErr(); werr != nil {
			return werr
		}
		if incompleteDrain && ctx.Err() == nil {
			return errors.New("stdin EOF drain timed out with incomplete in-flight tool calls")
		}
		return nil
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
			if mcpEnvelopeReservedKeys[k] {
				continue
			}
			for reserved := range mcpEnvelopeReservedKeys {
				if strings.EqualFold(k, reserved) {
					extErr = fmt.Errorf("ambiguous case-variant alias for reserved JSON-RPC field %q", reserved)
					break
				}
			}
			if extErr != nil {
				break
			}
			if err := validateJSONStreaming(sessionCtx, v, maxJSONValidationDepth-1); err != nil {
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
					if err := validateJSONStreaming(sessionCtx, p, maxJSONValidationDepth-1); err == nil {
						if key, ok := parseCancelledNotificationParams(p); ok {
							inflightMu.Lock()
							if entry, exists := inflight[key]; exists && entry.isTool && entry.cancel != nil {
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
			if err := send(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: id must be a bounded string or integer"}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}

		// Reserve active request ID across ALL request kinds (synchronous and tool calls)
		// through write completion or abort. Collisions reject with id:null and zero I/O.
		tok := tokenSeq.Add(1)
		inflightMu.Lock()
		if _, dup := inflight[idKey]; dup {
			inflightMu.Unlock()
			if err := send(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: duplicate active request id"}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}
		if len(inflight) >= maxActiveIDs {
			inflightMu.Unlock()
			if err := send(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32000, Message: "server busy: too many active requests"}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}
		inflight[idKey] = inflightEntry{token: tok}
		inflightMu.Unlock()

		var releaseOnce sync.Once
		releaseID := func() {
			releaseOnce.Do(func() {
				inflightMu.Lock()
				if cur, exists := inflight[idKey]; exists && cur.token == tok {
					if cur.isTool && inflightToolCount > 0 {
						inflightToolCount--
					}
					delete(inflight, idKey)
				}
				inflightMu.Unlock()
			})
		}
		sendReserved := func(resp rpcResponse) error {
			err := sendFrame(resp, releaseID)
			if err != nil {
				releaseID()
			}
			return err
		}

		params, hasParams := raw["params"]
		if hasParams {
			if err := validateJSONStreaming(sessionCtx, params, maxJSONValidationDepth-1); err != nil {
				if sessionCtx.Err() != nil {
					releaseID()
					return shutdown(0)
				}
				if serr := sendReserved(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32602, Message: "invalid params: " + err.Error()}}); serr != nil {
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
				if err := sendReserved(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32600, Message: "invalid request: server already initialized"}}); err != nil {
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
			if err := sendReserved(resp); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}

		case "ping":
			if hasParams {
				if err := validateEmptyObjectParams(params); err != nil {
					if serr := sendReserved(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32602, Message: "invalid ping params: " + err.Error()}}); serr != nil {
						if werr := shutdown(0); werr != nil {
							return werr
						}
						return serr
					}
					continue
				}
			}
			if err := sendReserved(rpcResponse{JSONRPC: "2.0", ID: idRaw, Result: map[string]any{}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}

		case "tools/list":
			if !initialized {
				if err := sendReserved(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32600, Message: "invalid request: server not initialized"}}); err != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return err
				}
				continue
			}
			if hasParams {
				if err := validateToolsListParams(params); err != nil {
					if serr := sendReserved(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32602, Message: "invalid tools/list params: " + err.Error()}}); serr != nil {
						if werr := shutdown(0); werr != nil {
							return werr
						}
						return serr
					}
					continue
				}
			}
			if err := sendReserved(rpcResponse{JSONRPC: "2.0", ID: idRaw, Result: map[string]any{"tools": listTools()}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}

		case "tools/call":
			if !initialized {
				if err := sendReserved(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32600, Message: "invalid request: server not initialized"}}); err != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return err
				}
				continue
			}
			if !hasParams {
				if err := sendReserved(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32602, Message: "invalid tools/call params: missing params"}}); err != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return err
				}
				continue
			}

			reqCtx, cancel := context.WithTimeout(sessionCtx, opts.toolTimeout)
			clientCanceled := &atomic.Bool{}

			inflightMu.Lock()
			if inflightToolCount >= maxInflightToolCalls {
				inflightMu.Unlock()
				cancel()
				if err := sendReserved(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32000, Message: "server busy: too many concurrent tool calls"}}); err != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return err
				}
				continue
			}
			inflightToolCount++
			inflight[idKey] = inflightEntry{token: tok, isTool: true, cancel: cancel, clientCanceled: clientCanceled}
			inflightMu.Unlock()

			idCopy := append(json.RawMessage(nil), idRaw...)
			paramsCopy := append(json.RawMessage(nil), params...)

			wg.Add(1)
			go func() {
				defer wg.Done()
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
					if !clientCanceled.Load() && ctx.Err() == nil && sessionCtx.Err() == nil {
						if eofExpired.Load() {
							resp := toolJSONResponseBudget(idCopy, map[string]any{
								"error": map[string]any{
									"code":    "timeout",
									"message": "tool call aborted: stdin EOF drain timeout exceeded",
								},
							}, true, frameLimit)
							if err := sendFrame(resp, releaseID); err == nil {
								enqueued = true
							}
						} else if errors.Is(reqCtx.Err(), context.DeadlineExceeded) {
							resp := toolJSONResponseBudget(idCopy, map[string]any{
								"error": map[string]any{
									"code":    "timeout",
									"message": "tool call timed out waiting for execution slot",
								},
							}, true, frameLimit)
							if err := sendFrame(resp, releaseID); err == nil {
								enqueued = true
							}
						}
					}
					return
				}

				resp := handleToolCall(reqCtx, client, idCopy, paramsCopy, frameLimit)
				if clientCanceled.Load() || sessionCtx.Err() != nil {
					return
				}
				if eofExpired.Load() && ctx.Err() == nil {
					timeoutResp := toolJSONResponseBudget(idCopy, map[string]any{
						"error": map[string]any{
							"code":    "timeout",
							"message": "tool call aborted: stdin EOF drain timeout exceeded",
						},
					}, true, frameLimit)
					if err := sendFrame(timeoutResp, releaseID); err == nil {
						enqueued = true
					}
					return
				}
				if errors.Is(reqCtx.Err(), context.DeadlineExceeded) {
					timeoutResp := toolJSONResponseBudget(idCopy, map[string]any{
						"error": map[string]any{
							"code":    "timeout",
							"message": "tool call timed out",
						},
					}, true, frameLimit)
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
			if err := sendReserved(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32601, Message: fmt.Sprintf("method not found: %s", truncateDiagnostic(method, maxReflectedDiagLen))}}); err != nil {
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

func truncateDiagnostic(s string, maxRunes int) string {
	r := []rune(s)
	if len(r) <= maxRunes {
		return s
	}
	if maxRunes <= 3 {
		return string(r[:maxRunes])
	}
	return string(r[:maxRunes-3]) + "..."
}

func shouldEscapeMCPDisplayRune(r rune) bool {
	return r == 0x7f ||
		(r >= 0x80 && r <= 0x9f) ||
		r == 0x061c ||
		r == 0x200e || r == 0x200f ||
		(r >= 0x202a && r <= 0x202e) ||
		(r >= 0x2066 && r <= 0x2069) ||
		r == 0x2028 || r == 0x2029
}

// boundedEscapedJSONWriter streams JSON bytes while escaping display controls on the fly
// and aborting immediately if the escaped output would exceed maxBytes (avoiding oversized copies).
type boundedEscapedJSONWriter struct {
	buf      bytes.Buffer
	maxBytes int
	pending  [utf8.UTFMax]byte
	pendLen  int
}

func (w *boundedEscapedJSONWriter) writeEscapedRune(r rune, raw []byte) error {
	if shouldEscapeMCPDisplayRune(r) {
		if w.maxBytes > 0 && w.buf.Len()+6 > w.maxBytes {
			return errFrameBudgetExceeded
		}
		var esc [6]byte
		esc[0] = '\\'
		esc[1] = 'u'
		const hex = "0123456789abcdef"
		esc[2] = hex[(r>>12)&0xf]
		esc[3] = hex[(r>>8)&0xf]
		esc[4] = hex[(r>>4)&0xf]
		esc[5] = hex[r&0xf]
		w.buf.Write(esc[:])
		return nil
	}
	if w.maxBytes > 0 && w.buf.Len()+len(raw) > w.maxBytes {
		return errFrameBudgetExceeded
	}
	w.buf.Write(raw)
	return nil
}

func (w *boundedEscapedJSONWriter) Write(p []byte) (int, error) {
	in := p
	if w.pendLen > 0 {
		combined := make([]byte, w.pendLen+len(p))
		copy(combined, w.pending[:w.pendLen])
		copy(combined[w.pendLen:], p)
		w.pendLen = 0
		in = combined
	}
	for len(in) > 0 {
		if in[0] < utf8.RuneSelf {
			if err := w.writeEscapedRune(rune(in[0]), in[:1]); err != nil {
				return 0, err
			}
			in = in[1:]
			continue
		}
		if !utf8.FullRune(in) && len(in) < utf8.UTFMax {
			w.pendLen = copy(w.pending[:], in)
			break
		}
		r, size := utf8.DecodeRune(in)
		if err := w.writeEscapedRune(r, in[:size]); err != nil {
			return 0, err
		}
		in = in[size:]
	}
	return len(p), nil
}

func (w *boundedEscapedJSONWriter) flush() error {
	if w.pendLen > 0 {
		rem := w.pending[:w.pendLen]
		w.pendLen = 0
		if w.maxBytes > 0 && w.buf.Len()+len(rem) > w.maxBytes {
			return errFrameBudgetExceeded
		}
		w.buf.Write(rem)
	}
	return nil
}

func encodeBoundedJSON(v any, maxBytes int) ([]byte, error) {
	w := &boundedEscapedJSONWriter{maxBytes: maxBytes}
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	if err := w.flush(); err != nil {
		return nil, err
	}
	return w.buf.Bytes(), nil
}

// encodeBoundedResponseLine encodes a single NDJSON MCP frame within maxBytes (including trailing LF)
// and guarantees a valid fallback frame whenever any response kind exceeds maxBytes.
func encodeBoundedResponseLine(resp rpcResponse, maxBytes int) ([]byte, error) {
	payload, err := encodeBoundedJSON(resp, maxBytes)
	if err == nil {
		return payload, nil
	}
	if !errors.Is(err, errFrameBudgetExceeded) {
		return nil, err
	}
	// First fallback: compact RPC error preserving request ID.
	if len(resp.ID) > 0 && !bytes.Equal(trimJSONWhitespace(resp.ID), []byte("null")) {
		fb := rpcResponse{
			JSONRPC: "2.0",
			ID:      resp.ID,
			Error:   &rpcError{Code: -32603, Message: "response exceeded output budget"},
		}
		if p, ferr := encodeBoundedJSON(fb, maxBytes); ferr == nil {
			return p, nil
		}
	}
	// Final guaranteed-small fallback when even the echoed ID cannot fit.
	minFB := rpcResponse{
		JSONRPC: "2.0",
		ID:      json.RawMessage("null"),
		Error:   &rpcError{Code: -32603, Message: "response exceeded output budget"},
	}
	return encodeBoundedJSON(minFB, maxBytes)
}

func canonicalRequestID(raw json.RawMessage) (string, bool) {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || len(trimmed) > maxRequestIDBytes || bytes.Equal(trimmed, []byte("null")) {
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
		if len(s) > maxRequestIDBytes {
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
			return nil, fmt.Errorf("duplicate key %q", truncateDiagnostic(key, 64))
		}
		if len(fields) >= maxMCPObjectKeys {
			return nil, errors.New("JSON object key count exceeded safety limit")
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
		if tokensSeen > maxMCPJSONTokens {
			return errors.New("JSON token budget exceeded")
		}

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
					return fmt.Errorf("duplicate key %q", truncateDiagnostic(key, 64))
				}
				if len(top.seenKeys) >= maxMCPObjectKeys {
					return errors.New("JSON object key count exceeded safety limit")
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
			Description: "Query Spain IGN geodetic stations, vertices, benchmarks, or tide gauges by exact id, spatial bbox, lat+lon+radius_km (spherical Haversine distance sorted over bounded candidate pages before slicing limit), or bounded page (limit 1..200).",
			InputSchema: map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"required":             []string{"network"},
				"properties": map[string]any{
					"network":       map[string]any{"type": "string", "enum": geodesia.GeodeticNetworks, "description": "Target IGN geodetic collection."},
					"id":            map[string]any{"type": "string", "description": "Exact station/vertex/benchmark ID (e.g. ACOR, 55901, 12). Mutually exclusive with spatial/province/offset."},
					"bbox":          bboxSchemaProp(geodesia.MaxStationBBoxSpanDeg),
					"lat":           map[string]any{"type": "number", "minimum": geodesia.SpainMinLat, "maximum": geodesia.SpainMaxLat, "description": "CRS84/WGS84 latitude in Spain [26.0, 45.5]. Must be paired with lon."},
					"lon":           map[string]any{"type": "number", "minimum": geodesia.SpainMinLon, "maximum": geodesia.SpainMaxLon, "description": "CRS84/WGS84 longitude in Spain [-20.0, 6.0]. Must be paired with lat."},
					"radius_km":     map[string]any{"type": "number", "minimum": geodesia.MinStationRadiusKM, "maximum": geodesia.MaxStationRadiusKM, "description": "Search radius in kilometers around lat/lon (0.1..250, default 25; 100 for red_mareografos; effective max depends on latitude due to 5.0° bbox span ceiling and clips at Spain/FIR edges)."},
					"province":      map[string]any{"type": "string", "description": "Optional client-side accent-insensitive province filter (not supported on red_mareografos)."},
					"limit":         map[string]any{"type": "integer", "minimum": geodesia.MinLimit, "maximum": geodesia.MaxLimit, "description": "Maximum items to return (1..200, default 50; 20 for red_mareografos)."},
					"offset":        map[string]any{"type": "integer", "minimum": 0, "maximum": geodesia.MaxOffset, "description": "Pagination offset (0..100000)."},
					"skip_geometry": map[string]any{"type": "boolean", "description": "Pass skipGeometry=true upstream (falls back to untransformed native property coordinates)."},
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
					"id":            map[string]any{"type": "string", "description": "Exact tide gauge ID (e.g. ACOR1, ALAC1). Mutually exclusive with spatial/offset."},
					"bbox":          bboxSchemaProp(geodesia.MaxStationBBoxSpanDeg),
					"lat":           map[string]any{"type": "number", "minimum": geodesia.SpainMinLat, "maximum": geodesia.SpainMaxLat, "description": "CRS84/WGS84 latitude in Spain [26.0, 45.5]."},
					"lon":           map[string]any{"type": "number", "minimum": geodesia.SpainMinLon, "maximum": geodesia.SpainMaxLon, "description": "CRS84/WGS84 longitude in Spain [-20.0, 6.0]."},
					"radius_km":     map[string]any{"type": "number", "minimum": geodesia.MinStationRadiusKM, "maximum": geodesia.MaxStationRadiusKM, "description": "Search radius in kilometers (0.1..250, default 100; effective max depends on latitude due to 5.0° bbox span ceiling and clips at Spain/FIR edges)."},
					"limit":         map[string]any{"type": "integer", "minimum": geodesia.MinLimit, "maximum": geodesia.MaxLimit, "description": "Maximum tide gauges to return (1..200, default 20)."},
					"offset":        map[string]any{"type": "integer", "minimum": 0, "maximum": geodesia.MaxOffset, "description": "Pagination offset (0..100000)."},
					"skip_geometry": map[string]any{"type": "boolean", "description": "Pass skipGeometry=true upstream (falls back to untransformed native property coordinates)."},
				},
			},
			Annotations: ro,
		},
		{
			Name:        "ign_search_toponyms",
			Description: "Search Spain's NGBE geographic place names (1.19M toponyms) by text via the official IGN NGBE viewer endpoint (POST https://visualizadores.ign.es/api/NGBE) with strict safe literal escaping and continuous logical pagination across 800-row upstream viewer pages.",
			InputSchema: map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"required":             []string{"query"},
				"properties": map[string]any{
					"query":    map[string]any{"type": "string", "minLength": 1, "maxLength": geodesia.MaxQueryRunes, "description": "Place-name search text (e.g. 'Cabo Ortegal', 'Sierra Nevada')."},
					"province": map[string]any{"type": "string", "description": "Optional client-side accent-insensitive province filter."},
					"page":     map[string]any{"type": "integer", "minimum": geodesia.MinPage, "maximum": geodesia.MaxPage, "description": "Logical result page (1..1000, default 1; paginates continuously across 800-row upstream viewer pages)."},
					"limit":    map[string]any{"type": "integer", "minimum": geodesia.MinLimit, "maximum": geodesia.MaxLimit, "description": "Maximum toponyms per logical page (1..200, default 20)."},
				},
			},
			Annotations: ro,
		},
		{
			Name:        "ign_nearby_toponyms",
			Description: "Find NGBE geographic place names (namedplace) near a coordinate (lat+lon+radius_m, sorted by spherical Haversine distance over bounded candidate pages before slicing limit) or within a bounded CRS84 bbox via OGC API Features.",
			InputSchema: map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"bbox":     bboxSchemaProp(geodesia.MaxToponymBBoxSpanDeg),
					"lat":      map[string]any{"type": "number", "minimum": geodesia.SpainMinLat, "maximum": geodesia.SpainMaxLat, "description": "CRS84/WGS84 latitude in Spain [26.0, 45.5]. Must be paired with lon."},
					"lon":      map[string]any{"type": "number", "minimum": geodesia.SpainMinLon, "maximum": geodesia.SpainMaxLon, "description": "CRS84/WGS84 longitude in Spain [-20.0, 6.0]. Must be paired with lat."},
					"radius_m": map[string]any{"type": "number", "minimum": geodesia.MinToponymRadiusM, "maximum": geodesia.MaxToponymRadiusM, "description": "Search radius in meters around lat/lon (10..25000, default 1000; effective max depends on latitude due to 0.5° bbox span ceiling and clips at Spain/FIR edges)."},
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
			return nil, fmt.Errorf("unknown argument %q", truncateDiagnostic(k, 64))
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
		q.HasID = true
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
			q.HasProvince = true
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
		q.HasOffset = true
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
	return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid arguments: " + truncateDiagnostic(msg, 256)}}
}

func toolJSONResponseBudget(id json.RawMessage, payload any, isError bool, maxBytes int) rpcResponse {
	// Stream inner JSON with a hard cap equal to maxBytes so oversized or escape-heavy
	// payloads abort immediately without allocating multi-megabyte intermediate copies.
	innerBytes, err := encodeBoundedJSON(payload, maxBytes)
	if err != nil {
		if errors.Is(err, errFrameBudgetExceeded) {
			return oversizedToolFallback(id, maxBytes)
		}
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32603, Message: "failed to encode tool response"}}
	}
	// Trim trailing newline added by json.Encoder.Encode for clean inner JSON text.
	innerBytes = bytes.TrimSuffix(innerBytes, []byte("\n"))
	resp := rpcResponse{
		JSONRPC: "2.0",
		ID:      id,
		Result: toolCallResult{
			Content: []toolContent{{Type: "text", Text: string(innerBytes)}},
			IsError: isError,
		},
	}
	if maxBytes > 0 {
		if _, merr := encodeBoundedJSON(resp, maxBytes); merr != nil {
			return oversizedToolFallback(id, maxBytes)
		}
	}
	return resp
}

func oversizedToolFallback(id json.RawMessage, maxBytes int) rpcResponse {
	errPayload, _ := json.Marshal(map[string]any{
		"error": map[string]any{
			"code":    "response_too_large",
			"message": fmt.Sprintf("tool response exceeded %d-byte MCP budget; narrow bbox or reduce limit", maxBytes),
		},
	})
	resp := rpcResponse{
		JSONRPC: "2.0",
		ID:      id,
		Result: toolCallResult{
			Content: []toolContent{{Type: "text", Text: string(errPayload)}},
			IsError: true,
		},
	}
	if maxBytes > 0 {
		if _, err := encodeBoundedJSON(resp, maxBytes); err != nil {
			// Compact fallback without verbose hint when tight budget cannot hold full tool error.
			shortPayload := `{"error":{"code":"response_too_large"}}`
			shortResp := rpcResponse{
				JSONRPC: "2.0",
				ID:      id,
				Result: toolCallResult{
					Content: []toolContent{{Type: "text", Text: shortPayload}},
					IsError: true,
				},
			}
			if _, serr := encodeBoundedJSON(shortResp, maxBytes); serr == nil {
				return shortResp
			}
			return rpcResponse{
				JSONRPC: "2.0",
				ID:      id,
				Error:   &rpcError{Code: -32603, Message: "response exceeded output budget"},
			}
		}
	}
	return resp
}

func mapDomainError(id json.RawMessage, err error, maxBytes int) rpcResponse {
	var valErr *geodesia.ValidationError
	if errors.As(err, &valErr) {
		return invalidParamsError(id, valErr.Message)
	}
	var nfErr *geodesia.NotFoundError
	if errors.As(err, &nfErr) {
		return toolJSONResponseBudget(id, map[string]any{
			"error": map[string]any{
				"code":    "not_found",
				"message": truncateDiagnostic(nfErr.Message, 256),
			},
		}, true, maxBytes)
	}
	var upErr *geodesia.UpstreamError
	if errors.As(err, &upErr) {
		code := "upstream_error"
		if upErr.Blocked {
			code = "rate_limited"
		}
		errObj := map[string]any{
			"code":    code,
			"message": truncateDiagnostic(upErr.Error(), 256),
		}
		if upErr.StatusCode > 0 {
			errObj["status_code"] = upErr.StatusCode
		}
		if upErr.RetryAfter != "" {
			errObj["retry_after"] = truncateDiagnostic(upErr.RetryAfter, 64)
		}
		return toolJSONResponseBudget(id, map[string]any{
			"error": errObj,
		}, true, maxBytes)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return toolJSONResponseBudget(id, map[string]any{
			"error": map[string]any{
				"code":    "timeout",
				"message": "request timed out",
			},
		}, true, maxBytes)
	}
	return toolJSONResponseBudget(id, map[string]any{
		"error": map[string]any{
			"code":    "internal_error",
			"message": truncateDiagnostic(err.Error(), 256),
		},
	}, true, maxBytes)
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
			return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: fmt.Sprintf("invalid tools/call params: unknown field %q", truncateDiagnostic(k, 64))}}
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
			return mapDomainError(id, err, maxResponseBytes)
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
			return mapDomainError(id, err, maxResponseBytes)
		}
		res, err := client.Stations(ctx, q, true)
		if err != nil {
			return mapDomainError(id, err, maxResponseBytes)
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
			return mapDomainError(id, err, maxResponseBytes)
		}
		res, err := client.TideGauges(ctx, geodesia.TideGaugeQuery{
			ID:           q.ID,
			HasID:        q.HasID,
			BBox:         q.BBox,
			Lat:          q.Lat,
			Lon:          q.Lon,
			RadiusKM:     q.RadiusKM,
			Limit:        q.Limit,
			Offset:       q.Offset,
			HasOffset:    q.HasOffset,
			SkipGeometry: q.SkipGeometry,
		})
		if err != nil {
			return mapDomainError(id, err, maxResponseBytes)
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
			q.HasProvince = true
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
			return mapDomainError(id, err, maxResponseBytes)
		}
		res, err := client.SearchToponyms(ctx, q)
		if err != nil {
			return mapDomainError(id, err, maxResponseBytes)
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
			return mapDomainError(id, err, maxResponseBytes)
		}
		res, err := client.NearbyToponyms(ctx, q)
		if err != nil {
			return mapDomainError(id, err, maxResponseBytes)
		}
		return toolJSONResponseBudget(id, res, false, maxResponseBytes)

	default:
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: fmt.Sprintf("unknown tool: %s", truncateDiagnostic(toolName, maxReflectedDiagLen))}}
	}
}
