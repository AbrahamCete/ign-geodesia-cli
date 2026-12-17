package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AbrahamCete/ign-geodesia-cli/internal/geodesia"
)

// H04: Every outbound MCP frame (plain RPC error, tool error, fallback) must fit strictly within
// both the 2 MiB per-frame budget and aggregate queue budget.
func TestAuditH04OutboundFrameAndQueueCaps(t *testing.T) {
	// 1. Large unknown method with C1 controls (which expand 6x when escaped) must not exceed 2 MiB wire limit.
	c1Method := strings.Repeat("\u0085", 200000)
	req1 := `{"jsonrpc":"2.0","id":1,"method":` + string(mustMarshal(t, c1Method)) + `}` + "\n"

	var out bytes.Buffer
	if err := ServeStdio(context.Background(), geodesia.NewClient(), "0.1.0", strings.NewReader(req1), &out); err != nil {
		t.Fatalf("ServeStdio failed on C1 unknown method: %v", err)
	}
	if out.Len() > defaultMaxToolResponseBytes {
		t.Fatalf("H04: unknown-method error wire frame %d bytes exceeded %d-byte cap", out.Len(), defaultMaxToolResponseBytes)
	}

	// 2. Small request (<150B) triggering a huge upstream tool error must STILL obey frame budget.
	hugeErrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Return a huge mismatched ID (>1 MB) with C1 chars.
		hugeID := strings.Repeat("\u009b", 300000)
		_, _ = w.Write([]byte(`{"type":"Feature","id":` + string(mustMarshal(t, hugeID)) + `,"geometry":{"type":"Point","coordinates":[-8.39,43.36]},"properties":{"nombre":"ACOR"}}`))
	}))
	defer hugeErrSrv.Close()

	input2 := initLine(1) + "\n" + `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"ign_geodetic_stations","arguments":{"network":"red_ergnss","id":"ACOR"}}}` + "\n"
	var out2 bytes.Buffer
	opts := defaultServeOptions()
	opts.maxToolResponseBytes = 4096
	opts.maxQueuedOutputBytes = 8192
	c2 := geodesia.NewClient(geodesia.WithBaseURL(hugeErrSrv.URL), geodesia.WithRetryDelay(0))
	if err := serveStdio(context.Background(), c2, "0.1.0", strings.NewReader(input2), &out2, opts); err != nil {
		t.Fatalf("serveStdio failed: %v", err)
	}
	lines2 := strings.Split(strings.TrimSuffix(out2.String(), "\n"), "\n")
	if len(lines2) != 2 {
		t.Fatalf("expected 2 response lines, got %d", len(lines2))
	}
	if len(lines2[1])+1 > opts.maxToolResponseBytes {
		t.Fatalf("H04: tool error wire line %d bytes exceeded budget %d", len(lines2[1])+1, opts.maxToolResponseBytes)
	}

	// 3. Long request ID (> maxRequestIDBytes) must be rejected cleanly with id:null and stay tiny.
	longID := strings.Repeat("a", 5000)
	req3 := `{"jsonrpc":"2.0","id":"` + longID + `","method":"ping"}` + "\n"
	var out3 bytes.Buffer
	if err := ServeStdio(context.Background(), geodesia.NewClient(), "0.1.0", strings.NewReader(req3), &out3); err != nil {
		t.Fatalf("ServeStdio failed on long ID: %v", err)
	}
	msgs3 := decodeLines(t, out3.String())
	if len(msgs3) != 1 || msgs3[0]["id"] != nil || msgs3[0]["error"] == nil {
		t.Fatalf("H04: expected -32600 with id:null for oversized ID, got %+v", msgs3)
	}

	// 4. Outbound queue must never admit a frame larger than maxBytes, even when empty.
	q := newOutboundQueue(8, 100)
	err := q.push(context.Background(), 50*time.Millisecond, outboundFrame{payload: bytes.Repeat([]byte("x"), 101)})
	if err == nil {
		t.Fatal("H04: empty outboundQueue admitted a frame exceeding maxBytes")
	}
}

// H05: Synchronous requests reserve their ID until stdout write completion; collisions reply with id:null and zero I/O.
func TestAuditH05ActiveIDReservationThroughWriteCompletionAndNullCollisionID(t *testing.T) {
	var hits atomic.Int32
	srv := newMockMCPServer(t, &hits)
	defer srv.Close()

	// Block stdout write on the first frame (ping id=12) until we have sent a second request with id=12!
	firstWriteStarted := make(chan struct{})
	releaseFirstWrite := make(chan struct{})
	var writes atomic.Int32
	var outBuf bytes.Buffer
	blockingOut := &gatedWriter{
		onWrite: func(p []byte) (int, error) {
			if writes.Add(1) == 1 {
				close(firstWriteStarted)
				<-releaseFirstWrite
			}
			return outBuf.Write(p)
		},
	}

	inR, inW := io.Pipe()
	client := geodesia.NewClient(geodesia.WithBaseURL(srv.URL), geodesia.WithRetryDelay(0))
	opts := defaultServeOptions()
	opts.eofDrainTimeout = 2 * time.Second

	errCh := make(chan error, 1)
	go func() {
		errCh <- serveStdio(context.Background(), client, "0.1.0", inR, blockingOut, opts)
	}()

	// Initialize first (let it pass? No, firstWriteStarted fires on very first write! Let's send ping id=12 first.)
	_, _ = io.WriteString(inW, `{"jsonrpc":"2.0","id":12,"method":"ping"}`+"\n")
	<-firstWriteStarted

	// While ping id=12 is STILL blocked in stdout.Write, send a second request reusing id=12!
	_, _ = io.WriteString(inW, `{"jsonrpc":"2.0","id":12,"method":"ping"}`+"\n")
	// Give reader loop a moment to process the collision while write #1 is still blocked.
	time.Sleep(50 * time.Millisecond)

	// Now unblock write #1 and close stdin.
	close(releaseFirstWrite)
	_ = inW.Close()

	if err := <-errCh; err != nil {
		t.Fatalf("serveStdio failed: %v", err)
	}
	if hits.Load() != 0 {
		t.Fatalf("expected 0 HTTP hits, got %d", hits.Load())
	}

	msgs := decodeLines(t, outBuf.String())
	if len(msgs) != 2 {
		t.Fatalf("expected 2 responses (1 success + 1 collision error), got %d: %s", len(msgs), outBuf.String())
	}
	// First response: id=12 success.
	if msgs[0]["id"] != float64(12) || msgs[0]["result"] == nil {
		t.Fatalf("expected ping success with id=12, got %+v", msgs[0])
	}
	// Second response: collision MUST use id:null and -32600!
	if msgs[1]["id"] != nil || msgs[1]["error"] == nil {
		t.Fatalf("H05: expected collision error with id:null, got %+v", msgs[1])
	}
}

type gatedWriter struct {
	onWrite func(p []byte) (int, error)
}

func (g *gatedWriter) Write(p []byte) (int, error) {
	return g.onWrite(p)
}

// M08: Case-variant aliases of JSON-RPC envelope fields (Result, ERROR, ID, Method, Params) rejected before I/O.
func TestAuditM08EnvelopeCaseVariantAliasesRejected(t *testing.T) {
	var hits atomic.Int32
	srv := newMockMCPServer(t, &hits)
	defer srv.Close()

	input := strings.Join([]string{
		initLine(1),
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"ign_list_networks","arguments":{}},"Result":{}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"ign_list_networks","arguments":{}},"ERROR":{}}`,
		`{"jsonrpc":"2.0","id":4,"ID":5,"method":"tools/call","params":{"name":"ign_list_networks","arguments":{}}}`,
	}, "\n") + "\n"

	var out bytes.Buffer
	client := geodesia.NewClient(geodesia.WithBaseURL(srv.URL), geodesia.WithRetryDelay(0))
	if err := ServeStdio(context.Background(), client, "0.1.0", strings.NewReader(input), &out); err != nil {
		t.Fatalf("ServeStdio failed: %v", err)
	}
	if hits.Load() != 0 {
		t.Fatalf("M08: expected 0 HTTP hits for case-variant envelope aliases, got %d", hits.Load())
	}
	msgs := decodeLines(t, out.String())
	if len(msgs) != 4 {
		t.Fatalf("expected 4 responses, got %d", len(msgs))
	}
	for i := 1; i < 4; i++ {
		if msgs[i]["error"] == nil || msgs[i]["id"] != nil {
			t.Fatalf("M08: msg[%d] expected -32600 with id:null, got %+v", i, msgs[i])
		}
	}
}

// M11: Explicitly blank MCP selectors and presence-based mutual exclusions fail with -32602 and zero HTTP.
func TestAuditM11BlankSelectorsAndPresenceExclusivity(t *testing.T) {
	var hits atomic.Int32
	srv := newMockMCPServer(t, &hits)
	defer srv.Close()

	input := strings.Join([]string{
		initLine(1),
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"ign_geodetic_stations","arguments":{"network":"red_ergnss","id":""}}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"ign_geodetic_stations","arguments":{"network":"red_ergnss","id":"   "}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"ign_tide_gauges","arguments":{"id":""}}}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"ign_geodetic_stations","arguments":{"network":"red_ergnss","province":""}}}`,
		`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"ign_geodetic_stations","arguments":{"network":"red_ergnss","province":"   "}}}`,
		`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"ign_search_toponyms","arguments":{"query":"Madrid","province":"   "}}}`,
		`{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"ign_geodetic_stations","arguments":{"network":"red_ergnss","id":"ACOR","province":"\n"}}}`,
		`{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"ign_geodetic_stations","arguments":{"network":"red_ergnss","id":"ACOR","offset":0}}}`,
	}, "\n") + "\n"

	var out bytes.Buffer
	client := geodesia.NewClient(geodesia.WithBaseURL(srv.URL), geodesia.WithRetryDelay(0))
	if err := ServeStdio(context.Background(), client, "0.1.0", strings.NewReader(input), &out); err != nil {
		t.Fatalf("ServeStdio failed: %v", err)
	}
	if hits.Load() != 0 {
		t.Fatalf("M11: expected 0 HTTP hits for blank/conflicting selectors, got %d", hits.Load())
	}
	msgs := decodeLines(t, out.String())
	if len(msgs) != 9 {
		t.Fatalf("expected 9 responses, got %d", len(msgs))
	}
	for i := 1; i < 9; i++ {
		errObj, ok := msgs[i]["error"].(map[string]any)
		if !ok || errObj["code"] != float64(-32602) {
			t.Fatalf("M11: msg[%d] expected -32602, got %+v", i, msgs[i])
		}
	}
}

// M12: Enforce strict 2 MiB inbound frame cap (LF, CRLF, and final no-LF boundaries).
func TestAuditM12InboundFrame2MiBBoundary(t *testing.T) {
	if maxFrameBytes != 2<<20 {
		t.Fatalf("M12: maxFrameBytes = %d, want %d (2 MiB)", maxFrameBytes, 2<<20)
	}

	makePaddedPing := func(id int, targetLen int) string {
		prefix := `{"jsonrpc":"2.0","id":` + itoa(id) + `,"method":"ping"}`
		pad := targetLen - len(prefix)
		if pad < 0 {
			t.Fatalf("targetLen %d too small", targetLen)
		}
		return strings.Repeat(" ", pad) + prefix
	}

	// Exact 2 MiB with LF, exact 2 MiB with CRLF, 2 MiB + 1 with LF (rejected), then exact 2 MiB with no trailing LF (EOF).
	input := makePaddedPing(1, maxFrameBytes) + "\n" +
		makePaddedPing(2, maxFrameBytes) + "\r\n" +
		makePaddedPing(3, maxFrameBytes+1) + "\n" +
		makePaddedPing(4, maxFrameBytes)

	var out bytes.Buffer
	if err := ServeStdio(context.Background(), geodesia.NewClient(), "0.1.0", strings.NewReader(input), &out); err != nil {
		t.Fatalf("ServeStdio failed: %v", err)
	}
	msgs := decodeLines(t, out.String())
	if len(msgs) != 4 {
		t.Fatalf("expected 4 responses, got %d", len(msgs))
	}
	if msgs[0]["id"] != float64(1) || msgs[0]["result"] == nil {
		t.Fatalf("exact 2 MiB LF failed: %+v", msgs[0])
	}
	if msgs[1]["id"] != float64(2) || msgs[1]["result"] == nil {
		t.Fatalf("exact 2 MiB CRLF failed: %+v", msgs[1])
	}
	if msgs[2]["id"] != nil || msgs[2]["error"] == nil {
		t.Fatalf("2 MiB + 1 should fail with id:null -32600, got %+v", msgs[2])
	}
	if msgs[3]["id"] != float64(4) || msgs[3]["result"] == nil {
		t.Fatalf("exact 2 MiB final no-LF failed: %+v", msgs[3])
	}
}

// M13: EOF drain expiry must NOT silently exit 0 while discarding an accepted call;
// emit correlated timeout and return non-nil error, while explicit cancellation exits 0 cleanly.
func TestAuditM13EOFDrainExpiryEmitsTimeoutAndReturnsError(t *testing.T) {
	started := make(chan struct{}, 2)
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case started <- struct{}{}:
		default:
		}
		select {
		case <-release:
			_, _ = w.Write([]byte(`{"collections":[{"id":"red_ergnss"}]}`))
		case <-r.Context().Done():
		}
	}))
	defer func() {
		close(release)
		srv.Close()
	}()

	input := initLine(1) + "\n" +
		`{"jsonrpc":"2.0","id":42,"method":"tools/call","params":{"name":"ign_list_networks","arguments":{}}}` + "\n"

	var out bytes.Buffer
	client := geodesia.NewClient(geodesia.WithBaseURL(srv.URL), geodesia.WithRetryDelay(0))
	opts := defaultServeOptions()
	opts.toolTimeout = 5 * time.Second
	opts.eofDrainTimeout = 100 * time.Millisecond

	err := serveStdio(context.Background(), client, "0.1.0", strings.NewReader(input), &out, opts)
	if err == nil {
		t.Fatal("M13: expected non-nil incomplete-drain error when EOF drain timeout expires on an accepted tool call")
	}

	msgs := decodeLines(t, out.String())
	sawTimeout42 := false
	for _, m := range msgs {
		if m["id"] == float64(42) {
			if res, ok := m["result"].(map[string]any); ok && res["isError"] == true {
				sawTimeout42 = true
			}
		}
	}
	if !sawTimeout42 {
		t.Fatalf("M13: expected correlated timeout response for id=42 before exit, got %s", out.String())
	}

	// Explicit notifications/cancelled followed by immediate EOF must suppress reply and exit cleanly (err == nil).
	cancelInput := initLine(1) + "\n" +
		`{"jsonrpc":"2.0","id":43,"method":"tools/call","params":{"name":"ign_list_networks","arguments":{}}}` + "\n" +
		`{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":43}}` + "\n"
	var cancelOut bytes.Buffer
	if err := serveStdio(context.Background(), client, "0.1.0", strings.NewReader(cancelInput), &cancelOut, opts); err != nil {
		t.Fatalf("M13: explicit cancellation before EOF should exit cleanly, got %v", err)
	}
	for _, m := range decodeLines(t, cancelOut.String()) {
		if m["id"] == float64(43) {
			t.Fatalf("M13: canceled id=43 should not emit a response: %+v", m)
		}
	}
}

// M14: Wide MCP JSON objects (> maxMCPObjectKeys) rejected; ultra-tight response budget degrades cleanly to id:null.
func TestAuditM14WideObjectAndGuaranteedSmallFallback(t *testing.T) {
	var sb strings.Builder
	sb.WriteString(`{"jsonrpc":"2.0","id":1,"method":"ping","params":{"_meta":{`)
	for i := 0; i < 600; i++ {
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString(`"k` + itoa(i) + `":1`)
	}
	sb.WriteString(`}}}` + "\n")

	var out bytes.Buffer
	if err := ServeStdio(context.Background(), geodesia.NewClient(), "0.1.0", strings.NewReader(sb.String()), &out); err != nil {
		t.Fatalf("ServeStdio failed: %v", err)
	}
	msgs := decodeLines(t, out.String())
	if len(msgs) != 1 || msgs[0]["error"] == nil {
		t.Fatalf("M14: expected error for >512 keys in MCP object, got %+v", msgs)
	}

	// Guaranteed-small fallback when even echoed ID cannot fit in maxToolResponseBytes.
	longValidID := strings.Repeat("i", 200)
	req := `{"jsonrpc":"2.0","id":"` + longValidID + `","method":"ping"}` + "\n"
	var out2 bytes.Buffer
	opts := defaultServeOptions()
	opts.maxToolResponseBytes = 128
	opts.maxQueuedOutputBytes = 256
	if err := serveStdio(context.Background(), geodesia.NewClient(), "0.1.0", strings.NewReader(req), &out2, opts); err != nil {
		t.Fatalf("serveStdio tight fallback failed: %v", err)
	}
	if out2.Len() > opts.maxToolResponseBytes {
		t.Fatalf("H04: guaranteed-small fallback %d bytes exceeded %d budget", out2.Len(), opts.maxToolResponseBytes)
	}
	msgs2 := decodeLines(t, out2.String())
	if len(msgs2) != 1 || msgs2[0]["id"] != nil || msgs2[0]["error"] == nil {
		t.Fatalf("H04: expected id:null minimal error when echoed ID cannot fit, got %+v", msgs2)
	}
}

// L02: Total frame depth 64 passes; depth 65 (counting JSON-RPC root object) fails.
func TestAuditL02ExactDepth64Boundary(t *testing.T) {
	// Root object = depth 1.
	// params = depth 2.
	// _meta = depth 3.
	// Nested arrays inside _meta.a: k arrays -> total depth = 3 + k.
	// For total depth 64: k = 61 nested arrays.
	// For total depth 65: k = 62 nested arrays.
	makeDepthReq := func(id, totalDepth int) string {
		k := totalDepth - 3
		nested := strings.Repeat("[", k) + "1" + strings.Repeat("]", k)
		return `{"jsonrpc":"2.0","id":` + itoa(id) + `,"method":"ping","params":{"_meta":{"a":` + nested + `}}}`
	}

	input := makeDepthReq(1, 64) + "\n" + makeDepthReq(2, 65) + "\n"
	var out bytes.Buffer
	if err := ServeStdio(context.Background(), geodesia.NewClient(), "0.1.0", strings.NewReader(input), &out); err != nil {
		t.Fatalf("ServeStdio failed: %v", err)
	}
	msgs := decodeLines(t, out.String())
	if len(msgs) != 2 {
		t.Fatalf("expected 2 responses, got %d", len(msgs))
	}
	if msgs[0]["result"] == nil {
		t.Fatalf("L02: total frame depth 64 should pass, got %+v", msgs[0])
	}
	if msgs[1]["error"] == nil {
		t.Fatalf("L02: total frame depth 65 should fail, got %+v", msgs[1])
	}
}

func mustMarshal(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	return b
}

func itoa(n int) string {
	return string(mustMarshalSimpleInt(n))
}

func mustMarshalSimpleInt(n int) []byte {
	b, _ := json.Marshal(n)
	return b
}
