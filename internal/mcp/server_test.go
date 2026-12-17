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

func newMockMCPServer(t *testing.T, hits *atomic.Int32) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits != nil {
			hits.Add(1)
		}
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/collections":
			_, _ = w.Write([]byte(`{"collections":[{"id":"red_ergnss","title":"ERGNSS\u009b\u202e"},{"id":"red_mareografos","title":"Mareógrafos"},{"id":"namedplace","title":"Topónimos"}]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/collections/red_ergnss/items/ACOR":
			_, _ = w.Write([]byte(`{"type":"Feature","id":"ACOR","geometry":{"type":"Point","coordinates":[-8.398935,43.364381]},"properties":{"nombre":"A Coruña","nombre_prov":"A Coruña"}}`))
		case r.Method == http.MethodGet && r.URL.Path == "/collections/red_ergnss/items":
			_, _ = w.Write([]byte(`{"type":"FeatureCollection","numberMatched":1,"numberReturned":1,"features":[{"type":"Feature","id":"ACOR","geometry":null,"properties":{"nombre":"A Coruña","nombre_prov":"A Coruña","latitud":43.364381,"longitud":-8.398935}}]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/collections/red_mareografos/items":
			_, _ = w.Write([]byte(`{"type":"FeatureCollection","numberMatched":1,"numberReturned":1,"features":[{"type":"Feature","id":"ACOR1","geometry":{"type":"Point","coordinates":[-8.398887,43.364347]},"properties":{"latitud_etrs89":43.364347,"longitud_etrs89":-8.398887}}]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/collections/namedplace/items":
			_, _ = w.Write([]byte(`{"type":"FeatureCollection","numberMatched":1,"numberReturned":1,"features":[{"type":"Feature","id":"2085074","geometry":{"type":"Point","coordinates":[-3.703308,40.417114]},"properties":{"etiqueta":"Sol","tipo":"Barrio"}}]}`))
		case r.Method == http.MethodPost && r.URL.Path == geodesia.NGBESearchPath:
			_, _ = w.Write([]byte(`{"total":1,"page":1,"limit":800,"data":[{"id":1,"identificador_geografico":"Cabo Ortegal","provincias_nombre":"A Coruña","geometry":"POINT(-7.86938 43.77252)"}]}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
}

func initLine(id int) string {
	return `{"jsonrpc":"2.0","id":` + string(rune('0'+id)) + `,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"test","version":"1.0"}}}`
}

func decodeLines(t *testing.T, raw string) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(raw), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("failed to decode response line %q: %v", line, err)
		}
		out = append(out, m)
	}
	return out
}

func TestMCPLifecycleAndAll5Tools(t *testing.T) {
	srv := newMockMCPServer(t, nil)
	defer srv.Close()

	input := strings.Join([]string{
		initLine(1),
		`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"ign_list_networks","arguments":{}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"ign_geodetic_stations","arguments":{"network":"red_ergnss","id":"ACOR"}}}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"ign_tide_gauges","arguments":{}}}`,
		`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"ign_search_toponyms","arguments":{"query":"Cabo Ortegal"}}}`,
		`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"ign_nearby_toponyms","arguments":{"lat":40.4168,"lon":-3.7038,"radius_m":1000}}}`,
	}, "\n") + "\n"

	var out bytes.Buffer
	client := geodesia.NewClient(geodesia.WithBaseURL(srv.URL), geodesia.WithRetryDelay(0))
	if err := ServeStdio(context.Background(), client, "0.1.0", strings.NewReader(input), &out); err != nil {
		t.Fatalf("ServeStdio failed: %v", err)
	}

	// Verify wire C1/BiDi escaping on raw stdout bytes.
	rawOut := out.String()
	if strings.ContainsRune(rawOut, 0x009b) || strings.ContainsRune(rawOut, 0x202e) {
		t.Fatalf("raw C1/BiDi control leaked on MCP stdout wire: %q", rawOut)
	}
	if !strings.Contains(rawOut, `\u009b`) || !strings.Contains(rawOut, `\u202e`) {
		t.Fatalf("expected escaped C1/BiDi controls on MCP stdout wire")
	}

	msgs := decodeLines(t, rawOut)
	if len(msgs) != 7 {
		t.Fatalf("expected 7 responses, got %d", len(msgs))
	}

	// Verify tools/list returns exactly 5 strictly read-only tools.
	var listMsg map[string]any
	for _, m := range msgs {
		if id, ok := m["id"].(float64); ok && id == 2 {
			listMsg = m
		}
	}
	tools := listMsg["result"].(map[string]any)["tools"].([]any)
	if len(tools) != 5 {
		t.Fatalf("expected 5 tools, got %d", len(tools))
	}
	for _, rawTool := range tools {
		tm := rawTool.(map[string]any)
		ann := tm["annotations"].(map[string]any)
		if ann["readOnlyHint"] != true || ann["destructiveHint"] != false || ann["idempotentHint"] != true || ann["openWorldHint"] != true {
			t.Fatalf("tool %v has unexpected annotations: %+v", tm["name"], ann)
		}
	}

	// Verify every tool call succeeded with isError omitted/false.
	for _, m := range msgs {
		id, _ := m["id"].(float64)
		if id >= 3 && id <= 7 {
			if m["error"] != nil {
				t.Fatalf("tool call id=%v returned JSON-RPC error: %+v", id, m["error"])
			}
			res := m["result"].(map[string]any)
			if res["isError"] == true {
				t.Fatalf("tool call id=%v returned isError=true: %+v", id, res)
			}
		}
	}
}

func TestMCPHardeningInvariants(t *testing.T) {
	var hits atomic.Int32
	srv := newMockMCPServer(t, &hits)
	defer srv.Close()

	deepJSON := strings.Repeat(`{"a":`, 70) + `1` + strings.Repeat(`}`, 70)
	input := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`,                            // uninitialized -> -32600
		`{"jsonrpc":"2.0","id":null,"method":"ping"}`,                               // id: null -> -32600
		`{"jsonrpc":"2.0","id":2,"method":"ping","result":{}}`,                      // hybrid envelope -> -32600
		`{"jsonrpc":"2.0","id":3,"method":"ping","params":{"x":"\uD800"}}`,          // unpaired surrogate -> -32600
		`{"jsonrpc":"2.0","id":4,"method":"ping","params":` + deepJSON + `}`,        // depth > 64 -> -32602
		`{"jsonrpc":"2.0","id":5,"method":"ping","params":{"_meta":{"a":1,"a":2}}}`, // recursive dup key -> -32602
		initLine(6), // ok
		initLine(7), // duplicate init -> -32600
		`{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"ign_geodetic_stations","arguments":{"network":"administrativeunit"}}}`,     // pre-I/O reject -> -32602
		`{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"ign_search_toponyms","arguments":{"query":"Madrid; DROP TABLE x"}}}`,       // pre-I/O SQL reject -> -32602
		`{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"ign_nearby_toponyms","arguments":{"lat":45.500000000000001,"lon":-3.7}}}`, // exact rat reject -> -32602
	}, "\n") + "\n"

	var out bytes.Buffer
	client := geodesia.NewClient(geodesia.WithBaseURL(srv.URL), geodesia.WithRetryDelay(0))
	if err := ServeStdio(context.Background(), client, "0.1.0", strings.NewReader(input), &out); err != nil {
		t.Fatalf("ServeStdio failed: %v", err)
	}

	if hits.Load() != 0 {
		t.Fatalf("expected 0 upstream hits for pre-I/O rejected requests, got %d", hits.Load())
	}

	msgs := decodeLines(t, out.String())
	if len(msgs) != 11 {
		t.Fatalf("expected 11 responses, got %d: %s", len(msgs), out.String())
	}
	if msgs[0]["error"] == nil || msgs[1]["error"] == nil || msgs[2]["error"] == nil || msgs[3]["error"] == nil || msgs[4]["error"] == nil || msgs[5]["error"] == nil {
		t.Fatalf("expected JSON-RPC errors on invalid frames: %+v", msgs[:6])
	}
	if msgs[6]["result"] == nil {
		t.Fatalf("expected initialize success on id 6: %+v", msgs[6])
	}
	if msgs[7]["error"] == nil || msgs[8]["error"] == nil || msgs[9]["error"] == nil || msgs[10]["error"] == nil {
		t.Fatalf("expected errors on duplicate init and pre-I/O invalid tool calls: %+v", msgs[7:])
	}
}

func TestMCPCancellationVsTimeoutAndDuplicateInflightID(t *testing.T) {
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

	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	client := geodesia.NewClient(geodesia.WithBaseURL(srv.URL), geodesia.WithRetryDelay(0))

	opts := defaultServeOptions()
	opts.toolTimeout = 200 * time.Millisecond
	opts.eofDrainTimeout = 500 * time.Millisecond

	errCh := make(chan error, 1)
	go func() {
		errCh <- serveStdio(context.Background(), client, "0.1.0", inR, outW, opts)
		_ = outW.Close()
	}()

	var outBuf bytes.Buffer
	readDone := make(chan struct{})
	go func() {
		_, _ = io.Copy(&outBuf, outR)
		close(readDone)
	}()

	_, _ = io.WriteString(inW, initLine(1)+"\n")
	// Start slow call id=10, send duplicate id=10 (rejected -32600), then cancel id=10 (suppressed reply).
	_, _ = io.WriteString(inW, `{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"ign_list_networks","arguments":{}}}`+"\n")
	<-started
	_, _ = io.WriteString(inW, `{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"ign_list_networks","arguments":{}}}`+"\n")
	_, _ = io.WriteString(inW, `{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":10}}`+"\n")
	// Start slow call id=20 and let it hit toolTimeout -> must emit explicit timeout isError=true reply.
	_, _ = io.WriteString(inW, `{"jsonrpc":"2.0","id":20,"method":"tools/call","params":{"name":"ign_list_networks","arguments":{}}}`+"\n")
	time.Sleep(300 * time.Millisecond)
	_ = inW.Close()

	if err := <-errCh; err != nil {
		t.Fatalf("serveStdio returned error: %v", err)
	}
	<-readDone

	msgs := decodeLines(t, outBuf.String())
	sawDupErr := false
	sawTimeout20 := false
	for _, m := range msgs {
		if m["id"] == nil {
			if e, ok := m["error"].(map[string]any); ok && strings.Contains(e["message"].(string), "duplicate active") {
				sawDupErr = true
			}
		}
		id, hasNumID := m["id"].(float64)
		if hasNumID && id == 10 {
			t.Fatalf("expected no response reusing canceled/colliding id=10, got %+v", m)
		}
		if hasNumID && id == 20 {
			res, ok := m["result"].(map[string]any)
			if !ok || res["isError"] != true {
				t.Fatalf("expected isError=true timeout for id=20, got %+v", m)
			}
			content := res["content"].([]any)[0].(map[string]any)["text"].(string)
			if !strings.Contains(content, `"timeout"`) {
				t.Fatalf("expected timeout payload for id=20, got %q", content)
			}
			sawTimeout20 = true
		}
	}
	if !sawDupErr {
		t.Fatalf("did not observe duplicate active-id error with id:null: %s", outBuf.String())
	}
	if !sawTimeout20 {
		t.Fatalf("did not observe explicit timeout reply for id=20: %s", outBuf.String())
	}
}

func TestMCPResponseBudgetEnforced(t *testing.T) {
	srv := newMockMCPServer(t, nil)
	defer srv.Close()

	input := initLine(1) + "\n" + `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"ign_list_networks","arguments":{}}}` + "\n"
	var out bytes.Buffer
	client := geodesia.NewClient(geodesia.WithBaseURL(srv.URL), geodesia.WithRetryDelay(0))
	opts := defaultServeOptions()
	opts.maxToolResponseBytes = 256

	if err := serveStdio(context.Background(), client, "0.1.0", strings.NewReader(input), &out, opts); err != nil {
		t.Fatalf("serveStdio failed: %v", err)
	}
	rawLines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
	if len(rawLines) != 2 {
		t.Fatalf("expected 2 lines, got %d", len(rawLines))
	}
	for i, line := range rawLines {
		if len(line)+1 > opts.maxToolResponseBytes {
			t.Fatalf("line[%d] wire length %d bytes exceeded budget %d", i, len(line)+1, opts.maxToolResponseBytes)
		}
	}
	msgs := decodeLines(t, out.String())
	res := msgs[1]["result"].(map[string]any)
	if res["isError"] != true {
		t.Fatalf("expected isError=true on budget exceed, got %+v", msgs[1])
	}
	text := res["content"].([]any)[0].(map[string]any)["text"].(string)
	if !strings.Contains(text, "response_too_large") {
		t.Fatalf("expected response_too_large, got %q", text)
	}
}

func TestMCPProtocolErrorsAndAdditionalToolPaths(t *testing.T) {
	var sawSkipGeom atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/collections/red_ergnss/items":
			if r.URL.Query().Get("skipGeometry") == "true" && r.URL.Query().Get("bbox") != "" {
				sawSkipGeom.Store(true)
			}
			_, _ = w.Write([]byte(`{"type":"FeatureCollection","numberMatched":1,"numberReturned":1,"features":[{"type":"Feature","id":"ACOR","geometry":null,"properties":{"nombre":"A Coruña","nombre_prov":"A Coruña","latitud":43.364381,"longitud":-8.398935}}]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/collections/red_mareografos/items":
			_, _ = w.Write([]byte(`{"type":"FeatureCollection","numberMatched":1,"numberReturned":1,"features":[{"type":"Feature","id":"ACOR1","geometry":{"type":"Point","coordinates":[-8.398887,43.364347]},"properties":{"latitud_etrs89":43.364347,"longitud_etrs89":-8.398887}}]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/collections/namedplace/items":
			_, _ = w.Write([]byte(`{"type":"FeatureCollection","numberMatched":1,"numberReturned":1,"features":[{"type":"Feature","id":"2085074","geometry":{"type":"Point","coordinates":[-3.703308,40.417114]},"properties":{"etiqueta":"Sol","tipo":"Barrio"}}]}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	input := strings.Join([]string{
		`not json`, // -32700
		`[]`,       // -32600
		`{"jsonrpc":"1.0","id":1,"method":"ping"}`,                      // -32600
		`{"jsonrpc":"2.0","id":2,"method":"unknown/method"}`,            // -32601
		`{"jsonrpc":"2.0","id":3,"method":"ping","params":{"extra":1}}`, // -32602
		initLine(4), // ok
		`{"jsonrpc":"2.0","id":5,"method":"tools/list","params":{"cursor":"next"}}`,                                                                                                       // -32602
		`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"unknown_tool"}}`,                                                                                                 // -32602
		`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"ign_geodetic_stations","arguments":{"network":"red_ergnss","bbox":[-8.5,43.0,-8.0,43.5],"skip_geometry":true}}}`, // ok
		`{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"ign_tide_gauges","arguments":{"lat":43.36,"lon":-8.40,"radius_km":20}}}`,                                         // ok
		`{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"ign_nearby_toponyms","arguments":{"bbox":[-3.71,40.41,-3.70,40.42],"limit":10}}}`,                                // ok
	}, "\n") + "\n"

	var out bytes.Buffer
	client := geodesia.NewClient(geodesia.WithBaseURL(srv.URL), geodesia.WithRetryDelay(0))
	if err := ServeStdio(context.Background(), client, "0.1.0", strings.NewReader(input), &out); err != nil {
		t.Fatalf("ServeStdio failed: %v", err)
	}
	msgs := decodeLines(t, out.String())
	if len(msgs) != 11 {
		t.Fatalf("expected 11 responses, got %d", len(msgs))
	}

	byID := make(map[int]map[string]any)
	nullErrCount := 0
	for _, m := range msgs {
		if m["id"] == nil {
			if m["error"] == nil {
				t.Errorf("null-id message missing error: %+v", m)
			}
			nullErrCount++
			continue
		}
		if idf, ok := m["id"].(float64); ok {
			byID[int(idf)] = m
		}
	}
	if nullErrCount != 3 {
		t.Fatalf("expected 3 null-id RPC errors (parse, non-object, jsonrpc 1.0), got %d", nullErrCount)
	}
	for _, errID := range []int{2, 3, 5, 6} {
		if m, ok := byID[errID]; !ok || m["error"] == nil {
			t.Errorf("id=%d expected JSON-RPC error, got %+v", errID, m)
		}
	}
	if m, ok := byID[4]; !ok || m["result"] == nil {
		t.Fatalf("id=4 initialize expected result, got %+v", m)
	}
	// L11: Assert by ID, tool-level success (isError != true), expected query params, and normalized payload!
	for _, okID := range []int{7, 8, 9} {
		m, ok := byID[okID]
		if !ok {
			t.Fatalf("missing response for id=%d", okID)
		}
		if m["error"] != nil {
			t.Fatalf("id=%d unexpected RPC error: %+v", okID, m["error"])
		}
		res, ok := m["result"].(map[string]any)
		if !ok || res["isError"] == true {
			t.Fatalf("L11: id=%d expected tool success (isError!=true), got %+v", okID, res)
		}
		text := res["content"].([]any)[0].(map[string]any)["text"].(string)
		var payload map[string]any
		if err := json.Unmarshal([]byte(text), &payload); err != nil {
			t.Fatalf("id=%d invalid tool JSON text: %v", okID, err)
		}
		if payload["count"] != float64(1) {
			t.Fatalf("id=%d expected count=1, got %+v", okID, payload)
		}
	}
	if !sawSkipGeom.Load() {
		t.Fatal("L11: id=7 did not send skipGeometry=true and bbox to /collections/red_ergnss/items")
	}
}
