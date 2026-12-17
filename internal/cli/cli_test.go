package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/AbrahamCete/ign-geodesia-cli/internal/geodesia"
)

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) {
	return 0, errors.New("broken pipe")
}

func newMockIGNServer(t *testing.T) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/collections":
			_, _ = w.Write([]byte(`{
				"collections":[
					{"id":"administrativeunit","title":"Excluded"},
					{"id":"red_ergnss","title":"ERGNSS \u001b[31mRed\u001b[0m\u202e"},
					{"id":"red_mareografos","title":"Mareógrafos"},
					{"id":"namedplace","title":"Topónimos"}
				]
			}`))
		case r.Method == http.MethodGet && r.URL.Path == "/collections/red_ergnss/items/ACOR":
			_, _ = w.Write([]byte(`{
				"type":"Feature",
				"id":"ACOR",
				"geometry":{"type":"Point","coordinates":[-8.398935,43.364381]},
				"properties":{"nombre":"A Coruña","nombre_prov":"A Coruña","alt_orto":12.522,"huso":29.0}
			}`))
		case r.Method == http.MethodGet && r.URL.Path == "/collections/red_ergnss/items/MISSING":
			w.WriteHeader(http.StatusNotFound)
		case r.Method == http.MethodGet && r.URL.Path == "/collections/red_ergnss/items":
			_, _ = w.Write([]byte(`{
				"type":"FeatureCollection",
				"numberMatched":1,
				"numberReturned":1,
				"features":[{
					"type":"Feature",
					"id":"ACOR",
					"geometry":{"type":"Point","coordinates":[-8.398935,43.364381]},
					"properties":{"nombre":"A Coruña","nombre_prov":"A Coruña","alt_orto":12.522}
				}]
			}`))
		case r.Method == http.MethodGet && r.URL.Path == "/collections/red_mareografos/items":
			_, _ = w.Write([]byte(`{
				"type":"FeatureCollection",
				"numberMatched":1,
				"numberReturned":1,
				"features":[{
					"type":"Feature",
					"id":"ACOR1",
					"geometry":{"type":"Point","coordinates":[-8.398887,43.364347]},
					"properties":{"latitud_etrs89":43.364347,"longitud_etrs89":-8.398887,"resena":"https://datos-geodesia.ign.es/Red_de_Mareografos/fichas/ACOR1.pdf"}
				}]
			}`))
		case r.Method == http.MethodGet && r.URL.Path == "/collections/namedplace/items":
			_, _ = w.Write([]byte(`{
				"type":"FeatureCollection",
				"numberMatched":1,
				"numberReturned":1,
				"features":[{
					"type":"Feature",
					"id":"2085074",
					"geometry":{"type":"Point","coordinates":[-3.703308,40.417114]},
					"properties":{"etiqueta":"Sol","tipo":"Barrio","codigo_ngbe":"2.1.8"}
				}]
			}`))
		case r.Method == http.MethodPost && r.URL.Path == geodesia.NGBESearchPath:
			_, _ = w.Write([]byte(`{
				"total":1,"page":1,"limit":800,
				"data":[{"id":1,"identificador_geografico":"Cabo Ortegal","provincias_nombre":"A Coruña","codigo_ngbe":"6.2.1","geometry":"POINT(-7.86938 43.77252)"}]
			}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
}

func TestCLICommandsAndExitCodes(t *testing.T) {
	srv := newMockIGNServer(t)
	defer srv.Close()

	run := func(args ...string) (int, string, string) {
		var out, errBuf bytes.Buffer
		app := &App{
			Version: "0.1.0-test",
			Client:  geodesia.NewClient(geodesia.WithBaseURL(srv.URL), geodesia.WithRetryDelay(0)),
			Stdout:  &out,
			Stderr:  &errBuf,
		}
		code := app.Run(context.Background(), args)
		return code, out.String(), errBuf.String()
	}

	t.Run("version json and human", func(t *testing.T) {
		code, out, _ := run("version")
		if code != ExitOK || !strings.Contains(out, `"version": "0.1.0-test"`) {
			t.Fatalf("version json failed: code=%d out=%q", code, out)
		}
		code, out, _ = run("version", "--human")
		if code != ExitOK || strings.TrimSpace(out) != "ign-geodesia-cli 0.1.0-test" {
			t.Fatalf("version human failed: code=%d out=%q", code, out)
		}
	})

	t.Run("help topics and validation", func(t *testing.T) {
		for _, topic := range []string{"", "networks", "stations", "station", "tide-gauges", "toponyms", "toponyms-near", "mcp", "version", "help"} {
			var args []string
			if topic == "" {
				args = []string{"help"}
			} else {
				args = []string{"help", topic}
			}
			code, out, errStr := run(args...)
			if code != ExitOK || strings.TrimSpace(out) == "" {
				t.Fatalf("help %q failed: code=%d out=%q err=%q", topic, code, out, errStr)
			}
		}
		code, _, _ := run("help", "nonexistent")
		if code != ExitUsage {
			t.Fatalf("expected ExitUsage for unknown help topic, got %d", code)
		}
	})

	t.Run("networks json escapes display controls and human sanitizes ANSI", func(t *testing.T) {
		code, out, errStr := run("networks")
		if code != ExitOK {
			t.Fatalf("networks failed: code=%d err=%q", code, errStr)
		}
		if strings.ContainsRune(out, 0x202e) {
			t.Fatalf("raw BiDi control leaked in JSON output: %q", out)
		}
		if !strings.Contains(out, `\u202e`) {
			t.Fatalf("expected escaped BiDi \\u202e in JSON output: %q", out)
		}
		var parsed geodesia.NetworksResult
		if err := json.Unmarshal([]byte(out), &parsed); err != nil {
			t.Fatalf("networks JSON invalid: %v", err)
		}
		if parsed.Count != 3 {
			t.Fatalf("expected 3 supported collections in mock, got %d", parsed.Count)
		}

		code, humanOut, _ := run("networks", "--human")
		if code != ExitOK {
			t.Fatalf("networks --human failed: %d", code)
		}
		if strings.Contains(humanOut, "\x1b") || strings.ContainsRune(humanOut, 0x202e) {
			t.Fatalf("ANSI/BiDi leaked in --human output: %q", humanOut)
		}
	})

	t.Run("station found and not found", func(t *testing.T) {
		code, out, _ := run("station", "--network", "red_ergnss", "--id", "ACOR")
		if code != ExitOK || !strings.Contains(out, `"id": "ACOR"`) {
			t.Fatalf("station ACOR failed: code=%d out=%q", code, out)
		}
		code, out, _ = run("station", "--id", "ACOR", "--human")
		if code != ExitOK || !strings.Contains(out, "IGN Geodetic Station") {
			t.Fatalf("station --human failed: code=%d out=%q", code, out)
		}
		code, _, errStr := run("station", "--id", "MISSING")
		if code != ExitNotFound || !strings.Contains(errStr, `"code": "not_found"`) {
			t.Fatalf("expected ExitNotFound for MISSING, got code=%d err=%q", code, errStr)
		}
	})

	t.Run("stations tide-gauges toponyms toponyms-near", func(t *testing.T) {
		if code, out, errStr := run("stations", "--network", "ergnss", "--limit", "10", "--human"); code != ExitOK || !strings.Contains(out, "ACOR") {
			t.Fatalf("stations failed: code=%d out=%q err=%q", code, out, errStr)
		}
		if code, out, errStr := run("tide-gauges", "--human"); code != ExitOK || !strings.Contains(out, "ACOR1") {
			t.Fatalf("tide-gauges failed: code=%d out=%q err=%q", code, out, errStr)
		}
		if code, out, errStr := run("toponyms", "--query", "Cabo Ortegal", "--human"); code != ExitOK || !strings.Contains(out, "Cabo Ortegal") {
			t.Fatalf("toponyms failed: code=%d out=%q err=%q", code, out, errStr)
		}
		if code, out, errStr := run("toponyms-near", "--lat", "40.4168", "--lon", "-3.7038", "--radius-m", "1000", "--human"); code != ExitOK || !strings.Contains(out, "Sol") {
			t.Fatalf("toponyms-near failed: code=%d out=%q err=%q", code, out, errStr)
		}
	})

	t.Run("strict flag validation rejects duplicates, leading zeros, excluded collections, swapped coords", func(t *testing.T) {
		badCases := [][]string{
			{"unknown-cmd"},
			{"stations", "--limit", "10", "-limit", "20"},
			{"stations", "--limit", "010"},
			{"stations", "--limit", "201"},
			{"stations", "--network", "administrativeunit"},
			{"stations", "--network", "nuc"},
			{"toponyms", "--query", ""},
			{"toponyms", "--query", "---"},
			{"toponyms", "--query", "Madrid; DROP TABLE x"},
			{"toponyms-near", "--lat", "-3.7038", "--lon", "40.4168"},
			{"mcp", "extra"},
		}
		for _, args := range badCases {
			code, _, _ := run(args...)
			if code != ExitUsage {
				t.Errorf("args %v: got exit %d, want ExitUsage (2)", args, code)
			}
		}
	})

	t.Run("stdout write failure returns exit 1", func(t *testing.T) {
		var errBuf bytes.Buffer
		app := &App{
			Version: "0.1.0",
			Stdout:  failingWriter{},
			Stderr:  &errBuf,
		}
		if code := app.Run(context.Background(), []string{"version"}); code != ExitUpstream {
			t.Fatalf("expected ExitUpstream (1) on stdout error, got %d", code)
		}
	})

	t.Run("audit H02 M01 L01 L09 human wording and help defaults", func(t *testing.T) {
		// M01: native property fallback must not label coordinates as WGS84; list column must say ORTHO_M.
		var buf bytes.Buffer
		lat, lon, ortho := 28.43, -16.49, 265.403
		if err := renderStationDetailHumanContext(context.Background(), &buf, &geodesia.StationDetailResult{
			Network: geodesia.CollectionREGENTE,
			Station: geodesia.Station{
				Network:            geodesia.CollectionREGENTE,
				ID:                 "108830",
				Name:               "La Quinta",
				Latitude:           &lat,
				Longitude:          &lon,
				CoordinateSource:   "properties_fallback",
				CoordinateCRS:      "native_properties:lat_etrs89/long_etrs89 (ETRS89/REGCAN95 untransformed)",
				OrthometricHeightM: &ortho,
			},
			Attribution: geodesia.AttributionOGC,
			License:     geodesia.LicenseName,
		}); err != nil {
			t.Fatalf("renderStationDetailHumanContext failed: %v", err)
		}
		if strings.Contains(buf.String(), "WGS84") {
			t.Fatalf("M01: property fallback labeled as WGS84: %s", buf.String())
		}
		if !strings.Contains(buf.String(), "Coordinate CRS:") {
			t.Fatalf("M01: missing Coordinate CRS provenance line: %s", buf.String())
		}

		// H02: partial empty scan must not claim "found in the requested area".
		buf.Reset()
		f := false
		if err := renderNearbyToponymsHumanContext(context.Background(), &buf, &geodesia.NearbyToponymsResult{
			Collection:   geodesia.CollectionNamedPlace,
			Count:        0,
			Truncated:    true,
			ScanComplete: &f,
			Completeness: "partial",
			Toponyms:     []geodesia.Toponym{},
			Attribution:  geodesia.AttributionOGC,
		}); err != nil {
			t.Fatalf("renderNearbyToponymsHumanContext failed: %v", err)
		}
		if strings.Contains(buf.String(), "found in the requested area") {
			t.Fatalf("H02: partial empty scan made absolute area claim: %s", buf.String())
		}

		// L09 + L01: stations help documents mareografos defaults and latitude-dependent radius cap.
		code, helpOut, _ := run("help", "stations")
		if code != ExitOK || !strings.Contains(helpOut, "100") || !strings.Contains(helpOut, "20") || !strings.Contains(strings.ToLower(helpOut), "latitude") {
			t.Fatalf("L09/L01: stations help missing tide-gauge defaults or latitude radius note: %s", helpOut)
		}

		// M11: tide-gauges --id ACOR1 --offset 0 rejected before I/O.
		code, _, _ = run("tide-gauges", "--id", "ACOR1", "--offset", "0")
		if code != ExitUsage {
			t.Fatalf("M11: expected ExitUsage for --id with explicit --offset 0, got %d", code)
		}
	})
}
