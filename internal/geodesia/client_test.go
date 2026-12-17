package geodesia

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestValidateLoopbackBaseURL(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		want    string
		wantErr bool
	}{
		{name: "localhost lowercase", raw: "http://localhost:8080/", want: "http://localhost:8080"},
		{name: "mixed case LOCALHOST canonicalized", raw: "HTTP://LOCALHOST:9090", want: "http://localhost:9090"},
		{name: "ipv4 loopback", raw: "http://127.0.0.1:12345", want: "http://127.0.0.1:12345"},
		{name: "ipv6 loopback", raw: "https://[::1]:8443", want: "https://[::1]:8443"},
		{name: "empty fails closed", raw: "", wantErr: true},
		{name: "whitespace fails closed", raw: "   \t  ", wantErr: true},
		{name: "non-loopback domain rejected", raw: "https://api-features.ign.es", wantErr: true},
		{name: "non-loopback ip rejected", raw: "http://192.168.1.10:8080", wantErr: true},
		{name: "userinfo rejected", raw: "http://user:pass@localhost:8080", wantErr: true},
		{name: "query rejected", raw: "http://localhost:8080?a=1", wantErr: true},
		{name: "force query rejected", raw: "http://localhost:8080?", wantErr: true},
		{name: "fragment rejected", raw: "http://localhost:8080#frag", wantErr: true},
		{name: "empty port rejected", raw: "http://localhost:", wantErr: true},
		{name: "out of range port rejected", raw: "http://localhost:70000", wantErr: true},
		{name: "unbracketed ipv6 rejected", raw: "http://::1:8080", wantErr: true},
		{name: "control char rejected", raw: "http://localhost:8080\n", wantErr: true},
		{name: "non-http scheme rejected", raw: "file:///etc/passwd", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ValidateLoopbackBaseURL("IGN_GEODESIA_BASE_URL", tt.raw)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected error for %q, got %q", tt.raw, got)
				}
				var ve *ValidationError
				if !errors.As(err, &ve) {
					t.Fatalf("expected ValidationError, got %T: %v", err, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error for %q: %v", tt.raw, err)
			}
			if got != tt.want {
				t.Fatalf("got %q, want %q", got, tt.want)
			}
		})
	}
}

func TestLoopbackBypassesHTTPProxyWithMixedCaseLocalhost(t *testing.T) {
	var proxyHits atomic.Int32
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyHits.Add(1)
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer proxySrv.Close()

	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/collections" {
			_, _ = w.Write([]byte(`{"collections":[{"id":"red_ergnss","title":"ERGNSS"}]}`))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer apiSrv.Close()

	port := strings.Split(strings.TrimPrefix(apiSrv.URL, "http://"), ":")[1]
	t.Setenv("HTTP_PROXY", proxySrv.URL)
	t.Setenv("HTTPS_PROXY", proxySrv.URL)
	t.Setenv("NO_PROXY", "")

	c := NewClient(WithBaseURL("http://LOCALHOST:"+port), WithRetryDelay(0))
	res, err := c.Networks(context.Background())
	if err != nil {
		t.Fatalf("Networks failed: %v", err)
	}
	if res.Count != 1 || res.Networks[0].ID != CollectionERGNSS {
		t.Fatalf("unexpected networks result: %+v", res)
	}
	if proxyHits.Load() != 0 {
		t.Fatalf("expected 0 proxy hits for mixed-case LOCALHOST loopback, got %d", proxyHits.Load())
	}
}

func TestNetworksExcludesAdministrativeAndNuc(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("User-Agent"); !strings.HasPrefix(got, "ign-geodesia-cli/") {
			t.Errorf("unexpected User-Agent: %q", got)
		}
		_, _ = w.Write([]byte(`{
			"collections":[
				{"id":"administrativeunit","title":"AU"},
				{"id":"administrativeboundary","title":"AB"},
				{"id":"nuc","title":"Nuc"},
				{"id":"opob","title":"Opob"},
				{"id":"sin_toponimo","title":"Sin"},
				{"id":"namedplace","title":"GN Lugar nombrado"},
				{"id":"red_ergnss","title":"ERGNSS"},
				{"id":"red_mareografos","title":"Mareografos"},
				{"id":"red_regente","title":"REGENTE"},
				{"id":"red_roi","title":"ROI"},
				{"id":"red_nap","title":"REDNAP"}
			]
		}`))
	}))
	defer srv.Close()

	c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
	res, err := c.Networks(context.Background())
	if err != nil {
		t.Fatalf("Networks error: %v", err)
	}
	if res.Count != 6 {
		t.Fatalf("expected 6 supported collections, got %d", res.Count)
	}
	for i, want := range SupportedCollections {
		if res.Networks[i].ID != want {
			t.Fatalf("networks[%d] = %q, want %q", i, res.Networks[i].ID, want)
		}
	}
	for _, n := range res.Networks {
		if n.ID == "administrativeunit" || n.ID == "administrativeboundary" || n.ID == "nuc" {
			t.Fatalf("excluded collection %q leaked into networks", n.ID)
		}
	}
}

func TestHTTPStatusClassificationAndRetryPolicy(t *testing.T) {
	tests := []struct {
		name           string
		handler        func(hits *atomic.Int32) http.HandlerFunc
		wantHits       int32
		wantBlocked    bool
		wantNotFound   bool
		wantOK         bool
		wantRetryAfter string
	}{
		{
			name: "403 zero retries blocked",
			handler: func(hits *atomic.Int32) http.HandlerFunc {
				return func(w http.ResponseWriter, r *http.Request) {
					hits.Add(1)
					w.Header().Set("Retry-After", "60")
					w.WriteHeader(http.StatusForbidden)
				}
			},
			wantHits: 1, wantBlocked: true, wantRetryAfter: "60",
		},
		{
			name: "429 zero retries blocked",
			handler: func(hits *atomic.Int32) http.HandlerFunc {
				return func(w http.ResponseWriter, r *http.Request) {
					hits.Add(1)
					w.Header().Set("Retry-After", "30")
					w.WriteHeader(http.StatusTooManyRequests)
				}
			},
			wantHits: 1, wantBlocked: true, wantRetryAfter: "30",
		},
		{
			name: "404 zero retries NotFoundError",
			handler: func(hits *atomic.Int32) http.HandlerFunc {
				return func(w http.ResponseWriter, r *http.Request) {
					hits.Add(1)
					w.WriteHeader(http.StatusNotFound)
				}
			},
			wantHits: 1, wantNotFound: true,
		},
		{
			name: "500 zero retries",
			handler: func(hits *atomic.Int32) http.HandlerFunc {
				return func(w http.ResponseWriter, r *http.Request) {
					hits.Add(1)
					w.WriteHeader(http.StatusInternalServerError)
				}
			},
			wantHits: 1,
		},
		{
			name: "502 zero retries",
			handler: func(hits *atomic.Int32) http.HandlerFunc {
				return func(w http.ResponseWriter, r *http.Request) {
					hits.Add(1)
					w.WriteHeader(http.StatusBadGateway)
				}
			},
			wantHits: 1,
		},
		{
			name: "504 zero retries",
			handler: func(hits *atomic.Int32) http.HandlerFunc {
				return func(w http.ResponseWriter, r *http.Request) {
					hits.Add(1)
					w.WriteHeader(http.StatusGatewayTimeout)
				}
			},
			wantHits: 1,
		},
		{
			name: "503 single retry succeeds",
			handler: func(hits *atomic.Int32) http.HandlerFunc {
				return func(w http.ResponseWriter, r *http.Request) {
					if hits.Add(1) == 1 {
						w.Header().Set("Retry-After", "0")
						w.WriteHeader(http.StatusServiceUnavailable)
						return
					}
					_, _ = w.Write([]byte(`{"collections":[{"id":"red_ergnss"}]}`))
				}
			},
			wantHits: 2, wantOK: true,
		},
		{
			name: "503 blank Retry-After fails closed with zero retries",
			handler: func(hits *atomic.Int32) http.HandlerFunc {
				return func(w http.ResponseWriter, r *http.Request) {
					hits.Add(1)
					w.Header().Set("Retry-After", "   ")
					w.WriteHeader(http.StatusServiceUnavailable)
				}
			},
			wantHits: 1,
		},
		{
			name: "503 conflicting multiple Retry-After fails closed",
			handler: func(hits *atomic.Int32) http.HandlerFunc {
				return func(w http.ResponseWriter, r *http.Request) {
					hits.Add(1)
					w.Header().Add("Retry-After", "1")
					w.Header().Add("Retry-After", "2")
					w.WriteHeader(http.StatusServiceUnavailable)
				}
			},
			wantHits: 1,
		},
		{
			name: "503 oversized Retry-After > 5s fails closed",
			handler: func(hits *atomic.Int32) http.HandlerFunc {
				return func(w http.ResponseWriter, r *http.Request) {
					hits.Add(1)
					w.Header().Set("Retry-After", "10")
					w.WriteHeader(http.StatusServiceUnavailable)
				}
			},
			wantHits: 1, wantRetryAfter: "10",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var hits atomic.Int32
			srv := httptest.NewServer(tt.handler(&hits))
			defer srv.Close()

			c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0), WithNowFunc(func() time.Time {
				return time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
			}))
			_, err := c.Networks(context.Background())
			if got := hits.Load(); got != tt.wantHits {
				t.Fatalf("hits = %d, want %d (err=%v)", got, tt.wantHits, err)
			}
			if tt.wantOK {
				if err != nil {
					t.Fatalf("expected success, got %v", err)
				}
				return
			}
			if err == nil {
				t.Fatal("expected error, got nil")
			}
			if tt.wantNotFound {
				var nf *NotFoundError
				if !errors.As(err, &nf) {
					t.Fatalf("expected NotFoundError, got %T: %v", err, err)
				}
				return
			}
			var ue *UpstreamError
			if !errors.As(err, &ue) {
				t.Fatalf("expected UpstreamError, got %T: %v", err, err)
			}
			if ue.Blocked != tt.wantBlocked {
				t.Fatalf("Blocked = %v, want %v", ue.Blocked, tt.wantBlocked)
			}
			if tt.wantRetryAfter != "" && ue.RetryAfter != tt.wantRetryAfter {
				t.Fatalf("RetryAfter = %q, want %q", ue.RetryAfter, tt.wantRetryAfter)
			}
		})
	}
}

func TestRedirectGuards(t *testing.T) {
	tests := []struct {
		name     string
		location string
		isPost   bool
		wantErr  string
	}{
		{name: "cross-origin GET blocked", location: "https://evil.example/collections?f=json", wantErr: "blocked"},
		{name: "altered path GET blocked", location: "/collections/administrativeunit/items?f=json", wantErr: "altered approved API route"},
		{name: "altered query GET blocked", location: "/collections?f=html", wantErr: "altered approved query"},
		{name: "POST NGBE redirect blocked", location: "/api/NGBE", isPost: true, wantErr: "redirect on POST"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, tt.location, http.StatusFound)
			}))
			defer srv.Close()

			c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
			var err error
			if tt.isPost {
				_, err = c.SearchToponyms(context.Background(), ToponymSearchQuery{Query: "Madrid"})
			} else {
				_, err = c.Networks(context.Background())
			}
			if err == nil {
				t.Fatal("expected redirect error, got nil")
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("error = %q, want substring %q", err.Error(), tt.wantErr)
			}
			if strings.Contains(err.Error(), "evil.example") {
				t.Fatalf("error leaked raw upstream redirect URL: %q", err.Error())
			}
		})
	}
}

func TestJSONValidationHardening(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{name: "duplicate key", body: `{"collections":[],"collections":[]}`},
		{name: "case variant alias", body: `{"Collections":[]}`},
		{name: "unpaired surrogate", body: `{"collections":[{"id":"red_ergnss","title":"\uD800"}]}`},
		{name: "invalid UTF-8", body: "{\"collections\":[{\"id\":\"red_ergnss\",\"title\":\"\xff\"}]}"},
		{name: "nesting depth > 32", body: strings.Repeat("[", 35) + strings.Repeat("]", 35)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.WriteString(w, tc.body)
			}))
			defer srv.Close()

			c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
			_, err := c.Networks(context.Background())
			if err == nil {
				t.Fatalf("expected UpstreamError for %s, got nil", tc.name)
			}
		})
	}
}

func TestStationNormalizationAndAzoresAndSkipGeometry(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/collections/red_ergnss/items/ACOR":
			if r.URL.Query().Get("skipGeometry") != "true" {
				t.Errorf("expected skipGeometry=true, got %q", r.URL.RawQuery)
			}
			_, _ = w.Write([]byte(`{
				"type":"Feature",
				"id":"ACOR",
				"geometry":null,
				"properties":{
					"nombre":"A Coruña",
					"cod_iers":"13434M001",
					"red_principal":"ERGNSS",
					"red_secundaria":["EUREF"],
					"nombre_muni":"A Coruña",
					"nombre_prov":"A Coruña",
					"latitud":43.36438072,
					"longitud":-8.398935058,
					"alt_orto":12.522,
					"altura_elipsoidal":66.863,
					"huso":29.0
				}
			}`))
		case "/collections/red_ergnss/items":
			_, _ = w.Write([]byte(`{
				"type":"FeatureCollection",
				"numberMatched":2,
				"numberReturned":2,
				"features":[
					{
						"type":"Feature",
						"id":"RAEG",
						"geometry":{"type":"Point","coordinates":[-25.126369658,36.985671069]},
						"properties":{"nombre":"RAEGE Santa Maria","latitud":36.985671069,"longitud":-25.126369658}
					},
					{
						"type":"Feature",
						"id":"ACOR",
						"geometry":{"type":"Point","coordinates":[-8.398935058,43.36438072]},
						"properties":{"nombre":"A Coruña","nombre_prov":"A Coruña"}
					}
				]
			}`))
		case "/collections/red_nap/items/12":
			_, _ = w.Write([]byte(`{
				"type":"Feature",
				"id":12.0,
				"geometry":{"type":"Point","coordinates":[-1.61258615,42.828846792]},
				"properties":{"nombre":"NAPH421* (Villava)","nombre_prov":"Navarra","ortometrica":429.99656,"grupo":12}
			}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))

	// Exact ACOR with skipGeometry=true falls back to property coords and parses huso=29.0 as int 29.
	det, err := c.Station(context.Background(), "ergnss", "ACOR", true, false)
	if err != nil {
		t.Fatalf("Station ACOR failed: %v", err)
	}
	if det.Station.ID != "ACOR" || det.Station.UTMZone == nil || *det.Station.UTMZone != 29 {
		t.Fatalf("unexpected ACOR station: %+v", det.Station)
	}
	if det.Station.Latitude == nil || *det.Station.Latitude != 43.36438072 {
		t.Fatalf("expected fallback latitude from properties, got %+v", det.Station.Latitude)
	}

	// Azores RAEGE station should NOT emit false location warnings.
	list, err := c.Stations(context.Background(), StationQuery{Network: CollectionERGNSS}, true)
	if err != nil {
		t.Fatalf("Stations failed: %v", err)
	}
	if len(list.Stations) != 2 || len(list.Stations[0].Warnings) != 0 {
		t.Fatalf("expected 0 warnings for Azores RAEGE station, got %+v", list.Stations[0].Warnings)
	}

	// red_nap float-formatted id 12.0 normalizes cleanly to "12".
	nap, err := c.Station(context.Background(), CollectionREDNAP, "12", false, true)
	if err != nil {
		t.Fatalf("Station REDNAP 12 failed: %v", err)
	}
	if nap.Station.ID != "12" {
		t.Fatalf("expected ID '12', got %q", nap.Station.ID)
	}
}

func TestSearchToponymsSQLHardeningAndWKT(t *testing.T) {
	// Pre-I/O rejection of SQL injection / control / empty-after-folding queries.
	badQueries := []string{
		"", "   ", "---", "'''",
		"Madrid'; DROP TABLE users;--",
		`Madrid\`,
		"Madrid; SELECT 1",
		"Madrid /* comment */",
		"Madrid\x00test",
		"Madrid$1",
	}
	for _, bq := range badQueries {
		if _, err := ValidateToponymQuery(bq); err == nil {
			t.Errorf("ValidateToponymQuery(%q) unexpectedly succeeded", bq)
		}
	}

	var gotWhere string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != NGBESearchPath {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		var payload struct {
			Where string `json:"where"`
			Page  int    `json:"page"`
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			t.Fatalf("decode POST body: %v", err)
		}
		gotWhere = payload.Where
		_, _ = w.Write([]byte(`{
			"total":2,
			"page":1,
			"limit":800,
			"data":[
				{
					"id":1,
					"identificador_geografico":"O'Donnell",
					"provincias_nombre":"Madrid",
					"codigo_ngbe":"2.1.8",
					"geometry":"POINT(-3.675 40.421)"
				},
				{
					"id":2,
					"identificador_geografico":"O'Donnell Bad Geom",
					"provincias_nombre":"Madrid",
					"geometry":"INVALID_WKT"
				}
			]
		}`))
	}))
	defer srv.Close()

	c := NewClient(WithNGBESearchBaseURL(srv.URL), WithRetryDelay(0))
	res, err := c.SearchToponyms(context.Background(), ToponymSearchQuery{Query: "O'Donnell", Limit: 10})
	if err != nil {
		t.Fatalf("SearchToponyms failed: %v", err)
	}
	wantWhere := "( position(LOWER('O''Donnell') in LOWER(identificador_geografico)) > 0 )"
	if gotWhere != wantWhere {
		t.Fatalf("where = %q, want %q", gotWhere, wantWhere)
	}
	if res.Count != 2 {
		t.Fatalf("Count = %d, want 2", res.Count)
	}
	if res.Toponyms[0].Latitude == nil || *res.Toponyms[0].Latitude != 40.421 {
		t.Fatalf("expected parsed WKT latitude 40.421, got %+v", res.Toponyms[0].Latitude)
	}
	if res.Toponyms[1].Latitude != nil || len(res.Toponyms[1].Warnings) == 0 {
		t.Fatalf("expected nil coords + warning on invalid WKT, got lat=%v warnings=%v", res.Toponyms[1].Latitude, res.Toponyms[1].Warnings)
	}
}

func TestNearbyToponymsHaversineAndExactBounds(t *testing.T) {
	// Exact rational boundary check: 45.500000000000001 must fail (not round onto 45.5).
	if _, _, err := ValidateSpainCoordDecimals([]byte("45.500000000000001"), []byte("-3.7")); err == nil {
		t.Fatal("expected exact rational rejection for lat=45.500000000000001")
	}
	// Swapped lat/lon hint.
	_, _, err := ValidateSpainCoordDecimals([]byte("-3.7038"), []byte("40.4168"))
	if err == nil || !strings.Contains(err.Error(), "swap") {
		t.Fatalf("expected swapped-coordinate hint, got %v", err)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("skipGeometry") != "" {
			t.Errorf("namedplace must not send skipGeometry, got %q", r.URL.RawQuery)
		}
		_, _ = w.Write([]byte(`{
			"type":"FeatureCollection",
			"numberMatched":3,
			"numberReturned":3,
			"features":[
				{"type":"Feature","id":"far","geometry":{"type":"Point","coordinates":[-3.709,40.420]},"properties":{"etiqueta":"Far"}},
				{"type":"Feature","id":"near","geometry":{"type":"Point","coordinates":[-3.7033,40.4171]},"properties":{"etiqueta":"Sol"}},
				{"type":"Feature","id":"missing","geometry":null,"properties":{"etiqueta":"NoGeom"}}
			]
		}`))
	}))
	defer srv.Close()

	lat, lon, rad := 40.4168, -3.7038, 1000.0
	c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
	res, err := c.NearbyToponyms(context.Background(), NearbyToponymsQuery{
		Lat: &lat, Lon: &lon, RadiusM: &rad, Limit: 10,
	})
	if err != nil {
		t.Fatalf("NearbyToponyms failed: %v", err)
	}
	if res.Count != 2 {
		t.Fatalf("expected 2 in-radius toponyms, got %d (warnings=%v)", res.Count, res.Warnings)
	}
	if res.Toponyms[0].ID != "near" || res.Toponyms[1].ID != "far" {
		t.Fatalf("expected ascending distance order [near, far], got [%s, %s]", res.Toponyms[0].ID, res.Toponyms[1].ID)
	}
	if len(res.Warnings) == 0 || !strings.Contains(res.Warnings[0], "skipped 1") {
		t.Fatalf("expected missing-coordinate warning, got %v", res.Warnings)
	}
}

func TestStationsAllNetworksFilteringAndErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/collections/red_regente/items":
			off := r.URL.Query().Get("offset")
			if off == "" || off == "0" {
				_, _ = w.Write([]byte(`{
					"type":"FeatureCollection",
					"numberMatched":12,
					"numberReturned":2,
					"links":[{"rel":"next","href":"https://api-features.ign.es/collections/red_regente/items?offset=2"}],
					"features":[
						{"type":"Feature","id":55901,"geometry":{"type":"Point","coordinates":[-3.7095,40.4458]},"properties":{"nombre":"IGNE","municipio":"Madrid","provincia":"Madrid","cod_provincia":28,"cod_municipio":28079,"hoja":"0559","alt_orto":714.611,"alt_elip":766.919,"x_etrs89":439830.795,"y_etrs89":4477484.219,"huso":30,"resena":"https://datos-geodesia.ign.es/Red_Geodesica/Hoja0559/055901.pdf"}},
						{"type":"Feature","id":55902,"geometry":{"type":"Point","coordinates":[-3.68,40.42]},"properties":{"nombre":"SinProv"}}
					]
				}`))
			} else {
				// Return distinct IDs per offset to simulate a large multi-page collection hitting maxCandidatePages.
				_, _ = w.Write([]byte(`{
					"type":"FeatureCollection",
					"numberMatched":12,
					"numberReturned":2,
					"links":[{"rel":"next","href":"https://api-features.ign.es/collections/red_regente/items?offset=next"}],
					"features":[
						{"type":"Feature","id":"` + off + `a","geometry":{"type":"Point","coordinates":[-3.69,40.41]},"properties":{"nombre":"OtherA","provincia":"Toledo"}},
						{"type":"Feature","id":"` + off + `b","geometry":{"type":"Point","coordinates":[-3.67,40.43]},"properties":{"nombre":"OtherB","provincia":"Toledo"}}
					]
				}`))
			}
		case "/collections/red_roi/items":
			_, _ = w.Write([]byte(`{
				"type":"FeatureCollection",
				"numberMatched":1,
				"numberReturned":1,
				"features":[
					{"type":"Feature","id":130,"geometry":null,"properties":{"nombre":"NoCoords"}}
				]
			}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))

	// Province filter on truncated page emits both missing-province and truncation warnings.
	lat, lon, rad := 40.42, -3.70, 25.0
	res, err := c.Stations(context.Background(), StationQuery{
		Network:  CollectionREGENTE,
		Lat:      &lat,
		Lon:      &lon,
		RadiusKM: &rad,
		Province: "Madríd",
		Limit:    2,
	}, true)
	if err != nil {
		t.Fatalf("Stations REGENTE failed: %v", err)
	}
	if res.Count != 1 || !res.Truncated || res.Stations[0].ID != "55901" || res.Stations[0].DistanceKM == nil {
		t.Fatalf("unexpected REGENTE filtered result: %+v", res)
	}
	if len(res.Warnings) < 2 {
		t.Fatalf("expected truncation + missing-province warnings, got %v", res.Warnings)
	}

	// All features missing coordinates during point+radius query must fail with UpstreamError.
	_, err = c.Stations(context.Background(), StationQuery{
		Network:  CollectionROI,
		Lat:      &lat,
		Lon:      &lon,
		RadiusKM: &rad,
		Limit:    10,
	}, true)
	if err == nil {
		t.Fatal("expected UpstreamError when all stations lack coordinates")
	}
	var ue *UpstreamError
	if !errors.As(err, &ue) {
		t.Fatalf("expected UpstreamError, got %T: %v", err, err)
	}
}

func TestBBoxAndRetryAfterEdgeCases(t *testing.T) {
	if _, err := ParseBBoxString("40.3,-3.8,40.5,-3.6", MaxToponymBBoxSpanDeg); err == nil || !strings.Contains(err.Error(), "swap") {
		t.Fatalf("expected swapped bbox hint, got %v", err)
	}
	if _, err := ParseBBoxString("-4.0,40.0,-3.0,41.0", MaxToponymBBoxSpanDeg); err == nil || !strings.Contains(err.Error(), "exceeds maximum safe span") {
		t.Fatalf("expected oversized span error, got %v", err)
	}
	if _, _, ok := ParseWKTPoint("POINT Z (-7.869 43.772 10)"); !ok {
		t.Fatal("expected POINT Z WKT to parse")
	}
	if _, _, ok := ParseWKTPoint("LINESTRING(0 0, 1 1)"); ok {
		t.Fatal("expected LINESTRING to be rejected by ParseWKTPoint")
	}

	now := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
	if _, wait, ok := parseRetryAfterHeaders([]string{"Thu, 17 Dec 2026 12:00:03 GMT"}, now); !ok || wait != 3*time.Second {
		t.Fatalf("expected 3s HTTP-date Retry-After, got ok=%v wait=%v", ok, wait)
	}
	if _, _, ok := parseRetryAfterHeaders([]string{"Thu, 17 Dec 2026 12:01:00 GMT"}, now); ok {
		t.Fatal("expected HTTP-date Retry-After > 5s to fail closed")
	}
}

func TestLiveIGNGeodesia(t *testing.T) {
	if os.Getenv("IGN_GEODESIA_LIVE") != "1" {
		t.Skip("set IGN_GEODESIA_LIVE=1 to run live IGN Geodesia & NGBE tests")
	}

	c := NewClient()
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	t.Run("networks excludes administrative and nuc", func(t *testing.T) {
		res, err := c.Networks(ctx)
		if err != nil {
			t.Fatalf("Networks live failed: %v", err)
		}
		if res.Count != 6 {
			t.Fatalf("expected 6 supported networks, got %d", res.Count)
		}
	})

	t.Run("red_ergnss ACOR exact lookup", func(t *testing.T) {
		res, err := c.Station(ctx, CollectionERGNSS, "ACOR", false, true)
		if err != nil {
			t.Fatalf("Station ACOR live failed: %v", err)
		}
		if res.Station.ID != "ACOR" || res.Station.Latitude == nil || res.Station.Longitude == nil {
			t.Fatalf("unexpected ACOR station: %+v", res.Station)
		}
	})

	t.Run("red_regente Madrid bbox", func(t *testing.T) {
		b := BBox{MinLon: -3.75, MinLat: 40.38, MaxLon: -3.65, MaxLat: 40.45}
		res, err := c.Stations(ctx, StationQuery{Network: CollectionREGENTE, BBox: &b, Limit: 5}, true)
		if err != nil {
			t.Fatalf("red_regente Madrid live failed: %v", err)
		}
		if res.Count < 1 {
			t.Fatalf("expected >= 1 REGENTE vertex in Madrid bbox, got %d", res.Count)
		}
	})

	t.Run("red_mareografos live", func(t *testing.T) {
		res, err := c.TideGauges(ctx, TideGaugeQuery{Limit: 20})
		if err != nil {
			t.Fatalf("TideGauges live failed: %v", err)
		}
		if res.Count < 5 {
			t.Fatalf("expected >= 5 tide gauges, got %d", res.Count)
		}
	})

	t.Run("toponyms-near Puerta del Sol", func(t *testing.T) {
		lat, lon, rad := 40.4168, -3.7038, 1000.0
		res, err := c.NearbyToponyms(ctx, NearbyToponymsQuery{Lat: &lat, Lon: &lon, RadiusM: &rad, Limit: 10})
		if err != nil {
			t.Fatalf("NearbyToponyms Sol live failed: %v", err)
		}
		if res.Count < 1 || res.Toponyms[0].DistanceM == nil {
			t.Fatalf("expected nearby toponyms with distances near Sol, got %+v", res)
		}
	})

	t.Run("H01 and H02 live boundary regressions (ACOR 1km, Sol 1000m, Sol 900m limit 1)", func(t *testing.T) {
		// H01: ACOR at 999.724m north of (43.35539, -8.398935058) within 1 km.
		latA, lonA, radKM := 43.35539, -8.398935058, 1.0
		stRes, err := c.Stations(ctx, StationQuery{Network: CollectionERGNSS, Lat: &latA, Lon: &lonA, RadiusKM: &radKM, Limit: 200}, true)
		if err != nil {
			t.Fatalf("H01 ACOR 1km live failed: %v", err)
		}
		foundACOR := false
		for _, s := range stRes.Stations {
			if s.ID == "ACOR" {
				foundACOR = true
				break
			}
		}
		if !foundACOR {
			t.Fatalf("H01 live regression: ACOR (999.724m) excluded from 1km radius search (got %+v)", stRes.Stations)
		}

		// H01: Sol (ID 2085074) at 999.644m north of (40.408124428, -3.70330768099996) within 1000m.
		latS, lonS, radM := 40.408124428, -3.70330768099996, 1000.0
		npRes, err := c.NearbyToponyms(ctx, NearbyToponymsQuery{Lat: &latS, Lon: &lonS, RadiusM: &radM, Limit: 200})
		if err != nil {
			t.Fatalf("H01 Sol 1000m live failed: %v", err)
		}
		foundSol := false
		for _, item := range npRes.Toponyms {
			if item.ID == "2085074" {
				foundSol = true
				break
			}
		}
		if !foundSol {
			t.Fatalf("H01 live regression: Sol 2085074 (999.644m) excluded from 1000m search (count=%d)", npRes.Count)
		}

		// H02: Puerta del Sol 900m with limit=1 must return nearest (~38.4m), NOT 0 matches!
		latP, lonP, rad900 := 40.4168, -3.7038, 900.0
		lim1Res, err := c.NearbyToponyms(ctx, NearbyToponymsQuery{Lat: &latP, Lon: &lonP, RadiusM: &rad900, Limit: 1})
		if err != nil {
			t.Fatalf("H02 Sol 900m limit=1 live failed: %v", err)
		}
		if lim1Res.Count != 1 || lim1Res.Toponyms[0].DistanceM == nil || *lim1Res.Toponyms[0].DistanceM > 100.0 {
			t.Fatalf("H02 live regression: expected nearest Sol toponym (<100m) with limit=1, got count=%d items=%+v", lim1Res.Count, lim1Res.Toponyms)
		}
	})

	t.Run("NGBE search Cabo Ortegal", func(t *testing.T) {
		res, err := c.SearchToponyms(ctx, ToponymSearchQuery{Query: "Cabo Ortegal", Limit: 10})
		if err != nil {
			t.Fatalf("SearchToponyms Cabo Ortegal live failed: %v", err)
		}
		if res.Count < 1 {
			t.Fatalf("expected >= 1 NGBE match for Cabo Ortegal, got %d", res.Count)
		}
		found := false
		for _, item := range res.Toponyms {
			if strings.Contains(strings.ToLower(item.Name), "cabo ortegal") {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("expected Cabo Ortegal in results, got %+v", res.Toponyms)
		}
	})
}
