package geodesia

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// H01: Spherical search envelope must include points accepted by HaversineMeters.
func TestAuditH01SphericalEnvelopeIncludesBoundaryPoints(t *testing.T) {
	cases := []struct {
		name      string
		centerLat float64
		centerLon float64
		targetLat float64
		targetLon float64
		radiusM   float64
		minM      float64
		maxM      float64
		maxSpan   float64
	}{
		{
			name:      "ACOR north 1km boundary (999.724m)",
			centerLat: 43.35539,
			centerLon: -8.398935058,
			targetLat: 43.36438072,
			targetLon: -8.398935058,
			radiusM:   1000.0,
			minM:      MinStationRadiusKM * 1000.0,
			maxM:      MaxStationRadiusKM * 1000.0,
			maxSpan:   MaxStationBBoxSpanDeg,
		},
		{
			name:      "Sol north 1000m boundary (999.644m)",
			centerLat: 40.408124428,
			centerLon: -3.70330768099996,
			targetLat: 40.417114428,
			targetLon: -3.70330768099996,
			radiusM:   1000.0,
			minM:      MinToponymRadiusM,
			maxM:      MaxToponymRadiusM,
			maxSpan:   MaxToponymBBoxSpanDeg,
		},
		{
			name:      "East boundary at 43N 10km",
			centerLat: 43.0,
			centerLon: -4.0,
			targetLat: 43.0,
			targetLon: -3.87725, // ~9997m east
			radiusM:   10000.0,
			minM:      MinStationRadiusKM * 1000.0,
			maxM:      MaxStationRadiusKM * 1000.0,
			maxSpan:   MaxStationBBoxSpanDeg,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dist := HaversineMeters(tc.centerLat, tc.centerLon, tc.targetLat, tc.targetLon)
			if dist > tc.radiusM {
				t.Fatalf("fixture sanity failed: dist=%.3fm > radius=%.3fm", dist, tc.radiusM)
			}
			b, err := BBoxFromPointRadiusMeters(tc.centerLat, tc.centerLon, tc.radiusM, tc.minM, tc.maxM, tc.maxSpan)
			if err != nil {
				t.Fatalf("BBoxFromPointRadiusMeters failed: %v", err)
			}
			if tc.targetLat < b.MinLat || tc.targetLat > b.MaxLat || tc.targetLon < b.MinLon || tc.targetLon > b.MaxLon {
				t.Fatalf("envelope %+v excluded in-radius point (%.9f, %.9f) at dist=%.3fm", b, tc.targetLat, tc.targetLon, dist)
			}
		})
	}
}

// H02: Applying user limit after bounded candidate gathering prevents false absence and wrong nearest.
func TestAuditH02LimitAppliedAfterFilteringAndRanking(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/collections/namedplace/items":
			lim, _ := strconv.Atoi(r.URL.Query().Get("limit"))
			if lim < 200 {
				t.Errorf("expected candidate gathering limit=200, got %d", lim)
			}
			// First feature is outside 900m radius; second is 38m away; third is 954m away.
			_, _ = w.Write([]byte(`{
				"type":"FeatureCollection",
				"numberMatched":3,
				"numberReturned":3,
				"features":[
					{"type":"Feature","id":"far_out","geometry":{"type":"Point","coordinates":[-3.715,40.425]},"properties":{"etiqueta":"FarOut"}},
					{"type":"Feature","id":"salesas","geometry":{"type":"Point","coordinates":[-3.694,40.421]},"properties":{"etiqueta":"Salesas"}},
					{"type":"Feature","id":"sol","geometry":{"type":"Point","coordinates":[-3.7034,40.4169]},"properties":{"etiqueta":"Puerta del Sol"}}
				]
			}`))
		case "/collections/red_ergnss/items":
			_, _ = w.Write([]byte(`{
				"type":"FeatureCollection",
				"numberMatched":2,
				"numberReturned":2,
				"features":[
					{"type":"Feature","id":"BCN1","geometry":{"type":"Point","coordinates":[2.17,41.38]},"properties":{"nombre":"Barcelona","nombre_prov":"Barcelona"}},
					{"type":"Feature","id":"MAD1","geometry":{"type":"Point","coordinates":[-3.70,40.42]},"properties":{"nombre":"Madrid","nombre_prov":"Madrid"}}
				]
			}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
	lat, lon, rad := 40.4168, -3.7038, 900.0
	res, err := c.NearbyToponyms(context.Background(), NearbyToponymsQuery{
		Lat: &lat, Lon: &lon, RadiusM: &rad, Limit: 1,
	})
	if err != nil {
		t.Fatalf("NearbyToponyms failed: %v", err)
	}
	if res.Count != 1 || res.Toponyms[0].ID != "sol" {
		t.Fatalf("expected nearest match 'sol' with limit=1, got count=%d items=%+v", res.Count, res.Toponyms)
	}

	// Province filter with limit=1 must not return 0 just because row 1 is Barcelona.
	stRes, err := c.Stations(context.Background(), StationQuery{
		Network:  CollectionERGNSS,
		Province: "Madrid",
		Limit:    1,
	}, true)
	if err != nil {
		t.Fatalf("Stations province failed: %v", err)
	}
	if stRes.Count != 1 || stRes.Stations[0].ID != "MAD1" {
		t.Fatalf("expected MAD1 match with province filter and limit=1, got %+v", stRes.Stations)
	}
}

// H03 + M07: Logical pagination across 800-row viewer pages traverses all IDs once without skipping.
func TestAuditH03ViewerPaginationTraversesAllRowsAndM07Validation(t *testing.T) {
	// Simulate 3 upstream pages of sizes 800, 800, 569 = 2169 total distinct IDs.
	const totalRows = 2169
	const upPageSize = 800

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Where string `json:"where"`
			Page  int    `json:"page"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Fatalf("decode body: %v", err)
		}
		start := (req.Page - 1) * upPageSize
		end := start + upPageSize
		if end > totalRows {
			end = totalRows
		}
		if start >= totalRows {
			_, _ = fmt.Fprintf(w, `{"total":%d,"page":%d,"limit":%d,"data":[]}`, totalRows, req.Page, upPageSize)
			return
		}
		var sb strings.Builder
		fmt.Fprintf(&sb, `{"total":%d,"page":%d,"limit":%d,"data":[`, totalRows, req.Page, upPageSize)
		for i := start; i < end; i++ {
			if i > start {
				sb.WriteByte(',')
			}
			prov := "Madrid"
			if i%2 == 0 {
				prov = "Granada"
			}
			fmt.Fprintf(&sb, `{"id":%d,"identificador_geografico":"Santa Maria %d","provincias_nombre":"%s","geometry":"POINT(-3.70 40.42)"}`, i+1, i+1, prov)
		}
		sb.WriteString(`]}`)
		_, _ = w.Write([]byte(sb.String()))
	}))
	defer srv.Close()

	c := NewClient(WithNGBESearchBaseURL(srv.URL), WithRetryDelay(0))

	// Traverse all 2169 unfiltered rows with limit=200.
	seen := make(map[string]bool)
	page := 1
	for {
		res, err := c.SearchToponyms(context.Background(), ToponymSearchQuery{
			Query: "Santa Maria",
			Page:  page,
			Limit: 200,
		})
		if err != nil {
			t.Fatalf("page %d failed: %v", page, err)
		}
		for _, item := range res.Toponyms {
			if seen[item.ID] {
				t.Fatalf("duplicate ID %s on page %d", item.ID, page)
			}
			seen[item.ID] = true
		}
		if !res.Truncated {
			break
		}
		page++
		if page > 20 {
			t.Fatal("pagination loop exceeded expected page count")
		}
	}
	if len(seen) != totalRows {
		t.Fatalf("traversed %d distinct IDs, want %d", len(seen), totalRows)
	}
	if !seen["201"] {
		t.Fatal("row 201 was skipped")
	}

	// Traverse all province-filtered ("Granada") rows across the 3 upstream pages with limit=200.
	// Granada appears on even indices 0, 2, 4, ... (1085 of 2169 rows).
	seenProv := make(map[string]bool)
	page = 1
	for {
		res, err := c.SearchToponyms(context.Background(), ToponymSearchQuery{
			Query:    "Santa Maria",
			Province: "Granada",
			Page:     page,
			Limit:    200,
		})
		if err != nil {
			t.Fatalf("province page %d failed: %v", page, err)
		}
		for _, item := range res.Toponyms {
			if seenProv[item.ID] {
				t.Fatalf("duplicate province-filtered ID %s on page %d", item.ID, page)
			}
			seenProv[item.ID] = true
		}
		if !res.Truncated {
			break
		}
		page++
		if page > 20 {
			t.Fatal("province pagination loop exceeded expected page count")
		}
	}
	wantGranada := (totalRows + 1) / 2
	if len(seenProv) != wantGranada {
		t.Fatalf("traversed %d distinct Granada IDs, want %d", len(seenProv), wantGranada)
	}

	// M07: Sierra Nevada with province Granada returning all 14 of 22 rows must NOT report Truncated=true.
	sierraSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var sb strings.Builder
		sb.WriteString(`{"total":22,"page":1,"limit":800,"data":[`)
		for i := 0; i < 22; i++ {
			if i > 0 {
				sb.WriteByte(',')
			}
			prov := "Almería"
			if i < 14 {
				prov = "Granada"
			}
			fmt.Fprintf(&sb, `{"id":%d,"identificador_geografico":"Sierra Nevada %d","provincias_nombre":"%s","geometry":"POINT(-3.40 37.05)"}`, i+1, i+1, prov)
		}
		sb.WriteString(`]}`)
		_, _ = w.Write([]byte(sb.String()))
	}))
	defer sierraSrv.Close()

	cs := NewClient(WithNGBESearchBaseURL(sierraSrv.URL), WithRetryDelay(0))
	sRes, err := cs.SearchToponyms(context.Background(), ToponymSearchQuery{Query: "Sierra Nevada", Province: "Granada", Limit: 200})
	if err != nil {
		t.Fatalf("Sierra Nevada province search failed: %v", err)
	}
	if sRes.Count != 14 || sRes.Truncated {
		t.Fatalf("expected Count=14 Truncated=false, got Count=%d Truncated=%v warnings=%v", sRes.Count, sRes.Truncated, sRes.Warnings)
	}

	// M07: Contradictory viewer metadata must fail.
	badViewerBodies := []struct {
		name string
		page int
		body string
	}{
		{name: "page mismatch", page: 5, body: `{"total":1000,"page":1,"limit":800,"data":[{"id":1,"identificador_geografico":"A","geometry":"POINT(-3.7 40.4)"}]}`},
		{name: "page zero", page: 1, body: `{"total":1,"page":0,"limit":800,"data":[{"id":1,"identificador_geografico":"A","geometry":"POINT(-3.7 40.4)"}]}`},
		{name: "limit zero", page: 1, body: `{"total":1,"page":1,"limit":0,"data":[{"id":1,"identificador_geografico":"A","geometry":"POINT(-3.7 40.4)"}]}`},
		{name: "rows exceed limit", page: 1, body: `{"total":2,"page":1,"limit":1,"data":[{"id":1,"identificador_geografico":"A","geometry":"POINT(-3.7 40.4)"},{"id":2,"identificador_geografico":"B","geometry":"POINT(-3.7 40.4)"}]}`},
		{name: "empty first page with positive total", page: 1, body: `{"total":5,"page":1,"limit":800,"data":[]}`},
	}
	for _, tc := range badViewerBodies {
		t.Run("M07_"+tc.name, func(t *testing.T) {
			badSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(tc.body))
			}))
			defer badSrv.Close()
			bc := NewClient(WithNGBESearchBaseURL(badSrv.URL), WithRetryDelay(0))
			if _, err := bc.SearchToponyms(context.Background(), ToponymSearchQuery{Query: "Madrid", Page: tc.page, Limit: 200}); err == nil {
				t.Fatalf("expected UpstreamError for %s, got nil", tc.name)
			}
		})
	}
}

// M01: Coordinate provenance & Content-Crs validation.
func TestAuditM01CoordinateProvenanceAndContentCRS(t *testing.T) {
	// Incompatible Content-Crs header (EPSG:3857) must fail.
	badCRSSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Crs", "<http://www.opengis.net/def/crs/EPSG/0/3857>")
		_, _ = w.Write([]byte(`{"type":"Feature","id":"ACOR","geometry":{"type":"Point","coordinates":[-8.39,43.36]},"properties":{"nombre":"ACOR"}}`))
	}))
	defer badCRSSrv.Close()

	c := NewClient(WithBaseURL(badCRSSrv.URL), WithRetryDelay(0))
	if _, err := c.Station(context.Background(), CollectionERGNSS, "ACOR", false, true); err == nil {
		t.Fatal("expected UpstreamError for incompatible Content-Crs EPSG:3857")
	}

	// Native property fallback must record coordinate_source and coordinate_crs honestly.
	fallbackSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"type":"Feature","id":"108830","geometry":null,"properties":{"nombre":"La Quinta","lat_etrs89":28.43,"long_etrs89":-16.49,"alt_orto":265.403,"alt_elip":312.713}}`))
	}))
	defer fallbackSrv.Close()

	cf := NewClient(WithBaseURL(fallbackSrv.URL), WithRetryDelay(0))
	det, err := cf.Station(context.Background(), CollectionREGENTE, "108830", true, true)
	if err != nil {
		t.Fatalf("Station fallback failed: %v", err)
	}
	if det.Station.CoordinateSource != "properties_fallback" {
		t.Fatalf("CoordinateSource = %q, want properties_fallback", det.Station.CoordinateSource)
	}
	if det.Station.CoordinateCRS == "" || strings.Contains(strings.ToUpper(det.Station.CoordinateCRS), "WGS84") {
		t.Fatalf("CoordinateCRS should honestly identify untransformed native properties, got %q", det.Station.CoordinateCRS)
	}
}

// M02: Out-of-bbox points must not pass silently; swapped namedplace/viewer coords warn; geometry vs property conflict warns.
func TestAuditM02OutOfBBoxAndCoordinateContradictions(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/collections/red_ergnss/items":
			// A Coruña (-8.4, 43.36) returned for Madrid bbox [-3.8,40.3,-3.6,40.5]
			_, _ = w.Write([]byte(`{
				"type":"FeatureCollection","numberMatched":1,"numberReturned":1,
				"features":[{"type":"Feature","id":"ACOR","geometry":{"type":"Point","coordinates":[-8.4,43.36]},"properties":{"nombre":"A Coruña"}}]
			}`))
		case "/collections/namedplace/items":
			_, _ = w.Write([]byte(`{
				"type":"FeatureCollection","numberMatched":1,"numberReturned":1,
				"features":[{"type":"Feature","id":"1","geometry":{"type":"Point","coordinates":[-8.4,43.36]},"properties":{"etiqueta":"Coruña"}}]
			}`))
		case "/collections/red_ergnss/items/CONFLICT":
			// Geometry in Madrid, properties in A Coruña
			_, _ = w.Write([]byte(`{
				"type":"Feature","id":"CONFLICT",
				"geometry":{"type":"Point","coordinates":[-3.70,40.42]},
				"properties":{"nombre":"Conflict","latitud":43.36,"longitud":-8.40}
			}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
	madrid := BBox{MinLon: -3.8, MinLat: 40.3, MaxLon: -3.6, MaxLat: 40.5}

	if _, err := c.Stations(context.Background(), StationQuery{Network: CollectionERGNSS, BBox: &madrid, Limit: 10}, true); err == nil {
		t.Fatal("expected error when all returned stations lie outside requested bbox")
	}
	if _, err := c.NearbyToponyms(context.Background(), NearbyToponymsQuery{BBox: &madrid, Limit: 10}); err == nil {
		t.Fatal("expected error when all returned namedplace features lie outside requested bbox")
	}

	det, err := c.Station(context.Background(), CollectionERGNSS, "CONFLICT", false, true)
	if err != nil {
		t.Fatalf("Station CONFLICT failed: %v", err)
	}
	foundConflictWarn := false
	for _, w := range det.Station.Warnings {
		if strings.Contains(strings.ToLower(w), "disagree") {
			foundConflictWarn = true
		}
	}
	if !foundConflictWarn {
		t.Fatalf("expected geometry vs property disagreement warning, got %v", det.Station.Warnings)
	}
}

// M03: Empty viewer rows, missing coords in bbox, partial property axes, wrong-typed IDs.
func TestAuditM03EmptyAndUnlocatableRecords(t *testing.T) {
	// Viewer {"data":[{}]} must fail as unusable.
	emptyViewerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"total":1,"page":1,"limit":800,"data":[{}]}`))
	}))
	defer emptyViewerSrv.Close()
	cv := NewClient(WithNGBESearchBaseURL(emptyViewerSrv.URL), WithRetryDelay(0))
	if _, err := cv.SearchToponyms(context.Background(), ToponymSearchQuery{Query: "Madrid"}); err == nil {
		t.Fatal("expected UpstreamError for viewer {\"data\":[{}]}")
	}

	// Null-geometry station with only one property axis & wrong-typed ID must emit warnings.
	partialSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{
			"type":"FeatureCollection","numberMatched":1,"numberReturned":1,
			"features":[{"type":"Feature","id":{"bad":true},"geometry":null,"properties":{"nombre":"Partial","latitud":40.42}}]
		}`))
	}))
	defer partialSrv.Close()
	cp := NewClient(WithBaseURL(partialSrv.URL), WithRetryDelay(0))
	res, err := cp.Stations(context.Background(), StationQuery{Network: CollectionERGNSS, Limit: 10}, true)
	if err != nil {
		t.Fatalf("Stations partial failed: %v", err)
	}
	if len(res.Stations[0].Warnings) < 2 {
		t.Fatalf("expected warnings for wrong-typed id, partial axis, and missing coordinates, got %v", res.Stations[0].Warnings)
	}
}

// M04 + L07: Exact case-sensitive IDs, no raw URL reflection, collection link contradiction, duplicate IDs.
func TestAuditM04ExactIdentityCollectionLinksAndL07Redaction(t *testing.T) {
	cases := []struct {
		name      string
		reqID     string
		respID    string
		linksJSON string
	}{
		{name: "lowercase acor rejected for ACOR", reqID: "ACOR", respID: `"acor"`},
		{name: "space-padded ID rejected", reqID: "ACOR", respID: `" ACOR "`},
		{name: "Kelvin sign rejected for ACORK", reqID: "ACORK", respID: `"ACOR\u212a"`},
		{name: "contradictory collection link rejected", reqID: "ACOR", respID: `"ACOR"`, linksJSON: `,"links":[{"rel":"collection","href":"https://api-features.ign.es/collections/red_roi?f=json"}]`},
		{name: "URL in mismatched ID redacted (L07)", reqID: "ACOR", respID: `"https://evil.example/secret?token=123"`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = fmt.Fprintf(w, `{"type":"Feature","id":%s,"geometry":{"type":"Point","coordinates":[-8.39,43.36]},"properties":{"nombre":"ACOR"}%s}`, tc.respID, tc.linksJSON)
			}))
			defer srv.Close()

			c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
			_, err := c.Station(context.Background(), CollectionERGNSS, tc.reqID, false, true)
			if err == nil {
				t.Fatalf("expected UpstreamError for %s", tc.name)
			}
			if strings.Contains(err.Error(), "evil.example") || strings.Contains(err.Error(), "token=123") {
				t.Fatalf("L07: error reflected arbitrary upstream ID URL: %q", err.Error())
			}
		})
	}

	// Duplicate feature ID in FeatureCollection rejected.
	dupFeatSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{
			"type":"FeatureCollection","numberMatched":2,"numberReturned":2,
			"features":[
				{"type":"Feature","id":"ACOR","geometry":{"type":"Point","coordinates":[-8.39,43.36]},"properties":{"nombre":"A"}},
				{"type":"Feature","id":"ACOR","geometry":{"type":"Point","coordinates":[-8.39,43.36]},"properties":{"nombre":"B"}}
			]
		}`))
	}))
	defer dupFeatSrv.Close()
	if _, err := NewClient(WithBaseURL(dupFeatSrv.URL), WithRetryDelay(0)).Stations(context.Background(), StationQuery{Network: CollectionERGNSS}, true); err == nil {
		t.Fatal("expected UpstreamError on duplicate feature IDs")
	}

	// Duplicate collection ID in /collections rejected.
	dupColSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"collections":[{"id":"red_ergnss","title":"A"},{"id":"red_ergnss","title":"B"}]}`))
	}))
	defer dupColSrv.Close()
	if _, err := NewClient(WithBaseURL(dupColSrv.URL), WithRetryDelay(0)).Networks(context.Background()); err == nil {
		t.Fatal("expected UpstreamError on duplicate collection IDs")
	}
}

// M05: Distance ranking must use unrounded distance, not display-rounded values.
func TestAuditM05UnroundedDistanceRanking(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/collections/red_ergnss/items":
			// Center (40.0, -3.0): A is ~1.45m north, Z is ~0.61m north (both round to 0.001 km!).
			_, _ = w.Write([]byte(`{
				"type":"FeatureCollection","numberMatched":2,"numberReturned":2,
				"features":[
					{"type":"Feature","id":"A","geometry":{"type":"Point","coordinates":[-3.0,40.000013]},"properties":{"nombre":"A"}},
					{"type":"Feature","id":"Z","geometry":{"type":"Point","coordinates":[-3.0,40.0000055]},"properties":{"nombre":"Z"}}
				]
			}`))
		case "/collections/namedplace/items":
			// Center (40.0, -3.0): A is ~0.54m north, Z is ~0.46m north (both round to 0.5m!).
			_, _ = w.Write([]byte(`{
				"type":"FeatureCollection","numberMatched":2,"numberReturned":2,
				"features":[
					{"type":"Feature","id":"A","geometry":{"type":"Point","coordinates":[-3.0,40.00000485]},"properties":{"etiqueta":"A"}},
					{"type":"Feature","id":"Z","geometry":{"type":"Point","coordinates":[-3.0,40.00000414]},"properties":{"etiqueta":"Z"}}
				]
			}`))
		}
	}))
	defer srv.Close()

	c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
	lat, lon, radKM, radM := 40.0, -3.0, 1.0, 100.0

	stRes, err := c.Stations(context.Background(), StationQuery{Network: CollectionERGNSS, Lat: &lat, Lon: &lon, RadiusKM: &radKM, Limit: 10}, true)
	if err != nil {
		t.Fatalf("Stations failed: %v", err)
	}
	if stRes.Count != 2 || stRes.Stations[0].ID != "Z" || stRes.Stations[1].ID != "A" {
		t.Fatalf("expected unrounded distance order [Z, A], got [%s, %s]", stRes.Stations[0].ID, stRes.Stations[1].ID)
	}

	npRes, err := c.NearbyToponyms(context.Background(), NearbyToponymsQuery{Lat: &lat, Lon: &lon, RadiusM: &radM, Limit: 10})
	if err != nil {
		t.Fatalf("NearbyToponyms failed: %v", err)
	}
	if npRes.Count != 2 || npRes.Toponyms[0].ID != "Z" || npRes.Toponyms[1].ID != "A" {
		t.Fatalf("expected unrounded distance order [Z, A], got [%s, %s]", npRes.Toponyms[0].ID, npRes.Toponyms[1].ID)
	}
	// Display consistency: both are 0.5 m -> both must have identical DistanceKM (0.0005 km).
	if *npRes.Toponyms[0].DistanceKM != *npRes.Toponyms[1].DistanceKM {
		t.Fatalf("inconsistent distance_km for identical rounded distance_m: %v vs %v", *npRes.Toponyms[0].DistanceKM, *npRes.Toponyms[1].DistanceKM)
	}
}

// M06: Offset-aware truncation, empty middle page rejection, unknown completeness on full page,
// actionable rel=next href check, and absent counts on exact item wrappers.
func TestAuditM06OGCMetadataAndTruncation(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/collections/red_ergnss/items/ACOR":
			_, _ = w.Write([]byte(`{"type":"Feature","id":"ACOR","geometry":{"type":"Point","coordinates":[-8.39,43.36]},"properties":{"nombre":"ACOR"}}`))
		case "/collections/red_ergnss/items":
			off := r.URL.Query().Get("offset")
			switch off {
			case "30": // Last page: offset 30, matched 31, returned 1 -> NOT truncated!
				_, _ = w.Write([]byte(`{"type":"FeatureCollection","numberMatched":31,"numberReturned":1,"features":[{"type":"Feature","id":"LAST","geometry":{"type":"Point","coordinates":[-8.39,43.36]},"properties":{"nombre":"Last"}}]}`))
			case "10": // Past end: offset 10, matched 7, returned 0 -> NOT truncated!
				_, _ = w.Write([]byte(`{"type":"FeatureCollection","numberMatched":7,"numberReturned":0,"features":[]}`))
			case "1": // Empty middle page: offset 1, matched 5, returned 0 -> ERROR!
				_, _ = w.Write([]byte(`{"type":"FeatureCollection","numberMatched":5,"numberReturned":0,"features":[]}`))
			default:
				// Full page without numberMatched and with empty-href next link -> completeness unknown!
				_, _ = w.Write([]byte(`{"type":"FeatureCollection","links":[{"rel":"next","href":""}],"features":[{"type":"Feature","id":"ONE","geometry":{"type":"Point","coordinates":[-8.39,43.36]},"properties":{"nombre":"One"}}]}`))
			}
		}
	}))
	defer srv.Close()

	c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))

	// Exact item via Stations(id) must NOT fabricate NumberMatched/NumberReturned.
	idRes, err := c.Stations(context.Background(), StationQuery{Network: CollectionERGNSS, ID: "ACOR"}, true)
	if err != nil {
		t.Fatalf("Stations(id) failed: %v", err)
	}
	if idRes.NumberMatched != nil || idRes.NumberReturned != nil || idRes.Count != 1 {
		t.Fatalf("exact item wrapper must leave upstream counts nil, got matched=%v returned=%v count=%d", idRes.NumberMatched, idRes.NumberReturned, idRes.Count)
	}

	// Offset 30 of 31 with 1 feature -> NOT truncated, HasMore=false.
	lastRes, err := c.Stations(context.Background(), StationQuery{Network: CollectionERGNSS, Offset: 30, Limit: 10}, true)
	if err != nil {
		t.Fatalf("offset 30 failed: %v", err)
	}
	if lastRes.Truncated {
		t.Fatalf("offset 30 of 31 returning 1 should not be truncated: warnings=%v", lastRes.Warnings)
	}

	// Offset 10 of 7 with 0 features -> NOT truncated.
	pastRes, err := c.Stations(context.Background(), StationQuery{Network: CollectionERGNSS, Offset: 10, Limit: 10}, true)
	if err != nil {
		t.Fatalf("offset 10 failed: %v", err)
	}
	if pastRes.Truncated {
		t.Fatalf("offset 10 past matched=7 should not be truncated: warnings=%v", pastRes.Warnings)
	}

	// Empty middle page (offset 1 of matched 5) -> UpstreamError.
	if _, err := c.Stations(context.Background(), StationQuery{Network: CollectionERGNSS, Offset: 1, Limit: 10}, true); err == nil {
		t.Fatal("expected UpstreamError for empty middle page")
	}

	// Full page without numberMatched and empty-href rel=next -> completeness must be "unknown".
	fullRes, err := c.Stations(context.Background(), StationQuery{Network: CollectionERGNSS, Limit: 1}, true)
	if err != nil {
		t.Fatalf("full page failed: %v", err)
	}
	if fullRes.Completeness != "unknown" {
		t.Fatalf("expected Completeness='unknown' on full page without numberMatched/valid next, got %q (warnings=%v)", fullRes.Completeness, fullRes.Warnings)
	}
}

// M08: Reserved property/viewer keys reject case-variant aliases.
func TestAuditM08ReservedPropertyCaseVariantRejected(t *testing.T) {
	cases := []struct {
		name     string
		isViewer bool
		body     string
	}{
		{
			name: "station Nombre case alias",
			body: `{"type":"Feature","id":"ACOR","geometry":{"type":"Point","coordinates":[-8.39,43.36]},"properties":{"nombre":"A","Nombre":"B"}}`,
		},
		{
			name: "station ALT_ORTO case alias",
			body: `{"type":"Feature","id":"ACOR","geometry":{"type":"Point","coordinates":[-8.39,43.36]},"properties":{"nombre":"A","alt_orto":11,"ALT_ORTO":12}}`,
		},
		{
			name:     "viewer ID case alias",
			isViewer: true,
			body:     `{"total":1,"page":1,"limit":800,"data":[{"id":1,"ID":2,"identificador_geografico":"A","geometry":"POINT(-3.7 40.4)"}]}`,
		},
		{
			name:     "viewer GEOMETRY case alias",
			isViewer: true,
			body:     `{"total":1,"page":1,"limit":800,"data":[{"id":1,"identificador_geografico":"A","GEOMETRY":"POINT(-3.7 40.4)"}]}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()
			c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
			var err error
			if tc.isViewer {
				_, err = c.SearchToponyms(context.Background(), ToponymSearchQuery{Query: "A"})
			} else {
				_, err = c.Station(context.Background(), CollectionERGNSS, "ACOR", false, true)
			}
			if err == nil {
				t.Fatalf("expected UpstreamError for %s, got nil", tc.name)
			}
		})
	}
}

// M09: Redirect guard rejects malformed query pairs, semicolons, and encoded path separators/dot segments.
func TestAuditM09RedirectWireRouteAndQueryParity(t *testing.T) {
	cases := []struct {
		name     string
		location string
	}{
		{name: "malformed percent escape in query", location: "/collections?f=json&extra=%ZZ"},
		{name: "semicolon in query", location: "/collections?f=json&extra=A;B"},
		{name: "encoded slash in path", location: "/collections/red_ergnss%2Fitems/ACOR?f=json"},
		{name: "encoded dot-segment in path", location: "/collections/red_ergnss/items/ACOR%2Ftemp%2F%2E%2E?f=json"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var hits atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				w.Header().Set("Location", tc.location)
				w.WriteHeader(http.StatusFound)
			}))
			defer srv.Close()

			c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
			var err error
			if strings.Contains(tc.location, "ACOR") {
				_, err = c.Station(context.Background(), CollectionERGNSS, "ACOR", false, true)
			} else {
				_, err = c.Networks(context.Background())
			}
			if err == nil {
				t.Fatalf("expected redirect error for %s, got nil", tc.location)
			}
			if hits.Load() != 1 {
				t.Fatalf("expected exactly 1 HTTP request (redirect blocked before 2nd GET), got %d", hits.Load())
			}
		})
	}
}

// M14: Wide JSON objects (too many keys) rejected without giant map allocation.
func TestAuditM14WideObjectRejected(t *testing.T) {
	var sb strings.Builder
	sb.WriteString(`{"collections":[{"id":"red_ergnss","extra":{`)
	for i := 0; i < 3000; i++ {
		if i > 0 {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, `"k%d":1`, i)
	}
	sb.WriteString(`}}]}`)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(sb.String()))
	}))
	defer srv.Close()

	c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
	if _, err := c.Networks(context.Background()); err == nil {
		t.Fatal("expected UpstreamError for excessively wide JSON object")
	}
}

// L01: Local usable max radius reported when Madrid 250km exceeds 5.0 deg longitude span; FIR clipping warned.
func TestAuditL01LocalMaxRadiusAndClippingWarning(t *testing.T) {
	_, err := BBoxFromPointRadiusMeters(40.4168, -3.7038, 250000.0, MinStationRadiusKM*1000.0, MaxStationRadiusKM*1000.0, MaxStationBBoxSpanDeg)
	if err == nil {
		t.Fatal("expected span error for 250 km at Madrid")
	}
	if !strings.Contains(strings.ToLower(err.Error()), "maximum usable radius") {
		t.Fatalf("expected usable local maximum radius hint in error, got: %v", err)
	}
}

// L03: Extra Point ordinates and declared WKT dimensionality validated.
func TestAuditL03ExtraPointOrdinatesAndWKTDimensionality(t *testing.T) {
	if _, _, err := extractPointCoords([]byte(`{"type":"Point","coordinates":[-3,40,{}]}`)); err == nil {
		t.Fatal("expected error for non-numeric 3rd GeoJSON Point ordinate")
	}
	if _, _, ok := ParseWKTPoint("POINT Z (-3.7 40.4 nonsense)"); ok {
		t.Fatal("expected ParseWKTPoint to reject non-numeric Z ordinate")
	}
	if _, _, ok := ParseWKTPoint("POINT ZM (-3.7 40.4)"); ok {
		t.Fatal("expected ParseWKTPoint to reject POINT ZM with only 2 ordinates")
	}
	if _, _, ok := ParseWKTPoint("POINT ZM (-3.7 40.4 10 1)"); !ok {
		t.Fatal("expected ParseWKTPoint to accept valid 4-ordinate POINT ZM")
	}
}

// L04: Impossible CRS84 extent and UTM metadata emit warnings.
func TestAuditL04ImpossibleExtentAndUTMWarnings(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/collections":
			_, _ = w.Write([]byte(`{"collections":[{"id":"red_ergnss","extent":{"spatial":{"crs":"http://www.opengis.net/def/crs/OGC/1.3/CRS84","bbox":[[-200,95,250,10]]}}}]}`))
		case "/collections/red_ergnss/items/ACOR":
			_, _ = w.Write([]byte(`{"type":"Feature","id":"ACOR","geometry":{"type":"Point","coordinates":[-8.39,43.36]},"properties":{"nombre":"ACOR","huso":99,"x_UTM":-1,"y_UTM":-1}}`))
		}
	}))
	defer srv.Close()

	c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
	netRes, err := c.Networks(context.Background())
	if err != nil {
		t.Fatalf("Networks failed: %v", err)
	}
	if len(netRes.Networks[0].Warnings) == 0 {
		t.Fatal("expected warning for impossible CRS84 extent [-200,95,250,10]")
	}

	stRes, err := c.Station(context.Background(), CollectionERGNSS, "ACOR", false, true)
	if err != nil {
		t.Fatalf("Station failed: %v", err)
	}
	hasUTMZoneWarn, hasUTMCoordWarn := false, false
	for _, w := range stRes.Station.Warnings {
		if strings.Contains(w, "UTM zone") {
			hasUTMZoneWarn = true
		}
		if strings.Contains(w, "UTM coordinates") {
			hasUTMCoordWarn = true
		}
	}
	if !hasUTMZoneWarn || !hasUTMCoordWarn {
		t.Fatalf("expected UTM zone and coordinate warnings, got %v", stRes.Station.Warnings)
	}
}

// L05: Permanent TLS trust and gzip decompression failures do not consume a retry.
func TestAuditL05PermanentTLSAndGzipZeroRetries(t *testing.T) {
	// Untrusted self-signed TLS server -> 0 retries (1 dial/handshake attempt).
	tlsSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"collections":[{"id":"red_ergnss"}]}`))
	}))
	defer tlsSrv.Close()

	var dials atomic.Int32
	tr := http.DefaultTransport.(*http.Transport).Clone()
	baseDial := tr.DialContext
	tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		dials.Add(1)
		return baseDial(ctx, network, addr)
	}
	cTLS := NewClient(WithBaseURL(tlsSrv.URL), WithHTTPClient(&http.Client{Transport: tr}), WithRetryDelay(0))
	if _, err := cTLS.Networks(context.Background()); err == nil {
		t.Fatal("expected TLS verification error for untrusted self-signed cert")
	}
	if dials.Load() != 1 {
		t.Fatalf("expected 1 TLS handshake attempt (0 retries), got %d", dials.Load())
	}

	// Corrupt gzip response -> must NOT retry (exact 1 HTTP hit).
	var gzipHits atomic.Int32
	gzSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gzipHits.Add(1)
		w.Header().Set("Content-Encoding", "gzip")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("not-valid-gzip-bytes"))
	}))
	defer gzSrv.Close()

	c := NewClient(WithBaseURL(gzSrv.URL), WithRetryDelay(0))
	if _, err := c.Networks(context.Background()); err == nil {
		t.Fatal("expected error for corrupt gzip response")
	}
	if gzipHits.Load() != 1 {
		t.Fatalf("expected 1 attempt (0 retries) on corrupt gzip, got %d", gzipHits.Load())
	}
	_ = gzip.ErrHeader
}

// L06: Non-ASCII whitespace (NBSP) around Retry-After must be rejected.
func TestAuditL06NonHTTPWhitespaceRetryAfterRejected(t *testing.T) {
	now := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
	if _, _, ok := parseRetryAfterHeaders([]string{"\u00a00\u00a0"}, now); ok {
		t.Fatal("expected NBSP-padded Retry-After to be rejected")
	}
	if _, wait, ok := parseRetryAfterHeaders([]string{" \t 2 \t "}, now); !ok || wait != 2*time.Second {
		t.Fatalf("expected HTTP OWS SP/HTAB Retry-After to pass, got ok=%v wait=%v", ok, wait)
	}
}

// L08: Loopback allowlist strictly accepts only localhost, 127.0.0.1, [::1].
func TestAuditL08LoopbackAllowlistMatchesDocs(t *testing.T) {
	rejected := []string{
		"http://127.0.0.2:8080",
		"http://127.1.2.3:8080",
		"http://[::ffff:127.0.0.1]:8080",
	}
	for _, raw := range rejected {
		if _, err := ValidateLoopbackBaseURL("IGN_GEODESIA_BASE_URL", raw); err == nil {
			t.Fatalf("expected %q to be rejected by narrow documented loopback allowlist", raw)
		}
	}
}

// L10: Endpoint provenance, source-specific attribution, and consistent license_url.
func TestAuditL10ProvenanceAttributionAndLicenseURL(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case NGBESearchPath:
			_, _ = w.Write([]byte(`{"total":1,"page":1,"limit":800,"data":[{"id":1,"identificador_geografico":"Sol","geometry":"POINT(-3.70 40.42)"}]}`))
		case "/collections/red_ergnss/items/ACOR":
			_, _ = w.Write([]byte(`{"type":"Feature","id":"ACOR","geometry":{"type":"Point","coordinates":[-8.39,43.36]},"properties":{"nombre":"ACOR"}}`))
		}
	}))
	defer srv.Close()

	c := NewClient(WithBaseURL(srv.URL), WithRetryDelay(0))
	vRes, err := c.SearchToponyms(context.Background(), ToponymSearchQuery{Query: "Sol"})
	if err != nil {
		t.Fatalf("SearchToponyms failed: %v", err)
	}
	if vRes.SourceEndpoint == DefaultNGBESearchBaseURL+NGBESearchPath {
		t.Fatalf("loopback replay must not report production URL as source_endpoint: %q", vRes.SourceEndpoint)
	}
	if vRes.LicenseURL != LicenseURL {
		t.Fatalf("missing license_url on ToponymSearchResult: %q", vRes.LicenseURL)
	}
	if strings.Contains(vRes.Attribution, "api-features.ign.es") {
		t.Fatalf("viewer response attribution should not conflate OGC API Features: %q", vRes.Attribution)
	}

	sRes, err := c.Station(context.Background(), CollectionERGNSS, "ACOR", false, true)
	if err != nil {
		t.Fatalf("Station failed: %v", err)
	}
	if sRes.LicenseURL != LicenseURL {
		t.Fatalf("missing license_url on StationDetailResult: %q", sRes.LicenseURL)
	}
	if strings.Contains(sRes.Attribution, "visualizadores.ign.es") {
		t.Fatalf("OGC response attribution should not conflate NGBE viewer: %q", sRes.Attribution)
	}
}
