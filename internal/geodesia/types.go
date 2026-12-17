package geodesia

import (
	"bytes"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	// DefaultBaseURL is the official IGN Spain OGC API Features origin.
	DefaultBaseURL = "https://api-features.ign.es"

	// DefaultNGBESearchBaseURL is the official IGN Spain NGBE viewer text search origin.
	DefaultNGBESearchBaseURL = "https://visualizadores.ign.es"

	// NGBESearchPath is the read-only POST search path on visualizadores.ign.es.
	NGBESearchPath = "/api/NGBE"

	// Attribution is the combined CC-BY 4.0 IGN Spain source attribution.
	Attribution = "Instituto Geográfico Nacional (IGN España) — OGC API Features (https://api-features.ign.es) & NGBE Viewer Search (https://visualizadores.ign.es/api/NGBE), CC-BY 4.0"

	// AttributionOGC is the single-source CC-BY 4.0 attribution for OGC API Features responses.
	AttributionOGC = "Instituto Geográfico Nacional (IGN España) — OGC API Features (https://api-features.ign.es), CC-BY 4.0 ign.es"

	// AttributionNGBEViewer is the single-source CC-BY 4.0 attribution for NGBE Viewer Search responses.
	AttributionNGBEViewer = "Instituto Geográfico Nacional (IGN España) — NGBE Viewer Search (https://visualizadores.ign.es/api/NGBE), CC-BY 4.0 ign.es"

	// LicenseName is the upstream dataset license.
	LicenseName = "CC-BY 4.0 ign.es"

	// LicenseURL is the official IGN Spain license URL.
	LicenseURL = "https://www.ign.es/resources/licencia/Condiciones_licenciaUso_IGN.pdf"

	// Supported OGC API Features collections (strictly excluding administrativeunit, administrativeboundary, nuc, etc.).
	CollectionERGNSS      = "red_ergnss"
	CollectionREGENTE     = "red_regente"
	CollectionROI         = "red_roi"
	CollectionREDNAP      = "red_nap"
	CollectionMareografos = "red_mareografos"
	CollectionNamedPlace  = "namedplace"

	// Spain / FIR geographic bounds for user coordinate validation (includes Peninsula, Balearic Islands,
	// Canary Islands, Ceuta, Melilla). Note: national red_ergnss listings also include Azores RAEGE stations.
	SpainMinLat = 26.0
	SpainMaxLat = 45.5
	SpainMinLon = -20.0
	SpainMaxLon = 6.0

	// Pagination bounds (IGN api-features.ign.es truncates/times out at limit >= 1000).
	MinLimit             = 1
	MaxLimit             = 200
	DefaultStationsLimit = 50
	DefaultTideLimit     = 20
	DefaultToponymsLimit = 20
	MaxOffset            = 100000

	// NGBE viewer search page and query bounds.
	MinPage         = 1
	MaxPage         = 1000
	MaxQueryRunes   = 120
	MaxStationIDLen = 64
	MaxProvinceLen  = 80

	// Spatial bounds for geodetic networks (km) and nearby toponyms (m).
	MinStationRadiusKM     = 0.1
	MaxStationRadiusKM     = 250.0
	DefaultStationRadiusKM = 25.0
	DefaultTideRadiusKM    = 100.0
	MaxStationBBoxSpanDeg  = 5.0

	MinToponymRadiusM     = 10.0
	MaxToponymRadiusM     = 25000.0
	DefaultToponymRadiusM = 1000.0
	MaxToponymBBoxSpanDeg = 0.5
)

// SupportedCollections lists all 6 allowed IGN OGC API Features collections.
var SupportedCollections = []string{
	CollectionERGNSS,
	CollectionREGENTE,
	CollectionROI,
	CollectionREDNAP,
	CollectionMareografos,
	CollectionNamedPlace,
}

// GeodeticNetworks lists the 5 geodetic/tide-gauge collections.
var GeodeticNetworks = []string{
	CollectionERGNSS,
	CollectionREGENTE,
	CollectionROI,
	CollectionREDNAP,
	CollectionMareografos,
}

// ExcludedCollections documents upstream collections intentionally excluded to avoid overlap.
var ExcludedCollections = []string{
	"administrativeunit",
	"administrativeboundary",
	"nuc",
}

// BBox represents a CRS84 (WGS84 longitude-first) bounding box.
type BBox struct {
	MinLon float64 `json:"min_lon"`
	MinLat float64 `json:"min_lat"`
	MaxLon float64 `json:"max_lon"`
	MaxLat float64 `json:"max_lat"`
}

// Array returns [minLon, minLat, maxLon, maxLat].
func (b BBox) Array() [4]float64 {
	return [4]float64{b.MinLon, b.MinLat, b.MaxLon, b.MaxLat}
}

// FormatOGC formats the bounding box in OGC API CRS84 order: minLon,minLat,maxLon,maxLat.
func (b BBox) FormatOGC() string {
	return fmt.Sprintf("%s,%s,%s,%s",
		formatCoordDecimal(b.MinLon),
		formatCoordDecimal(b.MinLat),
		formatCoordDecimal(b.MaxLon),
		formatCoordDecimal(b.MaxLat),
	)
}

func formatCoordDecimal(v float64) string {
	if v == 0 {
		return "0"
	}
	return strconv.FormatFloat(v, 'f', -1, 64)
}

// StationQuery specifies parameters for querying geodetic network stations.
type StationQuery struct {
	Network      string
	ID           string
	HasID        bool
	BBox         *BBox
	Lat          *float64
	Lon          *float64
	RadiusKM     *float64
	Province     string
	HasProvince  bool
	Limit        int
	Offset       int
	HasOffset    bool
	SkipGeometry bool
}

// TideGaugeQuery specifies parameters for querying IGN tide gauges (red_mareografos).
type TideGaugeQuery struct {
	ID           string
	HasID        bool
	BBox         *BBox
	Lat          *float64
	Lon          *float64
	RadiusKM     *float64
	Limit        int
	Offset       int
	HasOffset    bool
	SkipGeometry bool
}

// ToponymSearchQuery specifies parameters for NGBE text search via visualizadores.ign.es/api/NGBE.
type ToponymSearchQuery struct {
	Query       string
	Province    string
	HasProvince bool
	Page        int
	Limit       int
}

// NearbyToponymsQuery specifies parameters for spatial NGBE lookup via api-features.ign.es/collections/namedplace.
type NearbyToponymsQuery struct {
	BBox    *BBox
	Lat     *float64
	Lon     *float64
	RadiusM *float64
	Limit   int
	Offset  int
}

// QuerySummary documents normalized query parameters sent upstream.
type QuerySummary struct {
	Mode         string      `json:"mode"`
	Network      string      `json:"network,omitempty"`
	ID           string      `json:"id,omitempty"`
	Query        string      `json:"query,omitempty"`
	Province     string      `json:"province,omitempty"`
	Lat          *float64    `json:"lat,omitempty"`
	Lon          *float64    `json:"lon,omitempty"`
	RadiusKM     *float64    `json:"radius_km,omitempty"`
	RadiusM      *float64    `json:"radius_m,omitempty"`
	BBox         *[4]float64 `json:"bbox,omitempty"`
	Page         *int        `json:"page,omitempty"`
	Limit        *int        `json:"limit,omitempty"`
	Offset       *int        `json:"offset,omitempty"`
	SkipGeometry *bool       `json:"skip_geometry,omitempty"`
}

// NetworkSummary describes one supported IGN OGC API Features collection.
type NetworkSummary struct {
	ID          string      `json:"id"`
	Category    string      `json:"category"`
	Title       string      `json:"title,omitempty"`
	Description string      `json:"description,omitempty"`
	Keywords    []string    `json:"keywords,omitempty"`
	SpatialBBox [][]float64 `json:"spatial_bbox,omitempty"`
	SpatialCRS  string      `json:"spatial_crs,omitempty"`
	Warnings    []string    `json:"warnings,omitempty"`
}

// NetworksResult is the normalized output of GET /collections?f=json (filtered to supported collections).
type NetworksResult struct {
	Count               int              `json:"count"`
	Networks            []NetworkSummary `json:"networks"`
	ExcludedCollections []string         `json:"excluded_collections"`
	Warnings            []string         `json:"warnings,omitempty"`
	EndpointProvenance  string           `json:"endpoint_provenance,omitempty"`
	Attribution         string           `json:"attribution"`
	License             string           `json:"license"`
	LicenseURL          string           `json:"license_url"`
}

// Station represents one normalized geodetic station/vertex/benchmark across ERGNSS, REGENTE, ROI, REDNAP, or Mareógrafos.
type Station struct {
	Network            string   `json:"network"`
	ID                 string   `json:"id,omitempty"`
	Name               string   `json:"name,omitempty"`
	IERSCode           string   `json:"iers_code,omitempty"`
	PrimaryNetwork     string   `json:"primary_network,omitempty"`
	SecondaryNetworks  []string `json:"secondary_networks,omitempty"`
	StationType        string   `json:"station_type,omitempty"`
	NodeType           string   `json:"node_type,omitempty"`
	LineName           string   `json:"line_name,omitempty"`
	Group              *int     `json:"group,omitempty"`
	Sheet              string   `json:"sheet,omitempty"`
	Location           string   `json:"location,omitempty"`
	Municipality       string   `json:"municipality,omitempty"`
	MunicipalityCode   string   `json:"municipality_code,omitempty"`
	Province           string   `json:"province,omitempty"`
	ProvinceCode       string   `json:"province_code,omitempty"`
	InstalledAt        string   `json:"installed_at,omitempty"`
	Latitude           *float64 `json:"latitude,omitempty"`
	Longitude          *float64 `json:"longitude,omitempty"`
	CoordinateSource   string   `json:"coordinate_source,omitempty"`
	CoordinateCRS      string   `json:"coordinate_crs,omitempty"`
	OrthometricHeightM *float64 `json:"orthometric_height_m,omitempty"`
	EllipsoidalHeightM *float64 `json:"ellipsoidal_height_m,omitempty"`
	UTMX               *float64 `json:"utm_x,omitempty"`
	UTMY               *float64 `json:"utm_y,omitempty"`
	UTMZone            *int     `json:"utm_zone,omitempty"`
	CartesianX         *float64 `json:"cartesian_x,omitempty"`
	CartesianY         *float64 `json:"cartesian_y,omitempty"`
	CartesianZ         *float64 `json:"cartesian_z,omitempty"`
	DistanceKM         *float64 `json:"distance_km,omitempty"`
	DatasheetURL       string   `json:"datasheet_url,omitempty"`
	LineDatasheetURL   string   `json:"line_datasheet_url,omitempty"`
	LogURL             string   `json:"log_url,omitempty"`
	ERGNSSStationURL   string   `json:"ergnss_station_url,omitempty"`
	PSMSLURL           string   `json:"psmsl_url,omitempty"`
	Warnings           []string `json:"warnings,omitempty"`
}

// StationsResult is the normalized output for geodetic station list/spatial queries.
type StationsResult struct {
	Network            string       `json:"network"`
	Query              QuerySummary `json:"query"`
	NumberMatched      *int         `json:"number_matched,omitempty"`
	NumberReturned     *int         `json:"number_returned,omitempty"`
	Count              int          `json:"count"`
	Truncated          bool         `json:"truncated"`
	HasMore            *bool        `json:"has_more,omitempty"`
	Completeness       string       `json:"completeness,omitempty"`
	ScanComplete       *bool        `json:"scan_complete,omitempty"`
	Stations           []Station    `json:"stations"`
	Warnings           []string     `json:"warnings,omitempty"`
	TimeStamp          string       `json:"timestamp,omitempty"`
	EndpointProvenance string       `json:"endpoint_provenance,omitempty"`
	Attribution        string       `json:"attribution"`
	License            string       `json:"license"`
	LicenseURL         string       `json:"license_url"`
}

// StationDetailResult is the normalized output for an exact single-station lookup.
type StationDetailResult struct {
	Network            string       `json:"network"`
	Query              QuerySummary `json:"query"`
	Station            Station      `json:"station"`
	Warnings           []string     `json:"warnings,omitempty"`
	EndpointProvenance string       `json:"endpoint_provenance,omitempty"`
	Attribution        string       `json:"attribution"`
	License            string       `json:"license"`
	LicenseURL         string       `json:"license_url"`
}

// Toponym represents one normalized NGBE geographic place name (either from NGBE viewer search or OGC namedplace).
type Toponym struct {
	ID               string   `json:"id,omitempty"`
	Name             string   `json:"name,omitempty"`
	ExtendedName     string   `json:"extended_name,omitempty"`
	Variants         []string `json:"variants,omitempty"`
	Category         string   `json:"category,omitempty"`
	NGBECode         string   `json:"ngbe_code,omitempty"`
	NGBECategory     string   `json:"ngbe_category,omitempty"`
	NameType         string   `json:"name_type,omitempty"`
	Language         string   `json:"language,omitempty"`
	Status           string   `json:"status,omitempty"`
	Province         string   `json:"province,omitempty"`
	ProvinceID       string   `json:"province_id,omitempty"`
	INECode          string   `json:"ine_code,omitempty"`
	MTN25Sheet       string   `json:"mtn25_sheet,omitempty"`
	Source           string   `json:"source,omitempty"`
	UpdatedAt        string   `json:"updated_at,omitempty"`
	Latitude         *float64 `json:"latitude,omitempty"`
	Longitude        *float64 `json:"longitude,omitempty"`
	CoordinateSource string   `json:"coordinate_source,omitempty"`
	CoordinateCRS    string   `json:"coordinate_crs,omitempty"`
	DistanceM        *float64 `json:"distance_m,omitempty"`
	DistanceKM       *float64 `json:"distance_km,omitempty"`
	Warnings         []string `json:"warnings,omitempty"`
}

// ToponymSearchResult is the normalized output for NGBE text search (visualizadores.ign.es/api/NGBE).
type ToponymSearchResult struct {
	SourceEndpoint     string       `json:"source_endpoint"`
	EndpointProvenance string       `json:"endpoint_provenance,omitempty"`
	Query              QuerySummary `json:"query"`
	Total              *int         `json:"total,omitempty"`
	TotalScope         string       `json:"total_scope,omitempty"`
	Page               *int         `json:"page,omitempty"`
	UpstreamPage       *int         `json:"upstream_page,omitempty"`
	UpstreamLimit      *int         `json:"upstream_limit,omitempty"`
	NextPage           *int         `json:"next_page,omitempty"`
	Count              int          `json:"count"`
	Truncated          bool         `json:"truncated"`
	HasMore            bool         `json:"has_more"`
	ScanComplete       bool         `json:"scan_complete"`
	Toponyms           []Toponym    `json:"toponyms"`
	Warnings           []string     `json:"warnings,omitempty"`
	Attribution        string       `json:"attribution"`
	License            string       `json:"license"`
	LicenseURL         string       `json:"license_url"`
}

// NearbyToponymsResult is the normalized output for spatial OGC namedplace queries.
type NearbyToponymsResult struct {
	Collection         string       `json:"collection"`
	Query              QuerySummary `json:"query"`
	NumberMatched      *int         `json:"number_matched,omitempty"`
	NumberReturned     *int         `json:"number_returned,omitempty"`
	Count              int          `json:"count"`
	Truncated          bool         `json:"truncated"`
	HasMore            *bool        `json:"has_more,omitempty"`
	Completeness       string       `json:"completeness,omitempty"`
	ScanComplete       *bool        `json:"scan_complete,omitempty"`
	Toponyms           []Toponym    `json:"toponyms"`
	Warnings           []string     `json:"warnings,omitempty"`
	TimeStamp          string       `json:"timestamp,omitempty"`
	EndpointProvenance string       `json:"endpoint_provenance,omitempty"`
	Attribution        string       `json:"attribution"`
	License            string       `json:"license"`
	LicenseURL         string       `json:"license_url"`
}

// ValidationError signals invalid caller arguments (CLI exit 2, MCP -32602).
type ValidationError struct {
	Message string
}

func (e *ValidationError) Error() string { return e.Message }

// NotFoundError signals that IGN returned no record for an explicit key or resource (CLI exit 3).
type NotFoundError struct {
	Message string
}

func (e *NotFoundError) Error() string { return e.Message }

// UpstreamError signals network, HTTP, rate-limit, redirect, or malformed upstream failures (CLI exit 1).
type UpstreamError struct {
	StatusCode int
	Blocked    bool
	RetryAfter string
	Message    string
}

func (e *UpstreamError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	if e.Blocked {
		return fmt.Sprintf("upstream rate-limited or blocked request (HTTP %d)", e.StatusCode)
	}
	return fmt.Sprintf("upstream error (HTTP %d)", e.StatusCode)
}

// EscapeJSONDisplayControls escapes DEL, C1 controls, BiDi controls, and Unicode line/paragraph
// separators inside serialized JSON bytes so terminal/MCP consumers never receive unsafe display controls.
func EscapeJSONDisplayControls(raw []byte) []byte {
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

// ParseExactJSONInt64 validates strict RFC 8259 JSON number grammar and parses an exact
// int64 without float64 precision loss, underflow-to-zero, or overflow wrap.
// Handles integral decimal notations such as "12.0" (used by IGN red_nap IDs and red_ergnss huso).
func ParseExactJSONInt64(trimmed []byte) (int64, error) {
	if len(trimmed) == 0 || len(trimmed) > 64 {
		return 0, fmt.Errorf("invalid integer token")
	}
	if !isStrictJSONNumber(trimmed) {
		return 0, fmt.Errorf("expected valid JSON number")
	}
	if !bytes.ContainsAny(trimmed, ".eE") {
		v, err := strconv.ParseInt(string(trimmed), 10, 64)
		if err != nil {
			return 0, fmt.Errorf("integer out of range")
		}
		return v, nil
	}
	s := string(trimmed)
	if idx := strings.IndexAny(s, "eE"); idx >= 0 {
		exp, err := strconv.Atoi(s[idx+1:])
		if err != nil || exp > 30 || exp < -30 {
			return 0, fmt.Errorf("integer exponent out of supported range")
		}
	}
	rat, ok := new(big.Rat).SetString(s)
	if !ok {
		return 0, fmt.Errorf("invalid numeric token")
	}
	if !rat.IsInt() {
		return 0, fmt.Errorf("number is not an integer")
	}
	num := rat.Num()
	if !num.IsInt64() {
		return 0, fmt.Errorf("integer out of int64 range")
	}
	return num.Int64(), nil
}

// ParseBoundedJSONDecimal validates strict RFC 8259 JSON number grammar, enforces bounded
// token length (<= 64 bytes) and decimal exponent ([-30, +30]), rejects nonzero underflow
// to float64 zero, and returns both the exact *big.Rat and the float64 value.
func ParseBoundedJSONDecimal(trimmed []byte) (*big.Rat, float64, error) {
	if len(trimmed) == 0 || len(trimmed) > 64 {
		return nil, 0, fmt.Errorf("invalid number token")
	}
	if !isStrictJSONNumber(trimmed) {
		return nil, 0, fmt.Errorf("expected valid JSON number")
	}
	s := string(trimmed)
	if idx := strings.IndexAny(s, "eE"); idx >= 0 {
		exp, err := strconv.Atoi(s[idx+1:])
		if err != nil || exp > 30 || exp < -30 {
			return nil, 0, fmt.Errorf("number exponent out of supported range")
		}
	}
	rat, ok := new(big.Rat).SetString(s)
	if !ok {
		return nil, 0, fmt.Errorf("invalid numeric token")
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return nil, 0, fmt.Errorf("number out of finite range")
	}
	if rat.Sign() != 0 && v == 0 {
		return nil, 0, fmt.Errorf("nonzero number underflows finite precision")
	}
	if v == 0 {
		v = 0
	}
	return rat, v, nil
}

// ParseExactJSONFloat64 validates strict RFC 8259 JSON number grammar and parses a bounded finite float64.
func ParseExactJSONFloat64(trimmed []byte) (float64, error) {
	_, v, err := ParseBoundedJSONDecimal(trimmed)
	return v, err
}

// HasUnpairedSurrogateEscape reports whether valid JSON bytes contain any string literal
// with an unpaired UTF-16 surrogate escape (\uD800..\uDFFF without a valid high+low pair).
func HasUnpairedSurrogateEscape(raw []byte) bool {
	inStr := false
	n := len(raw)
	for i := 0; i < n; i++ {
		c := raw[i]
		if !inStr {
			if c == '"' {
				inStr = true
			}
			continue
		}
		if c == '"' {
			inStr = false
			continue
		}
		if c != '\\' {
			continue
		}
		if i+1 >= n {
			return false
		}
		next := raw[i+1]
		if next != 'u' {
			i++
			continue
		}
		if i+6 > n {
			return false
		}
		u1, ok := parseHex4(raw[i+2 : i+6])
		if !ok {
			i++
			continue
		}
		if u1 >= 0xD800 && u1 <= 0xDBFF {
			if i+12 > n || raw[i+6] != '\\' || raw[i+7] != 'u' {
				return true
			}
			u2, ok2 := parseHex4(raw[i+8 : i+12])
			if !ok2 || u2 < 0xDC00 || u2 > 0xDFFF {
				return true
			}
			i += 11
			continue
		}
		if u1 >= 0xDC00 && u1 <= 0xDFFF {
			return true
		}
		i += 5
	}
	return false
}

func parseHex4(b []byte) (uint16, bool) {
	if len(b) != 4 {
		return 0, false
	}
	var v uint16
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
		v = (v << 4) | d
	}
	return v, true
}

func isStrictJSONNumber(b []byte) bool {
	i := 0
	n := len(b)
	if i < n && b[i] == '-' {
		i++
	}
	if i >= n {
		return false
	}
	if b[i] == '0' {
		i++
	} else if b[i] >= '1' && b[i] <= '9' {
		i++
		for i < n && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	} else {
		return false
	}
	if i < n && b[i] == '.' {
		i++
		if i >= n || b[i] < '0' || b[i] > '9' {
			return false
		}
		for i < n && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	}
	if i < n && (b[i] == 'e' || b[i] == 'E') {
		i++
		if i < n && (b[i] == '+' || b[i] == '-') {
			i++
		}
		if i >= n || b[i] < '0' || b[i] > '9' {
			return false
		}
		for i < n && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	}
	return i == n
}
