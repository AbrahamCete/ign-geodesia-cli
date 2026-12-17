package geodesia

import (
	"bytes"
	"fmt"
	"math"
	"math/big"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	earthRadiusMeters = 6371008.8
)

var (
	spainMinLatRat     = big.NewRat(26, 1)
	spainMaxLatRat     = big.NewRat(91, 2) // 45.5
	spainMinLonRat     = big.NewRat(-20, 1)
	spainMaxLonRat     = big.NewRat(6, 1)
	wgs84MinLatRat     = big.NewRat(-90, 1)
	wgs84MaxLatRat     = big.NewRat(90, 1)
	wgs84MinLonRat     = big.NewRat(-180, 1)
	wgs84MaxLonRat     = big.NewRat(180, 1)
	minStationRadKMRat = big.NewRat(1, 10)  // 0.1 km
	maxStationRadKMRat = big.NewRat(250, 1) // 250 km
	maxStationBBoxRat  = big.NewRat(5, 1)   // 5.0 deg
	minToponymRadMRat  = big.NewRat(10, 1)  // 10 m
	maxToponymRadMRat  = big.NewRat(25000, 1)
	maxToponymBBoxRat  = big.NewRat(1, 2) // 0.5 deg
)

// HasInvalidInputText reports whether s contains invalid UTF-8, any Unicode control character
// (C0, DEL, C1 including CSI U+009B), Unicode BiDi formatting controls, or line/paragraph separators.
func HasInvalidInputText(s string) bool {
	if !utf8.ValidString(s) {
		return true
	}
	for _, r := range s {
		if unicode.IsControl(r) {
			return true
		}
		if r == 0x061c || r == 0x200e || r == 0x200f ||
			(r >= 0x202a && r <= 0x202e) ||
			(r >= 0x2066 && r <= 0x2069) ||
			r == 0x2028 || r == 0x2029 {
			return true
		}
	}
	return false
}

func isAllASCIIDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// FoldSpanishText normalizes text to lowercase ASCII-folded letters/digits for accent-insensitive
// comparisons and empty-after-folding validation (handling Spanish/Galician/Catalan/Basque diacritics).
func FoldSpanishText(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	lastSpace := true
	for _, r := range strings.ToLower(s) {
		switch r {
		case 'á', 'à', 'ä', 'â', 'ã', 'å':
			r = 'a'
		case 'é', 'è', 'ë', 'ê':
			r = 'e'
		case 'í', 'ì', 'ï', 'î':
			r = 'i'
		case 'ó', 'ò', 'ö', 'ô', 'õ':
			r = 'o'
		case 'ú', 'ù', 'ü', 'û':
			r = 'u'
		case 'ñ':
			r = 'n'
		case 'ç':
			r = 'c'
		}
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			b.WriteRune(r)
			lastSpace = false
		} else if unicode.IsSpace(r) || r == '-' || r == '/' || r == '\'' || r == '’' || r == '.' || r == ',' {
			if !lastSpace {
				b.WriteByte(' ')
				lastSpace = true
			}
		}
	}
	return strings.TrimSpace(b.String())
}

// IsSupportedCollection reports whether id is one of the 6 supported IGN collections.
func IsSupportedCollection(id string) bool {
	switch id {
	case CollectionERGNSS, CollectionREGENTE, CollectionROI, CollectionREDNAP, CollectionMareografos, CollectionNamedPlace:
		return true
	default:
		return false
	}
}

// CollectionCategory returns the logical category ("geodetic_network" or "toponyms") for a supported collection.
func CollectionCategory(id string) string {
	if id == CollectionNamedPlace {
		return "toponyms"
	}
	return "geodetic_network"
}

// ValidateGeodeticNetwork validates and normalizes a geodetic network name (accepting canonical
// collection IDs and common short aliases on CLI). Explicitly rejects excluded collections.
func ValidateGeodeticNetwork(raw string, strictCanonical bool) (string, error) {
	if HasInvalidInputText(raw) {
		return "", &ValidationError{Message: "invalid network: must be valid UTF-8 without control characters"}
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", &ValidationError{Message: fmt.Sprintf("network is required (expected one of: %s)", strings.Join(GeodeticNetworks, ", "))}
	}
	norm := strings.ToLower(trimmed)
	switch norm {
	case "administrativeunit", "administrativeboundary", "nuc", "opob", "sin_toponimo":
		return "", &ValidationError{Message: fmt.Sprintf("collection %q is intentionally excluded from ign-geodesia-cli; supported geodetic networks are: %s", trimmed, strings.Join(GeodeticNetworks, ", "))}
	case CollectionNamedPlace:
		return "", &ValidationError{Message: fmt.Sprintf("collection %q is for toponyms (use toponyms-near); supported geodetic networks are: %s", trimmed, strings.Join(GeodeticNetworks, ", "))}
	}
	if strictCanonical {
		switch trimmed {
		case CollectionERGNSS, CollectionREGENTE, CollectionROI, CollectionREDNAP, CollectionMareografos:
			return trimmed, nil
		default:
			return "", &ValidationError{Message: fmt.Sprintf("invalid network %q: expected one of %s", raw, strings.Join(GeodeticNetworks, ", "))}
		}
	}
	switch norm {
	case CollectionERGNSS, "ergnss":
		return CollectionERGNSS, nil
	case CollectionREGENTE, "regente":
		return CollectionREGENTE, nil
	case CollectionROI, "roi":
		return CollectionROI, nil
	case CollectionREDNAP, "nap", "rednap":
		return CollectionREDNAP, nil
	case CollectionMareografos, "mareografos", "tide-gauges", "tide_gauges":
		return CollectionMareografos, nil
	default:
		return "", &ValidationError{Message: fmt.Sprintf("invalid network %q: expected one of %s", raw, strings.Join(GeodeticNetworks, ", "))}
	}
}

// ValidateStationID strictly validates a single station/vertex/benchmark/tide-gauge ID for path lookup.
// Rejects path separators, traversal segments, query/fragment characters, whitespace, and control chars.
func ValidateStationID(raw string) (string, error) {
	if HasInvalidInputText(raw) {
		return "", &ValidationError{Message: "invalid station id: must be valid UTF-8 without control characters"}
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", &ValidationError{Message: "station id must not be empty"}
	}
	if len(trimmed) > MaxStationIDLen {
		return "", &ValidationError{Message: fmt.Sprintf("station id exceeds maximum length of %d characters", MaxStationIDLen)}
	}
	if trimmed == "." || trimmed == ".." {
		return "", &ValidationError{Message: "invalid station id"}
	}
	for i := 0; i < len(trimmed); i++ {
		c := trimmed[i]
		ok := (c >= 'A' && c <= 'Z') ||
			(c >= 'a' && c <= 'z') ||
			(c >= '0' && c <= '9') ||
			c == '_' || c == '-'
		if !ok {
			return "", &ValidationError{Message: fmt.Sprintf("invalid station id %q: allowed characters are ASCII letters, digits, '_' and '-'", raw)}
		}
	}
	return trimmed, nil
}

// ValidateProvinceFilter validates an optional province name filter, rejecting empty-after-folding strings.
func ValidateProvinceFilter(raw string) (string, string, error) {
	if HasInvalidInputText(raw) {
		return "", "", &ValidationError{Message: "invalid province filter: must be valid UTF-8 without control characters"}
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", "", nil
	}
	if utf8.RuneCountInString(trimmed) > MaxProvinceLen {
		return "", "", &ValidationError{Message: fmt.Sprintf("province filter exceeds maximum length of %d characters", MaxProvinceLen)}
	}
	folded := FoldSpanishText(trimmed)
	if folded == "" {
		return "", "", &ValidationError{Message: "province filter must contain at least one letter or digit"}
	}
	return trimmed, folded, nil
}

// ValidateToponymQuery validates a user search query for the official NGBE viewer endpoint.
// Strictly rejects control characters, SQL injection metacharacters, empty-after-folding strings,
// and oversized queries. Never accepts raw SQL predicates.
func ValidateToponymQuery(raw string) (string, error) {
	if HasInvalidInputText(raw) {
		return "", &ValidationError{Message: "invalid query: must be valid UTF-8 without control characters"}
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", &ValidationError{Message: "query must not be empty"}
	}
	if utf8.RuneCountInString(trimmed) > MaxQueryRunes {
		return "", &ValidationError{Message: fmt.Sprintf("query exceeds maximum length of %d characters", MaxQueryRunes)}
	}
	if strings.Contains(trimmed, "--") || strings.Contains(trimmed, "/*") || strings.Contains(trimmed, "*/") {
		return "", &ValidationError{Message: "query contains disallowed character sequence"}
	}
	for _, r := range trimmed {
		if unicode.IsLetter(r) || unicode.IsMark(r) || unicode.IsNumber(r) {
			continue
		}
		switch r {
		case ' ', '-', '\'', '’', '.', ',', '/', '(', ')', '·', 'º', 'ª', '&':
			continue
		default:
			return "", &ValidationError{Message: fmt.Sprintf("query contains disallowed character %q", r)}
		}
	}
	if FoldSpanishText(trimmed) == "" {
		return "", &ValidationError{Message: "query must contain at least one letter or digit"}
	}
	return trimmed, nil
}

// BuildNGBEWhereClause builds the fixed, safely escaped NGBE viewer search predicate from an already
// validated query string. Single quotes are doubled per SQL string literal escaping.
func BuildNGBEWhereClause(validatedQuery string) string {
	escaped := strings.ReplaceAll(validatedQuery, "'", "''")
	return fmt.Sprintf("( position(LOWER('%s') in LOWER(identificador_geografico)) > 0 )", escaped)
}

// ValidateSpainCoordDecimals validates exact decimal latitude and longitude tokens against
// WGS84 and Spain/FIR bounds using exact rational comparisons so values like 45.500000000000001
// cannot round onto an allowed boundary.
func ValidateSpainCoordDecimals(latRaw, lonRaw []byte) (float64, float64, error) {
	latRat, lat, err := ParseBoundedJSONDecimal(bytes.TrimSpace(latRaw))
	if err != nil {
		return 0, 0, &ValidationError{Message: fmt.Sprintf("invalid lat: %s", err.Error())}
	}
	lonRat, lon, err := ParseBoundedJSONDecimal(bytes.TrimSpace(lonRaw))
	if err != nil {
		return 0, 0, &ValidationError{Message: fmt.Sprintf("invalid lon: %s", err.Error())}
	}
	if err := validateSpainCoordsRat(latRat, lonRat, lat, lon); err != nil {
		return 0, 0, err
	}
	return lat, lon, nil
}

func validateSpainCoordsRat(latRat, lonRat *big.Rat, lat, lon float64) error {
	if latRat.Cmp(wgs84MinLatRat) < 0 || latRat.Cmp(wgs84MaxLatRat) > 0 || lonRat.Cmp(wgs84MinLonRat) < 0 || lonRat.Cmp(wgs84MaxLonRat) > 0 {
		return &ValidationError{Message: fmt.Sprintf("coordinates out of WGS84 range (lat=%v, lon=%v)", lat, lon)}
	}
	inLat := latRat.Cmp(spainMinLatRat) >= 0 && latRat.Cmp(spainMaxLatRat) <= 0
	inLon := lonRat.Cmp(spainMinLonRat) >= 0 && lonRat.Cmp(spainMaxLonRat) <= 0
	if inLat && inLon {
		return nil
	}
	if lonRat.Cmp(spainMinLatRat) >= 0 && lonRat.Cmp(spainMaxLatRat) <= 0 && latRat.Cmp(spainMinLonRat) >= 0 && latRat.Cmp(spainMaxLonRat) <= 0 {
		return &ValidationError{
			Message: fmt.Sprintf("coordinates (lat=%v, lon=%v) are outside Spain bounds (lat [%.1f, %.1f], lon [%.1f, %.1f]); did you swap latitude and longitude? Try --lat %v --lon %v",
				lat, lon, SpainMinLat, SpainMaxLat, SpainMinLon, SpainMaxLon, lon, lat),
		}
	}
	return &ValidationError{
		Message: fmt.Sprintf("coordinates (lat=%v, lon=%v) are outside Spain bounds (lat [%.1f, %.1f], lon [%.1f, %.1f])",
			lat, lon, SpainMinLat, SpainMaxLat, SpainMinLon, SpainMaxLon),
	}
}

// ValidateSpainCoords validates WGS84/CRS84 coordinates against Spain/FIR bounds with swapped-coord hint.
func ValidateSpainCoords(lat, lon float64) error {
	if math.IsNaN(lat) || math.IsInf(lat, 0) || math.IsNaN(lon) || math.IsInf(lon, 0) {
		return &ValidationError{Message: "coordinates must be finite numbers"}
	}
	if lat < -90 || lat > 90 || lon < -180 || lon > 180 {
		return &ValidationError{Message: fmt.Sprintf("coordinates out of WGS84 range (lat=%v, lon=%v)", lat, lon)}
	}
	inLat := lat >= SpainMinLat && lat <= SpainMaxLat
	inLon := lon >= SpainMinLon && lon <= SpainMaxLon
	if inLat && inLon {
		return nil
	}
	if lon >= SpainMinLat && lon <= SpainMaxLat && lat >= SpainMinLon && lat <= SpainMaxLon {
		return &ValidationError{
			Message: fmt.Sprintf("coordinates (lat=%v, lon=%v) are outside Spain bounds (lat [%.1f, %.1f], lon [%.1f, %.1f]); did you swap latitude and longitude? Try --lat %v --lon %v",
				lat, lon, SpainMinLat, SpainMaxLat, SpainMinLon, SpainMaxLon, lon, lat),
		}
	}
	return &ValidationError{
		Message: fmt.Sprintf("coordinates (lat=%v, lon=%v) are outside Spain bounds (lat [%.1f, %.1f], lon [%.1f, %.1f])",
			lat, lon, SpainMinLat, SpainMaxLat, SpainMinLon, SpainMaxLon),
	}
}

// ValidateStationRadiusKMDecimal validates an exact decimal radius_km token against [0.1, 250].
func ValidateStationRadiusKMDecimal(raw []byte) (float64, error) {
	radRat, v, err := ParseBoundedJSONDecimal(bytes.TrimSpace(raw))
	if err != nil {
		return 0, &ValidationError{Message: fmt.Sprintf("invalid radius_km: %s", err.Error())}
	}
	if radRat.Cmp(minStationRadKMRat) < 0 || radRat.Cmp(maxStationRadKMRat) > 0 {
		return 0, &ValidationError{Message: fmt.Sprintf("invalid radius_km %s: must be between %.1f and %.1f km", strings.TrimSpace(string(raw)), MinStationRadiusKM, MaxStationRadiusKM)}
	}
	return v, nil
}

// ValidateToponymRadiusMDecimal validates an exact decimal radius_m token against [10, 25000].
func ValidateToponymRadiusMDecimal(raw []byte) (float64, error) {
	radRat, v, err := ParseBoundedJSONDecimal(bytes.TrimSpace(raw))
	if err != nil {
		return 0, &ValidationError{Message: fmt.Sprintf("invalid radius_m: %s", err.Error())}
	}
	if radRat.Cmp(minToponymRadMRat) < 0 || radRat.Cmp(maxToponymRadMRat) > 0 {
		return 0, &ValidationError{Message: fmt.Sprintf("invalid radius_m %s: must be between %.0f and %.0f meters", strings.TrimSpace(string(raw)), MinToponymRadiusM, MaxToponymRadiusM)}
	}
	return v, nil
}

func validateBBoxRats(minLonR, minLatR, maxLonR, maxLatR *big.Rat, b BBox, maxSpanRat *big.Rat, maxSpanDeg float64) error {
	if minLonR.Cmp(maxLonR) >= 0 {
		return &ValidationError{Message: fmt.Sprintf("invalid bbox: min_lon (%v) must be strictly less than max_lon (%v)", b.MinLon, b.MaxLon)}
	}
	if minLatR.Cmp(maxLatR) >= 0 {
		return &ValidationError{Message: fmt.Sprintf("invalid bbox: min_lat (%v) must be strictly less than max_lat (%v)", b.MinLat, b.MaxLat)}
	}
	lonInSpain := minLonR.Cmp(spainMinLonRat) >= 0 && maxLonR.Cmp(spainMaxLonRat) <= 0
	latInSpain := minLatR.Cmp(spainMinLatRat) >= 0 && maxLatR.Cmp(spainMaxLatRat) <= 0
	if !lonInSpain || !latInSpain {
		swappedLonInSpain := minLatR.Cmp(spainMinLonRat) >= 0 && maxLatR.Cmp(spainMaxLonRat) <= 0
		swappedLatInSpain := minLonR.Cmp(spainMinLatRat) >= 0 && maxLonR.Cmp(spainMaxLatRat) <= 0
		if swappedLonInSpain && swappedLatInSpain {
			return &ValidationError{
				Message: fmt.Sprintf("bbox [%v,%v,%v,%v] is outside Spain CRS84 bounds (lon [%.1f, %.1f], lat [%.1f, %.1f]); CRS84 bbox order is minLon,minLat,maxLon,maxLat — did you swap lat and lon?",
					b.MinLon, b.MinLat, b.MaxLon, b.MaxLat, SpainMinLon, SpainMaxLon, SpainMinLat, SpainMaxLat),
			}
		}
		return &ValidationError{
			Message: fmt.Sprintf("bbox [%v,%v,%v,%v] is outside Spain CRS84 bounds (lon [%.1f, %.1f], lat [%.1f, %.1f])",
				b.MinLon, b.MinLat, b.MaxLon, b.MaxLat, SpainMinLon, SpainMaxLon, SpainMinLat, SpainMaxLat),
		}
	}
	lonSpanR := new(big.Rat).Sub(maxLonR, minLonR)
	latSpanR := new(big.Rat).Sub(maxLatR, minLatR)
	if lonSpanR.Cmp(maxSpanRat) > 0 || latSpanR.Cmp(maxSpanRat) > 0 {
		lonSpanF, _ := lonSpanR.Float64()
		latSpanF, _ := latSpanR.Float64()
		return &ValidationError{
			Message: fmt.Sprintf("bbox span (%.6f° lon x %.6f° lat) exceeds maximum safe span %.2f° x %.2f°",
				lonSpanF, latSpanF, maxSpanDeg, maxSpanDeg),
		}
	}
	return nil
}

// ParseBBoxDecimals strictly parses 4 RFC 8259 decimal tokens, validates exact rational Spain bounds
// and span ceiling, and verifies the round-trip wire encoding matches.
func ParseBBoxDecimals(parts [4][]byte, maxSpanDeg float64) (BBox, error) {
	maxSpanRat := maxStationBBoxRat
	if maxSpanDeg <= MaxToponymBBoxSpanDeg {
		maxSpanRat = maxToponymBBoxRat
	}
	var rats [4]*big.Rat
	var vals [4]float64
	for i, raw := range parts {
		token := bytes.TrimSpace(raw)
		rat, v, err := ParseBoundedJSONDecimal(token)
		if err != nil {
			return BBox{}, &ValidationError{Message: fmt.Sprintf("invalid bbox component %q: %s", string(raw), err.Error())}
		}
		rats[i] = rat
		vals[i] = v
	}
	b := BBox{MinLon: vals[0], MinLat: vals[1], MaxLon: vals[2], MaxLat: vals[3]}
	if err := validateBBoxRats(rats[0], rats[1], rats[2], rats[3], b, maxSpanRat, maxSpanDeg); err != nil {
		return BBox{}, err
	}
	return ValidateWireBBox(b.FormatOGC(), maxSpanDeg)
}

// ValidateWireBBox validates the exact comma-separated decimal wire representation sent to IGN OGC API.
func ValidateWireBBox(wire string, maxSpanDeg float64) (BBox, error) {
	maxSpanRat := maxStationBBoxRat
	if maxSpanDeg <= MaxToponymBBoxSpanDeg {
		maxSpanRat = maxToponymBBoxRat
	}
	parts := strings.Split(wire, ",")
	if len(parts) != 4 {
		return BBox{}, &ValidationError{Message: "invalid wire bbox format"}
	}
	var rats [4]*big.Rat
	var vals [4]float64
	for i, p := range parts {
		rat, v, err := ParseBoundedJSONDecimal([]byte(strings.TrimSpace(p)))
		if err != nil {
			return BBox{}, &ValidationError{Message: fmt.Sprintf("invalid wire bbox component: %s", err.Error())}
		}
		rats[i] = rat
		vals[i] = v
	}
	b := BBox{MinLon: vals[0], MinLat: vals[1], MaxLon: vals[2], MaxLat: vals[3]}
	if err := validateBBoxRats(rats[0], rats[1], rats[2], rats[3], b, maxSpanRat, maxSpanDeg); err != nil {
		return BBox{}, err
	}
	return b, nil
}

// ParseBBoxString strictly parses "minLon,minLat,maxLon,maxLat" using RFC 8259 decimal numbers.
func ParseBBoxString(raw string, maxSpanDeg float64) (BBox, error) {
	if HasInvalidInputText(raw) {
		return BBox{}, &ValidationError{Message: "invalid bbox: must be valid UTF-8 without control characters"}
	}
	trimmed := strings.TrimSpace(raw)
	parts := strings.Split(trimmed, ",")
	if len(parts) != 4 {
		return BBox{}, &ValidationError{Message: fmt.Sprintf("invalid bbox %q: expected 4 comma-separated CRS84 numbers minLon,minLat,maxLon,maxLat", raw)}
	}
	return ParseBBoxDecimals([4][]byte{
		[]byte(parts[0]),
		[]byte(parts[1]),
		[]byte(parts[2]),
		[]byte(parts[3]),
	}, maxSpanDeg)
}

func floorCoord7(v float64) float64 {
	r := math.Floor(v*1e7) / 1e7
	if r == 0 {
		return 0
	}
	return r
}

func ceilCoord7(v float64) float64 {
	r := math.Ceil(v*1e7) / 1e7
	if r == 0 {
		return 0
	}
	return r
}

// maxUsableRadiusMetersAtLat computes a conservative maximum radius in meters at latitude lat
// whose outward-rounded spherical bounding box stays within maxSpanDeg in both latitude and longitude.
func maxUsableRadiusMetersAtLat(lat, maxSpanDeg float64) float64 {
	latRad := lat * math.Pi / 180.0
	// Account for outward 1e-7 rounding on both sides (2e-7 deg margin).
	halfSpanRad := ((maxSpanDeg - 2e-6) / 2.0) * math.Pi / 180.0
	if halfSpanRad <= 0 {
		return 0
	}
	sinDelta := math.Sin(halfSpanRad) * math.Cos(latRad)
	if sinDelta > 1.0 {
		sinDelta = 1.0
	}
	deltaLon := math.Asin(sinDelta)
	deltaLat := halfSpanRad
	delta := math.Min(deltaLon, deltaLat)
	return delta * earthRadiusMeters
}

// BBoxFromPointRadiusMeters builds and validates a conservative spherical CRS84 bounding box around
// (lat, lon) with radiusM meters using the same Earth radius as HaversineMeters.
func BBoxFromPointRadiusMeters(lat, lon, radiusM, minM, maxM, maxSpanDeg float64) (BBox, error) {
	b, _, err := bboxFromPointRadiusMetersDetailed(lat, lon, radiusM, minM, maxM, maxSpanDeg)
	return b, err
}

func bboxFromPointRadiusMetersDetailed(lat, lon, radiusM, minM, maxM, maxSpanDeg float64) (BBox, bool, error) {
	if err := ValidateSpainCoords(lat, lon); err != nil {
		return BBox{}, false, err
	}
	if math.IsNaN(radiusM) || math.IsInf(radiusM, 0) || radiusM < minM || radiusM > maxM {
		return BBox{}, false, &ValidationError{Message: fmt.Sprintf("invalid radius: must be between %v and %v meters", minM, maxM)}
	}

	// Derive exact spherical cap envelope using earthRadiusMeters (same R as HaversineMeters),
	// adding a tiny 1e-5 m safety margin so boundary points accepted by HaversineMeters are never excluded.
	const degToRad = math.Pi / 180.0
	const radToDeg = 180.0 / math.Pi
	delta := (radiusM + 1e-5) / earthRadiusMeters
	latRad := lat * degToRad
	dLatDeg := delta * radToDeg
	sinRatio := math.Sin(delta) / math.Cos(latRad)
	if sinRatio > 1.0 {
		sinRatio = 1.0
	}
	dLonDeg := math.Asin(sinRatio) * radToDeg

	b := BBox{
		MinLon: floorCoord7(lon - dLonDeg),
		MinLat: floorCoord7(lat - dLatDeg),
		MaxLon: ceilCoord7(lon + dLonDeg),
		MaxLat: ceilCoord7(lat + dLatDeg),
	}
	clipped := false
	if b.MinLon < SpainMinLon {
		b.MinLon = SpainMinLon
		clipped = true
	}
	if b.MaxLon > SpainMaxLon {
		b.MaxLon = SpainMaxLon
		clipped = true
	}
	if b.MinLat < SpainMinLat {
		b.MinLat = SpainMinLat
		clipped = true
	}
	if b.MaxLat > SpainMaxLat {
		b.MaxLat = SpainMaxLat
		clipped = true
	}
	wireBBox, err := ValidateWireBBox(b.FormatOGC(), maxSpanDeg)
	if err != nil {
		var ve *ValidationError
		if maxSpanDeg > 0 && strings.Contains(err.Error(), "exceeds maximum safe span") {
			localMaxM := maxUsableRadiusMetersAtLat(lat, maxSpanDeg)
			if maxSpanDeg <= MaxToponymBBoxSpanDeg {
				localMaxM = math.Floor(localMaxM)
				ve = &ValidationError{
					Message: fmt.Sprintf("%s at lat %.4f° (maximum usable radius at this latitude is %.0f m; bbox span depends on latitude)",
						err.Error(), lat, localMaxM),
				}
			} else {
				localMaxKM := math.Floor((localMaxM/1000.0)*10.0) / 10.0
				ve = &ValidationError{
					Message: fmt.Sprintf("%s at lat %.4f° (maximum usable radius at this latitude is %.1f km; bbox span depends on latitude)",
						err.Error(), lat, localMaxKM),
				}
			}
			return BBox{}, clipped, ve
		}
		return BBox{}, clipped, err
	}
	return wireBBox, clipped, nil
}

// HaversineMeters computes full-precision spherical great-circle distance in meters (R = 6,371,008.8 m).
func HaversineMeters(lat1, lon1, lat2, lon2 float64) float64 {
	const degToRad = math.Pi / 180.0
	phi1 := lat1 * degToRad
	phi2 := lat2 * degToRad
	dPhi := (lat2 - lat1) * degToRad
	dLam := (lon2 - lon1) * degToRad

	sinDPhi := math.Sin(dPhi / 2.0)
	sinDLam := math.Sin(dLam / 2.0)
	a := sinDPhi*sinDPhi + math.Cos(phi1)*math.Cos(phi2)*sinDLam*sinDLam
	if a < 0 {
		a = 0
	}
	if a > 1 {
		a = 1
	}
	c := 2.0 * math.Atan2(math.Sqrt(a), math.Sqrt(1.0-a))
	return earthRadiusMeters * c
}

// ParseWKTPoint parses a WKT POINT string such as "POINT(-7.86938 43.77252)" or "POINT Z (-7.86938 43.77252 10)"
// and returns (lat, lon, true) if valid CRS84/WGS84 coordinates were extracted and all declared
// ordinates are valid finite numbers matching the declared dimensionality.
func ParseWKTPoint(raw string) (lat, lon float64, ok bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, 0, false
	}
	upper := strings.ToUpper(s)
	if !strings.HasPrefix(upper, "POINT") {
		return 0, 0, false
	}
	rest := strings.TrimSpace(s[len("POINT"):])
	expectedDims := 2
	upperRest := strings.ToUpper(rest)
	switch {
	case strings.HasPrefix(upperRest, "ZM"):
		expectedDims = 4
		rest = strings.TrimSpace(rest[2:])
	case strings.HasPrefix(upperRest, "Z") || strings.HasPrefix(upperRest, "M"):
		expectedDims = 3
		rest = strings.TrimSpace(rest[1:])
	}
	if !strings.HasPrefix(rest, "(") || !strings.HasSuffix(rest, ")") {
		return 0, 0, false
	}
	inner := strings.TrimSpace(rest[1 : len(rest)-1])
	fields := strings.Fields(inner)
	if len(fields) != expectedDims {
		return 0, 0, false
	}
	lonVal, err := ParseExactJSONFloat64([]byte(fields[0]))
	if err != nil {
		return 0, 0, false
	}
	latVal, err := ParseExactJSONFloat64([]byte(fields[1]))
	if err != nil {
		return 0, 0, false
	}
	for i := 2; i < len(fields); i++ {
		if _, err := ParseExactJSONFloat64([]byte(fields[i])); err != nil {
			return 0, 0, false
		}
	}
	if lonVal < -180 || lonVal > 180 || latVal < -90 || latVal > 90 {
		return 0, 0, false
	}
	return latVal, lonVal, true
}

// evaluateOGCPageCompleteness reports offset-aware continuation state, completeness ("complete",
// "partial", or "unknown"), and warning text for a single OGC API Features page.
func evaluateOGCPageCompleteness(collection string, matched *int, rawCount, reqLimit, offset int, hasNextLink bool) (truncated bool, hasMore *bool, completeness string, warning string) {
	endPos := offset + rawCount
	if matched != nil {
		more := endPos < *matched || hasNextLink
		if more {
			t := true
			return true, &t, "partial", fmt.Sprintf("more features remain on %s: page covers offset %d..%d of %d matched features (increase --limit up to %d or use --offset / narrow --bbox)",
				collection, offset, endPos, *matched, MaxLimit)
		}
		f := false
		return false, &f, "complete", ""
	}
	if hasNextLink {
		t := true
		return true, &t, "partial", fmt.Sprintf("more features remain on %s: upstream omitted numberMatched but advertised a rel=next continuation link beyond %d returned features", collection, rawCount)
	}
	if reqLimit > 0 && rawCount == reqLimit {
		return false, nil, "unknown", fmt.Sprintf("completeness unknown on %s: upstream returned a full page (%d features) without numberMatched or a rel=next link", collection, rawCount)
	}
	f := false
	return false, &f, "complete", ""
}

// ValidateStationQuery validates StationQuery parameters pre-I/O and returns resolved query plan.
func ValidateStationQuery(q StationQuery, strictCanonicalNetwork bool) (network string, bbox *BBox, limit int, provFolded string, summary QuerySummary, err error) {
	network, err = ValidateGeodeticNetwork(q.Network, strictCanonicalNetwork)
	if err != nil {
		return "", nil, 0, "", QuerySummary{}, err
	}

	hasID := q.HasID || q.ID != ""
	hasBBox := q.BBox != nil
	hasLat := q.Lat != nil
	hasLon := q.Lon != nil
	hasRad := q.RadiusKM != nil
	hasSpatial := hasBBox || hasLat || hasLon || hasRad
	hasProv := q.HasProvince || q.Province != ""
	hasOff := q.HasOffset || q.Offset != 0

	if hasID && (hasSpatial || hasProv || hasOff) {
		return "", nil, 0, "", QuerySummary{}, &ValidationError{Message: "cannot combine id lookup with spatial, province, or offset parameters"}
	}
	if hasID {
		id, err := ValidateStationID(q.ID)
		if err != nil {
			return "", nil, 0, "", QuerySummary{}, err
		}
		if q.Limit != 0 && q.Limit != 1 {
			return "", nil, 0, "", QuerySummary{}, &ValidationError{Message: "limit other than 1 is not valid with exact station id lookup"}
		}
		sg := q.SkipGeometry
		sum := QuerySummary{
			Mode:    "id",
			Network: network,
			ID:      id,
		}
		if sg {
			sum.SkipGeometry = &sg
		}
		return network, nil, 1, "", sum, nil
	}

	limit = q.Limit
	if limit == 0 {
		if network == CollectionMareografos {
			limit = DefaultTideLimit
		} else {
			limit = DefaultStationsLimit
		}
	}
	if limit < MinLimit || limit > MaxLimit {
		return "", nil, 0, "", QuerySummary{}, &ValidationError{Message: fmt.Sprintf("invalid limit %d: must be between %d and %d (IGN OGC API times out on large limits)", q.Limit, MinLimit, MaxLimit)}
	}
	if q.Offset < 0 || q.Offset > MaxOffset {
		return "", nil, 0, "", QuerySummary{}, &ValidationError{Message: fmt.Sprintf("invalid offset %d: must be between 0 and %d", q.Offset, MaxOffset)}
	}

	if hasProv && strings.TrimSpace(q.Province) == "" {
		return "", nil, 0, "", QuerySummary{}, &ValidationError{Message: "province filter must not be empty"}
	}
	provClean, provFold, err := ValidateProvinceFilter(q.Province)
	if err != nil {
		return "", nil, 0, "", QuerySummary{}, err
	}
	if provClean != "" && network == CollectionMareografos {
		return "", nil, 0, "", QuerySummary{}, &ValidationError{Message: "province filter is not supported on red_mareografos (upstream tide-gauge records do not include a province field)"}
	}

	if hasBBox && (hasLat || hasLon || hasRad) {
		return "", nil, 0, "", QuerySummary{}, &ValidationError{Message: "cannot combine bbox with lat/lon/radius_km; use either bbox or lat+lon"}
	}
	if hasRad && (!hasLat || !hasLon) {
		return "", nil, 0, "", QuerySummary{}, &ValidationError{Message: "radius_km requires both lat and lon"}
	}
	if hasLat != hasLon {
		return "", nil, 0, "", QuerySummary{}, &ValidationError{Message: "both lat and lon are required together"}
	}

	limVal := limit
	sum := QuerySummary{
		Mode:     "list",
		Network:  network,
		Province: provClean,
		Limit:    &limVal,
	}
	if q.Offset > 0 {
		offVal := q.Offset
		sum.Offset = &offVal
	}
	if q.SkipGeometry {
		sg := true
		sum.SkipGeometry = &sg
	}

	if hasBBox {
		wireBBox, err := ValidateWireBBox(q.BBox.FormatOGC(), MaxStationBBoxSpanDeg)
		if err != nil {
			return "", nil, 0, "", QuerySummary{}, err
		}
		arr := wireBBox.Array()
		sum.Mode = "bbox"
		sum.BBox = &arr
		return network, &wireBBox, limit, provFold, sum, nil
	}

	if hasLat && hasLon {
		radKM := DefaultStationRadiusKM
		if network == CollectionMareografos {
			radKM = DefaultTideRadiusKM
		}
		if hasRad {
			radKM = *q.RadiusKM
		}
		if math.IsNaN(radKM) || math.IsInf(radKM, 0) || radKM < MinStationRadiusKM || radKM > MaxStationRadiusKM {
			return "", nil, 0, "", QuerySummary{}, &ValidationError{Message: fmt.Sprintf("invalid radius_km %v: must be between %.1f and %.1f km", radKM, MinStationRadiusKM, MaxStationRadiusKM)}
		}
		wireBBox, err := BBoxFromPointRadiusMeters(*q.Lat, *q.Lon, radKM*1000.0, MinStationRadiusKM*1000.0, MaxStationRadiusKM*1000.0, MaxStationBBoxSpanDeg)
		if err != nil {
			return "", nil, 0, "", QuerySummary{}, err
		}
		arr := wireBBox.Array()
		latV, lonV, radV := *q.Lat, *q.Lon, radKM
		sum.Mode = "point_radius"
		sum.Lat = &latV
		sum.Lon = &lonV
		sum.RadiusKM = &radV
		sum.BBox = &arr
		return network, &wireBBox, limit, provFold, sum, nil
	}

	return network, nil, limit, provFold, sum, nil
}

// ValidateNearbyToponymsQuery validates spatial parameters for OGC namedplace queries pre-I/O.
func ValidateNearbyToponymsQuery(q NearbyToponymsQuery) (bbox BBox, limit int, radiusM *float64, summary QuerySummary, err error) {
	limit = q.Limit
	if limit == 0 {
		limit = DefaultToponymsLimit
	}
	if limit < MinLimit || limit > MaxLimit {
		return BBox{}, 0, nil, QuerySummary{}, &ValidationError{Message: fmt.Sprintf("invalid limit %d: must be between %d and %d", q.Limit, MinLimit, MaxLimit)}
	}
	if q.Offset < 0 || q.Offset > MaxOffset {
		return BBox{}, 0, nil, QuerySummary{}, &ValidationError{Message: fmt.Sprintf("invalid offset %d: must be between 0 and %d", q.Offset, MaxOffset)}
	}

	hasBBox := q.BBox != nil
	hasLat := q.Lat != nil
	hasLon := q.Lon != nil
	hasRad := q.RadiusM != nil

	if hasBBox && (hasLat || hasLon || hasRad) {
		return BBox{}, 0, nil, QuerySummary{}, &ValidationError{Message: "cannot combine bbox with lat/lon/radius_m; use either bbox or lat+lon"}
	}
	if !hasBBox {
		if !hasLat && !hasLon {
			return BBox{}, 0, nil, QuerySummary{}, &ValidationError{Message: "nearby toponym query requires either bbox or lat+lon"}
		}
		if !hasLat || !hasLon {
			return BBox{}, 0, nil, QuerySummary{}, &ValidationError{Message: "both lat and lon are required together"}
		}
		rad := DefaultToponymRadiusM
		if hasRad {
			rad = *q.RadiusM
		}
		if math.IsNaN(rad) || math.IsInf(rad, 0) || rad < MinToponymRadiusM || rad > MaxToponymRadiusM {
			return BBox{}, 0, nil, QuerySummary{}, &ValidationError{Message: fmt.Sprintf("invalid radius_m %v: must be between %.0f and %.0f meters", rad, MinToponymRadiusM, MaxToponymRadiusM)}
		}
		wireBBox, err := BBoxFromPointRadiusMeters(*q.Lat, *q.Lon, rad, MinToponymRadiusM, MaxToponymRadiusM, MaxToponymBBoxSpanDeg)
		if err != nil {
			return BBox{}, 0, nil, QuerySummary{}, err
		}
		arr := wireBBox.Array()
		latV, lonV, radV, limV := *q.Lat, *q.Lon, rad, limit
		sum := QuerySummary{
			Mode:    "point_radius",
			Lat:     &latV,
			Lon:     &lonV,
			RadiusM: &radV,
			BBox:    &arr,
			Limit:   &limV,
		}
		if q.Offset > 0 {
			offV := q.Offset
			sum.Offset = &offV
		}
		return wireBBox, limit, &radV, sum, nil
	}

	wireBBox, err := ValidateWireBBox(q.BBox.FormatOGC(), MaxToponymBBoxSpanDeg)
	if err != nil {
		return BBox{}, 0, nil, QuerySummary{}, err
	}
	arr := wireBBox.Array()
	limV := limit
	sum := QuerySummary{
		Mode:  "bbox",
		BBox:  &arr,
		Limit: &limV,
	}
	if q.Offset > 0 {
		offV := q.Offset
		sum.Offset = &offV
	}
	return wireBBox, limit, nil, sum, nil
}

// ValidateToponymSearchQuery validates text search parameters for visualizadores.ign.es/api/NGBE pre-I/O.
func ValidateToponymSearchQuery(q ToponymSearchQuery) (cleanQuery, provClean, provFolded string, page, limit int, summary QuerySummary, err error) {
	cleanQuery, err = ValidateToponymQuery(q.Query)
	if err != nil {
		return "", "", "", 0, 0, QuerySummary{}, err
	}
	if (q.HasProvince || q.Province != "") && strings.TrimSpace(q.Province) == "" {
		return "", "", "", 0, 0, QuerySummary{}, &ValidationError{Message: "province filter must not be empty"}
	}
	provClean, provFolded, err = ValidateProvinceFilter(q.Province)
	if err != nil {
		return "", "", "", 0, 0, QuerySummary{}, err
	}
	page = q.Page
	if page == 0 {
		page = MinPage
	}
	if page < MinPage || page > MaxPage {
		return "", "", "", 0, 0, QuerySummary{}, &ValidationError{Message: fmt.Sprintf("invalid page %d: must be between %d and %d", q.Page, MinPage, MaxPage)}
	}
	limit = q.Limit
	if limit == 0 {
		limit = DefaultToponymsLimit
	}
	if limit < MinLimit || limit > MaxLimit {
		return "", "", "", 0, 0, QuerySummary{}, &ValidationError{Message: fmt.Sprintf("invalid limit %d: must be between %d and %d", q.Limit, MinLimit, MaxLimit)}
	}
	pageV, limV := page, limit
	sum := QuerySummary{
		Mode:     "text_search",
		Query:    cleanQuery,
		Province: provClean,
		Page:     &pageV,
		Limit:    &limV,
	}
	return cleanQuery, provClean, provFolded, page, limit, sum, nil
}
