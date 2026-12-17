package geodesia

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/url"
	"strconv"
	"strings"
)

const (
	maxUpstreamJSONDepth  = 32
	maxUpstreamJSONTokens = 250000
	maxUpstreamObjectKeys = 2048
	maxCollections        = 100
	maxDecodedFeatures    = 500
	maxNGBEPageItems      = 1000
	maxCollectionLinks    = 100
	maxCollectionKeywords = 256
	maxExtentBBoxes       = 64
	maxSecondaryNetworks  = 32
	coordDisagreementMaxM = 500.0
)

var (
	errArrayLimitExceeded = errors.New("JSON array exceeded maximum allowed element count")

	fcKnownKeys = map[string]bool{
		"type":           true,
		"numberMatched":  true,
		"numberReturned": true,
		"timeStamp":      true,
		"features":       true,
		"links":          true,
	}
	featureKnownKeys = map[string]bool{
		"type":       true,
		"id":         true,
		"geometry":   true,
		"properties": true,
		"links":      true,
		"prev":       true,
		"next":       true,
	}
	geomKnownKeys = map[string]bool{
		"type":        true,
		"coordinates": true,
	}
	linkKnownKeys = map[string]bool{
		"rel":  true,
		"href": true,
	}
	collectionsRootKnownKeys = map[string]bool{
		"collections": true,
	}
	collectionKnownKeys = map[string]bool{
		"id":          true,
		"title":       true,
		"description": true,
		"keywords":    true,
		"extent":      true,
	}
	extentKnownKeys = map[string]bool{
		"spatial": true,
	}
	spatialExtentKnownKeys = map[string]bool{
		"bbox": true,
		"crs":  true,
	}
	ngbeRootKnownKeys = map[string]bool{
		"data":  true,
		"total": true,
		"page":  true,
		"limit": true,
	}
	ergnssPropKnownKeys = map[string]bool{
		"nombre":            true,
		"cod_iers":          true,
		"red_principal":     true,
		"red_secundaria":    true,
		"fecha_ins":         true,
		"localizacion":      true,
		"nombre_muni":       true,
		"nombre_prov":       true,
		"latitud":           true,
		"longitud":          true,
		"alt_orto":          true,
		"altura_elipsoidal": true,
		"x_UTM":             true,
		"y_UTM":             true,
		"huso":              true,
		"cartX":             true,
		"cartY":             true,
		"cartZ":             true,
		"resena":            true,
		"log":               true,
	}
	regenteROIPropKnownKeys = map[string]bool{
		"nombre":        true,
		"municipio":     true,
		"cod_municipio": true,
		"provincia":     true,
		"cod_provincia": true,
		"hoja":          true,
		"fecha_const":   true,
		"lat_etrs89":    true,
		"long_etrs89":   true,
		"alt_orto":      true,
		"alt_elip":      true,
		"x_etrs89":      true,
		"y_etrs89":      true,
		"huso":          true,
		"resena":        true,
	}
	rednapPropKnownKeys = map[string]bool{
		"nombre":             true,
		"nombre_muni":        true,
		"nombre_prov":        true,
		"tipo":               true,
		"nodo":               true,
		"linea":              true,
		"grupo":              true,
		"latitud_etrs89":     true,
		"longitud_etrs89":    true,
		"ortometrica":        true,
		"altitud_elipsoidal": true,
		"resena":             true,
		"resena_linea":       true,
	}
	mareografosPropKnownKeys = map[string]bool{
		"latitud_etrs89":  true,
		"longitud_etrs89": true,
		"resena":          true,
		"estacion_ergnss": true,
		"enlace_psmsl":    true,
	}
	namedPlacePropKnownKeys = map[string]bool{
		"etiqueta":    true,
		"tipo":        true,
		"tiponombre":  true,
		"fecha":       true,
		"codigo_ngbe": true,
		"fuente":      true,
	}
	ngbeViewerItemKnownKeys = map[string]bool{
		"id":                       true,
		"identificador_geografico": true,
		"nombre_extendido":         true,
		"nombre_variante_1":        true,
		"nombre_variante_2":        true,
		"nombre_variante_3":        true,
		"nombre_alternativo_2":     true,
		"nombre_alternativo_3":     true,
		"codigo_ngbe":              true,
		"codigo_ngbe_text":         true,
		"idioma_idg":               true,
		"estatus_idg":              true,
		"provincias_nombre":        true,
		"provincias_id":            true,
		"codigo_ine":               true,
		"hojamtn_25":               true,
		"fuente_idg":               true,
		"geometry":                 true,
	}
)

func propKnownKeysForCollection(collection string) map[string]bool {
	switch collection {
	case CollectionERGNSS:
		return ergnssPropKnownKeys
	case CollectionREGENTE, CollectionROI:
		return regenteROIPropKnownKeys
	case CollectionREDNAP:
		return rednapPropKnownKeys
	case CollectionMareografos:
		return mareografosPropKnownKeys
	case CollectionNamedPlace:
		return namedPlacePropKnownKeys
	default:
		return nil
	}
}

type jsonContainerFrame struct {
	kind      byte // '{' or '['
	expectKey bool
	seenKeys  map[string]struct{}
}

// validateUpstreamJSON performs single-pass streaming validation rejecting duplicate keys
// at any nesting depth and enforcing depth, object-width, and total token budgets.
func validateUpstreamJSON(raw []byte) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()

	var stack []jsonContainerFrame
	sawRoot := false
	tokensSeen := 0

	for {
		tok, err := dec.Token()
		if errors.Is(err, io.EOF) {
			if !sawRoot || len(stack) != 0 {
				return errors.New("unexpected EOF in upstream JSON")
			}
			return nil
		}
		if err != nil {
			return errors.New("malformed upstream JSON token")
		}
		tokensSeen++
		if tokensSeen > maxUpstreamJSONTokens {
			return errors.New("upstream JSON token budget exceeded")
		}

		if delim, ok := tok.(json.Delim); ok {
			switch delim {
			case '{':
				if len(stack) >= maxUpstreamJSONDepth {
					return errors.New("upstream JSON nesting depth exceeded")
				}
				sawRoot = true
				stack = append(stack, jsonContainerFrame{
					kind:      '{',
					expectKey: true,
					seenKeys:  make(map[string]struct{}),
				})
			case '[':
				if len(stack) >= maxUpstreamJSONDepth {
					return errors.New("upstream JSON nesting depth exceeded")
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
				return errors.New("unexpected JSON delimiter")
			}
			continue
		}

		sawRoot = true
		if len(stack) > 0 && stack[len(stack)-1].kind == '{' {
			top := &stack[len(stack)-1]
			if top.expectKey {
				key, ok := tok.(string)
				if !ok {
					return errors.New("expected string object key")
				}
				if _, dup := top.seenKeys[key]; dup {
					return fmt.Errorf("duplicate JSON object key at depth %d", len(stack))
				}
				if len(top.seenKeys) >= maxUpstreamObjectKeys {
					return errors.New("upstream JSON object key count exceeded safety limit")
				}
				top.seenKeys[key] = struct{}{}
				top.expectKey = false
			} else {
				top.expectKey = true
			}
		}
	}
}

func skipJSONValue(dec *json.Decoder) error {
	tok, err := dec.Token()
	if err != nil {
		return errors.New("invalid JSON object value")
	}
	delim, ok := tok.(json.Delim)
	if !ok {
		return nil
	}
	depth := 1
	for depth > 0 {
		t, err := dec.Token()
		if err != nil {
			return errors.New("invalid JSON object value")
		}
		if d, isDelim := t.(json.Delim); isDelim {
			switch d {
			case '{', '[':
				depth++
				if depth > maxUpstreamJSONDepth {
					return errors.New("upstream JSON nesting depth exceeded")
				}
			case '}', ']':
				depth--
			}
		}
	}
	_ = delim
	return nil
}

// decodeExactObject decodes a JSON object with exact case-sensitive keys, rejecting duplicate
// keys, excessive object width, and case-variant aliases of any known schema key.
// When knownKeys is non-nil, values for unknown extension keys are streamed past without retaining raw copies.
func decodeExactObject(raw []byte, knownKeys map[string]bool) (map[string]json.RawMessage, error) {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, errors.New("expected JSON object")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	tok, err := dec.Token()
	if err != nil {
		return nil, errors.New("invalid JSON object")
	}
	if d, ok := tok.(json.Delim); !ok || d != '{' {
		return nil, errors.New("expected JSON object")
	}
	fields := make(map[string]json.RawMessage)
	seen := make(map[string]struct{})
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return nil, errors.New("invalid JSON object key")
		}
		key, ok := keyTok.(string)
		if !ok {
			return nil, errors.New("expected string object key")
		}
		if _, dup := seen[key]; dup {
			return nil, errors.New("duplicate JSON object key")
		}
		if len(seen) >= maxUpstreamObjectKeys {
			return nil, errors.New("JSON object key count exceeded safety limit")
		}
		seen[key] = struct{}{}
		keep := true
		if knownKeys != nil && !knownKeys[key] {
			for canonical := range knownKeys {
				if strings.EqualFold(key, canonical) {
					return nil, fmt.Errorf("ambiguous case-variant alias for canonical field %q", canonical)
				}
			}
			keep = false
		}
		if !keep {
			if err := skipJSONValue(dec); err != nil {
				return nil, err
			}
			continue
		}
		var val json.RawMessage
		if err := dec.Decode(&val); err != nil {
			return nil, errors.New("invalid JSON object value")
		}
		fields[key] = val
	}
	endTok, err := dec.Token()
	if err != nil {
		return nil, errors.New("unterminated JSON object")
	}
	if d, ok := endTok.(json.Delim); !ok || d != '}' {
		return nil, errors.New("unterminated JSON object")
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return nil, errors.New("unexpected trailing tokens after JSON object")
	}
	return fields, nil
}

func decodeBoundedArray(raw []byte, maxItems int) ([]json.RawMessage, error) {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || trimmed[0] != '[' {
		return nil, errors.New("expected JSON array")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	tok, err := dec.Token()
	if err != nil {
		return nil, errors.New("invalid JSON array")
	}
	if d, ok := tok.(json.Delim); !ok || d != '[' {
		return nil, errors.New("expected JSON array")
	}
	items := make([]json.RawMessage, 0)
	for dec.More() {
		if len(items) >= maxItems {
			return nil, errArrayLimitExceeded
		}
		var elem json.RawMessage
		if err := dec.Decode(&elem); err != nil {
			return nil, errors.New("invalid JSON array element")
		}
		items = append(items, elem)
	}
	endTok, err := dec.Token()
	if err != nil {
		return nil, errors.New("unterminated JSON array")
	}
	if d, ok := endTok.(json.Delim); !ok || d != ']' {
		return nil, errors.New("unterminated JSON array")
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return nil, errors.New("unexpected trailing tokens after JSON array")
	}
	return items, nil
}

func decodeStrictJSONString(raw json.RawMessage) (string, error) {
	t := trimJSONWhitespace(raw)
	if len(t) == 0 || t[0] != '"' {
		return "", errors.New("expected JSON string")
	}
	var s string
	if err := json.Unmarshal(t, &s); err != nil {
		return "", errors.New("invalid JSON string")
	}
	return s, nil
}

func decodeOptionalJSONString(raw json.RawMessage, present bool, fieldName string) (string, error) {
	if !present {
		return "", nil
	}
	t := trimJSONWhitespace(raw)
	if len(t) == 0 || bytes.Equal(t, []byte("null")) {
		return "", nil
	}
	s, err := decodeStrictJSONString(t)
	if err != nil {
		return "", fmt.Errorf("field %q must be a string", fieldName)
	}
	return s, nil
}

func decodeOptionalNonNegInt(raw json.RawMessage, fieldName string) (*int, error) {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	v, err := ParseExactJSONInt64(trimmed)
	if err != nil {
		return nil, fmt.Errorf("field %q must be a non-negative integer", fieldName)
	}
	if v < 0 || v > math.MaxInt {
		return nil, fmt.Errorf("field %q out of non-negative integer range", fieldName)
	}
	iv := int(v)
	return &iv, nil
}

func extractCollectionIDFromHref(href string) string {
	trimmed := strings.TrimSpace(href)
	if trimmed == "" {
		return ""
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return ""
	}
	segs := strings.Split(strings.Trim(u.Path, "/"), "/")
	for i := 0; i < len(segs)-1; i++ {
		if segs[i] == "collections" && segs[i+1] != "" {
			return segs[i+1]
		}
	}
	return ""
}

func inspectLinks(rawLinks json.RawMessage, expectedCollection string) (hasActionableNext bool, err error) {
	trimmed := trimJSONWhitespace(rawLinks)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return false, nil
	}
	if trimmed[0] != '[' {
		return false, errors.New("links must be a JSON array")
	}
	items, err := decodeBoundedArray(trimmed, maxCollectionLinks)
	if err != nil {
		if errors.Is(err, errArrayLimitExceeded) {
			return false, fmt.Errorf("links array exceeded %d-entry safety limit", maxCollectionLinks)
		}
		return false, err
	}
	for _, item := range items {
		ti := trimJSONWhitespace(item)
		if len(ti) == 0 || ti[0] != '{' {
			continue
		}
		fields, err := decodeExactObject(ti, linkKnownKeys)
		if err != nil {
			return false, err
		}
		rawRel, hasRel := fields["rel"]
		if !hasRel {
			continue
		}
		rel, err := decodeStrictJSONString(rawRel)
		if err != nil {
			continue
		}
		relNorm := strings.TrimSpace(rel)
		var href string
		if rawHref, hasHref := fields["href"]; hasHref {
			if h, herr := decodeStrictJSONString(rawHref); herr == nil {
				href = strings.TrimSpace(h)
			}
		}
		if equalFoldASCII(relNorm, "next") {
			if href != "" {
				hasActionableNext = true
			}
		}
		if expectedCollection != "" && equalFoldASCII(relNorm, "collection") && href != "" {
			if linkedCol := extractCollectionIDFromHref(href); linkedCol != "" && linkedCol != expectedCollection {
				return false, fmt.Errorf("advertised contradictory collection link (expected %s)", expectedCollection)
			}
		}
	}
	return hasActionableNext, nil
}

type rawFeature struct {
	Type       string
	ID         json.RawMessage
	Geometry   json.RawMessage
	Properties map[string]json.RawMessage
}

type decodedFeatureCollection struct {
	NumberMatched  *int
	NumberReturned *int
	TimeStamp      string
	HasNextLink    bool
	Features       []rawFeature
}

func decodeFeatureObject(raw []byte, label, collection string) (rawFeature, error) {
	ti := trimJSONWhitespace(raw)
	if len(ti) == 0 || ti[0] != '{' {
		return rawFeature{}, &UpstreamError{Message: fmt.Sprintf("IGN %s is not a JSON object", label)}
	}
	ff, err := decodeExactObject(ti, featureKnownKeys)
	if err != nil {
		return rawFeature{}, &UpstreamError{Message: fmt.Sprintf("IGN %s had invalid JSON structure: %s", label, err.Error())}
	}
	ftRaw, okFT := ff["type"]
	if !okFT {
		return rawFeature{}, &UpstreamError{Message: fmt.Sprintf("IGN %s missing required type", label)}
	}
	ft, err := decodeStrictJSONString(ftRaw)
	if err != nil || ft != "Feature" {
		return rawFeature{}, &UpstreamError{Message: fmt.Sprintf("IGN %s had unexpected type (expected Feature)", label)}
	}
	if rawLinks, okL := ff["links"]; okL {
		if _, lerr := inspectLinks(rawLinks, collection); lerr != nil {
			return rawFeature{}, &UpstreamError{Message: fmt.Sprintf("IGN %s links invalid: %s", label, lerr.Error())}
		}
	}
	var props map[string]json.RawMessage
	if rawProps, okP := ff["properties"]; okP {
		tp := trimJSONWhitespace(rawProps)
		if len(tp) > 0 && !bytes.Equal(tp, []byte("null")) {
			props, err = decodeExactObject(tp, propKnownKeysForCollection(collection))
			if err != nil {
				return rawFeature{}, &UpstreamError{Message: fmt.Sprintf("IGN %s properties invalid: %s", label, err.Error())}
			}
		}
	}
	return rawFeature{
		Type:       ft,
		ID:         ff["id"],
		Geometry:   ff["geometry"],
		Properties: props,
	}, nil
}

func decodeSingleFeature(body []byte, collection string) (rawFeature, error) {
	if err := validateUpstreamJSON(body); err != nil {
		return rawFeature{}, &UpstreamError{Message: "IGN item response failed JSON validation: " + err.Error()}
	}
	return decodeFeatureObject(body, "item", collection)
}

func decodeFeatureCollection(body []byte, collection string) (*decodedFeatureCollection, error) {
	if err := validateUpstreamJSON(body); err != nil {
		return nil, &UpstreamError{Message: "IGN response failed JSON validation: " + err.Error()}
	}
	if len(body) == 0 || body[0] != '{' {
		return nil, &UpstreamError{Message: "IGN items response was not a JSON object"}
	}
	top, err := decodeExactObject(body, fcKnownKeys)
	if err != nil {
		return nil, &UpstreamError{Message: "IGN items response had invalid GeoJSON structure: " + err.Error()}
	}

	rawType, okType := top["type"]
	if !okType {
		return nil, &UpstreamError{Message: "IGN items response missing required GeoJSON type"}
	}
	fcType, err := decodeStrictJSONString(rawType)
	if err != nil || fcType != "FeatureCollection" {
		return nil, &UpstreamError{Message: "IGN items response had unexpected GeoJSON type (expected FeatureCollection)"}
	}

	matched, err := decodeOptionalNonNegInt(top["numberMatched"], "numberMatched")
	if err != nil {
		return nil, &UpstreamError{Message: "IGN items response: " + err.Error()}
	}
	returned, err := decodeOptionalNonNegInt(top["numberReturned"], "numberReturned")
	if err != nil {
		return nil, &UpstreamError{Message: "IGN items response: " + err.Error()}
	}
	tsRaw, hasTS := top["timeStamp"]
	ts, err := decodeOptionalJSONString(tsRaw, hasTS, "timeStamp")
	if err != nil {
		return nil, &UpstreamError{Message: "IGN items response: " + err.Error()}
	}
	hasNext, err := inspectLinks(top["links"], collection)
	if err != nil {
		return nil, &UpstreamError{Message: "IGN items response links invalid: " + err.Error()}
	}

	featRaw := trimJSONWhitespace(top["features"])
	if len(featRaw) == 0 || featRaw[0] != '[' {
		return nil, &UpstreamError{Message: "IGN items response missing required features array"}
	}

	rawItems, err := decodeBoundedArray(featRaw, maxDecodedFeatures)
	if err != nil {
		if errors.Is(err, errArrayLimitExceeded) {
			return nil, &UpstreamError{Message: fmt.Sprintf("IGN items response exceeded %d-feature safety limit", maxDecodedFeatures)}
		}
		return nil, &UpstreamError{Message: "IGN items response had invalid features array"}
	}

	features := make([]rawFeature, 0, len(rawItems))
	seenIDs := make(map[string]struct{}, len(rawItems))
	for i, item := range rawItems {
		f, err := decodeFeatureObject(item, fmt.Sprintf("feature[%d]", i), collection)
		if err != nil {
			return nil, err
		}
		if idStr, okID := decodeFeatureID(f.ID); okID && idStr != "" {
			if _, dup := seenIDs[idStr]; dup {
				return nil, &UpstreamError{Message: fmt.Sprintf("IGN %s response contained duplicate feature id", collection)}
			}
			seenIDs[idStr] = struct{}{}
		}
		features = append(features, f)
	}

	return &decodedFeatureCollection{
		NumberMatched:  matched,
		NumberReturned: returned,
		TimeStamp:      strings.TrimSpace(ts),
		HasNextLink:    hasNext,
		Features:       features,
	}, nil
}

func validateFeatureCollectionCounts(fc *decodedFeatureCollection, collection string, limit, offset int) error {
	n := len(fc.Features)
	if limit > 0 && n > limit {
		return &UpstreamError{Message: fmt.Sprintf("IGN %s response returned %d features exceeding requested limit %d", collection, n, limit)}
	}
	if fc.NumberReturned != nil && *fc.NumberReturned != n {
		return &UpstreamError{Message: fmt.Sprintf("IGN %s response numberReturned (%d) does not match features array length (%d)", collection, *fc.NumberReturned, n)}
	}
	if fc.NumberMatched != nil {
		matched := *fc.NumberMatched
		if matched < n {
			return &UpstreamError{Message: fmt.Sprintf("IGN %s response numberMatched (%d) is smaller than returned feature count (%d)", collection, matched, n)}
		}
		if limit > 0 && n == 0 && offset < matched {
			return &UpstreamError{Message: fmt.Sprintf("IGN %s response returned 0 features at offset %d despite numberMatched=%d", collection, offset, matched)}
		}
		if offset > 0 && n > 0 && matched-n < offset {
			return &UpstreamError{Message: fmt.Sprintf("IGN %s response numberMatched (%d) is smaller than offset (%d) + returned features (%d)", collection, matched, offset, n)}
		}
	}
	return nil
}

// decodeNetworks decodes GET /collections?f=json and strictly filters to ONLY the 6 supported IGN
// collections (excluding administrativeunit, administrativeboundary, nuc, opob, sin_toponimo).
func decodeNetworks(body []byte) (*NetworksResult, error) {
	if err := validateUpstreamJSON(body); err != nil {
		return nil, &UpstreamError{Message: "IGN collections response failed JSON validation: " + err.Error()}
	}
	if len(body) == 0 || body[0] != '{' {
		return nil, &UpstreamError{Message: "IGN collections response was not a JSON object"}
	}
	top, err := decodeExactObject(body, collectionsRootKnownKeys)
	if err != nil {
		return nil, &UpstreamError{Message: "IGN collections response had invalid structure: " + err.Error()}
	}
	trimmedCols := trimJSONWhitespace(top["collections"])
	if len(trimmedCols) == 0 || trimmedCols[0] != '[' {
		return nil, &UpstreamError{Message: "IGN collections response missing required collections array"}
	}
	rawItems, err := decodeBoundedArray(trimmedCols, maxCollections)
	if err != nil {
		if errors.Is(err, errArrayLimitExceeded) {
			return nil, &UpstreamError{Message: fmt.Sprintf("IGN collections response exceeded %d-collection safety limit", maxCollections)}
		}
		return nil, &UpstreamError{Message: "IGN collections response had invalid collections array"}
	}

	byID := make(map[string]NetworkSummary)
	seenColIDs := make(map[string]struct{}, len(rawItems))
	for i, item := range rawItems {
		ti := trimJSONWhitespace(item)
		if len(ti) == 0 || ti[0] != '{' {
			return nil, &UpstreamError{Message: fmt.Sprintf("IGN collection[%d] is not a JSON object", i)}
		}
		cf, err := decodeExactObject(ti, collectionKnownKeys)
		if err != nil {
			return nil, &UpstreamError{Message: fmt.Sprintf("IGN collection[%d] had invalid JSON structure: %s", i, err.Error())}
		}
		rawID, okID := cf["id"]
		if !okID {
			return nil, &UpstreamError{Message: fmt.Sprintf("IGN collection[%d] missing required id", i)}
		}
		idVal, err := decodeStrictJSONString(rawID)
		if err != nil || strings.TrimSpace(idVal) == "" {
			return nil, &UpstreamError{Message: fmt.Sprintf("IGN collection[%d] missing required id", i)}
		}
		if _, dup := seenColIDs[idVal]; dup {
			return nil, &UpstreamError{Message: "IGN collections response contained duplicate collection id"}
		}
		seenColIDs[idVal] = struct{}{}
		if !IsSupportedCollection(idVal) {
			continue
		}
		id := idVal

		title, err := decodeOptionalJSONString(cf["title"], cf["title"] != nil, "title")
		if err != nil {
			return nil, &UpstreamError{Message: fmt.Sprintf("IGN collection[%d]: %s", i, err.Error())}
		}
		desc, err := decodeOptionalJSONString(cf["description"], cf["description"] != nil, "description")
		if err != nil {
			return nil, &UpstreamError{Message: fmt.Sprintf("IGN collection[%d]: %s", i, err.Error())}
		}

		var keywords []string
		if rawKW, okKW := cf["keywords"]; okKW {
			tkw := trimJSONWhitespace(rawKW)
			if len(tkw) > 0 && !bytes.Equal(tkw, []byte("null")) {
				kwItems, err := decodeBoundedArray(tkw, maxCollectionKeywords)
				if err != nil {
					return nil, &UpstreamError{Message: fmt.Sprintf("IGN collection[%d] had invalid keywords array", i)}
				}
				for _, kwi := range kwItems {
					ks, err := decodeStrictJSONString(kwi)
					if err != nil {
						return nil, &UpstreamError{Message: fmt.Sprintf("IGN collection[%d] keyword must be a string", i)}
					}
					if strings.TrimSpace(ks) != "" {
						keywords = append(keywords, strings.TrimSpace(ks))
					}
				}
			}
		}

		summary := NetworkSummary{
			ID:          id,
			Category:    CollectionCategory(id),
			Title:       strings.TrimSpace(title),
			Description: strings.TrimSpace(desc),
			Keywords:    keywords,
		}
		if rawExt, okExt := cf["extent"]; okExt {
			te := trimJSONWhitespace(rawExt)
			if len(te) > 0 && !bytes.Equal(te, []byte("null")) {
				if err := decodeCollectionExtent(te, i, &summary); err != nil {
					return nil, err
				}
			}
		}
		byID[id] = summary
	}

	// Emit in canonical deterministic order matching SupportedCollections.
	networks := make([]NetworkSummary, 0, len(byID))
	var resWarnings []string
	for _, id := range SupportedCollections {
		if s, ok := byID[id]; ok {
			for _, w := range s.Warnings {
				resWarnings = append(resWarnings, fmt.Sprintf("%s: %s", id, w))
			}
			networks = append(networks, s)
		}
	}
	if len(networks) == 0 {
		return nil, &UpstreamError{Message: "IGN collections response did not contain any supported geodetic or namedplace collections"}
	}

	excluded := append([]string(nil), ExcludedCollections...)
	return &NetworksResult{
		Count:               len(networks),
		Networks:            networks,
		ExcludedCollections: excluded,
		Warnings:            resWarnings,
		Attribution:         AttributionOGC,
		License:             LicenseName,
		LicenseURL:          LicenseURL,
	}, nil
}

func isGeographicExtentCRS(crs string) bool {
	c := strings.ToUpper(strings.TrimSpace(crs))
	if c == "" {
		return true // OGC API Features Core default is CRS84
	}
	return strings.Contains(c, "CRS84") ||
		strings.Contains(c, "/EPSG/0/4326") || strings.Contains(c, "EPSG:4326") ||
		strings.Contains(c, "/EPSG/0/4258") || strings.Contains(c, "EPSG:4258") ||
		strings.Contains(c, "/EPSG/0/4937") || strings.Contains(c, "EPSG:4937")
}

func validateGeographicExtentBBox(bbox []float64) string {
	var minLon, minLat, maxLon, maxLat float64
	if len(bbox) == 4 {
		minLon, minLat, maxLon, maxLat = bbox[0], bbox[1], bbox[2], bbox[3]
	} else if len(bbox) == 6 {
		minLon, minLat, maxLon, maxLat = bbox[0], bbox[1], bbox[3], bbox[4]
	} else {
		return ""
	}
	if minLon < -180 || minLon > 180 || maxLon < -180 || maxLon > 180 ||
		minLat < -90 || minLat > 90 || maxLat < -90 || maxLat > 90 {
		return "spatial extent bbox ordinates lie outside valid geographic CRS range (lon [-180,180], lat [-90,90])"
	}
	if minLat > maxLat {
		return "spatial extent bbox has min_lat greater than max_lat"
	}
	return ""
}

func decodeCollectionExtent(raw []byte, colIdx int, summary *NetworkSummary) error {
	ef, err := decodeExactObject(raw, extentKnownKeys)
	if err != nil {
		return &UpstreamError{Message: fmt.Sprintf("IGN collection[%d] extent invalid: %s", colIdx, err.Error())}
	}
	if rawSpatial, okS := ef["spatial"]; okS {
		ts := trimJSONWhitespace(rawSpatial)
		if len(ts) > 0 && !bytes.Equal(ts, []byte("null")) {
			sf, err := decodeExactObject(ts, spatialExtentKnownKeys)
			if err != nil {
				return &UpstreamError{Message: fmt.Sprintf("IGN collection[%d] spatial extent invalid: %s", colIdx, err.Error())}
			}
			crs, err := decodeOptionalJSONString(sf["crs"], sf["crs"] != nil, "crs")
			if err != nil {
				return &UpstreamError{Message: fmt.Sprintf("IGN collection[%d] spatial extent: %s", colIdx, err.Error())}
			}
			summary.SpatialCRS = strings.TrimSpace(crs)
			if rawBBoxes, okBB := sf["bbox"]; okBB {
				tbb := trimJSONWhitespace(rawBBoxes)
				if len(tbb) > 0 && !bytes.Equal(tbb, []byte("null")) {
					bbItems, err := decodeBoundedArray(tbb, maxExtentBBoxes)
					if err != nil {
						return &UpstreamError{Message: fmt.Sprintf("IGN collection[%d] spatial extent bbox array invalid", colIdx)}
					}
					for _, rawBB := range bbItems {
						ordItems, err := decodeBoundedArray(rawBB, 6)
						if err != nil || (len(ordItems) != 4 && len(ordItems) != 6) {
							return &UpstreamError{Message: fmt.Sprintf("IGN collection[%d] spatial extent bbox must have 4 or 6 numeric ordinates", colIdx)}
						}
						bbox := make([]float64, len(ordItems))
						for oi, ordRaw := range ordItems {
							to := trimJSONWhitespace(ordRaw)
							if len(to) == 0 || bytes.Equal(to, []byte("null")) {
								return &UpstreamError{Message: fmt.Sprintf("IGN collection[%d] spatial extent bbox[%d] must be a number, not null", colIdx, oi)}
							}
							_, v, err := ParseBoundedJSONDecimal(to)
							if err != nil {
								return &UpstreamError{Message: fmt.Sprintf("IGN collection[%d] spatial extent bbox[%d] invalid: %s", colIdx, oi, err.Error())}
							}
							bbox[oi] = v
						}
						if isGeographicExtentCRS(summary.SpatialCRS) {
							if warn := validateGeographicExtentBBox(bbox); warn != "" {
								summary.Warnings = append(summary.Warnings, warn)
							}
						}
						summary.SpatialBBox = append(summary.SpatialBBox, bbox)
					}
				}
			}
		}
	}
	return nil
}

// decodeFeatureID extracts an exact feature identifier without silently trimming string whitespace.
// Returns ("", true) when absent/null, (id, true) for exact string or integral number,
// and ("", false) when the JSON value has an unexpected type (object/array/bool/non-integer).
func decodeFeatureID(raw json.RawMessage) (string, bool) {
	t := trimJSONWhitespace(raw)
	if len(t) == 0 || bytes.Equal(t, []byte("null")) {
		return "", true
	}
	if t[0] == '"' {
		var s string
		if err := json.Unmarshal(t, &s); err == nil {
			return s, true
		}
		return "", false
	}
	if v, err := ParseExactJSONInt64(t); err == nil {
		return strconv.FormatInt(v, 10), true
	}
	return "", false
}

func propInt(props map[string]json.RawMessage, key string, warnings *[]string) *int {
	raw, ok := props[key]
	if !ok {
		return nil
	}
	t := trimJSONWhitespace(raw)
	if len(t) == 0 || bytes.Equal(t, []byte("null")) {
		return nil
	}
	v, err := ParseExactJSONInt64(t)
	if err != nil || v < math.MinInt || v > math.MaxInt {
		*warnings = append(*warnings, fmt.Sprintf("property %q had unparseable integer value", key))
		return nil
	}
	iv := int(v)
	return &iv
}

func propFloat(props map[string]json.RawMessage, key string, warnings *[]string) *float64 {
	raw, ok := props[key]
	if !ok {
		return nil
	}
	t := trimJSONWhitespace(raw)
	if len(t) == 0 || bytes.Equal(t, []byte("null")) {
		return nil
	}
	v, err := ParseExactJSONFloat64(t)
	if err != nil {
		*warnings = append(*warnings, fmt.Sprintf("property %q had unparseable numeric value", key))
		return nil
	}
	return &v
}

func propString(props map[string]json.RawMessage, key string, warnings *[]string) string {
	raw, ok := props[key]
	if !ok {
		return ""
	}
	t := trimJSONWhitespace(raw)
	if len(t) == 0 || bytes.Equal(t, []byte("null")) {
		return ""
	}
	if t[0] == '"' {
		var s string
		if err := json.Unmarshal(t, &s); err != nil {
			*warnings = append(*warnings, fmt.Sprintf("property %q had invalid string value", key))
			return ""
		}
		return strings.TrimSpace(s)
	}
	if v, err := ParseExactJSONInt64(t); err == nil {
		return strconv.FormatInt(v, 10)
	}
	*warnings = append(*warnings, fmt.Sprintf("property %q had unexpected non-string type", key))
	return ""
}

func propStringSlice(props map[string]json.RawMessage, key string, warnings *[]string) []string {
	raw, ok := props[key]
	if !ok {
		return nil
	}
	t := trimJSONWhitespace(raw)
	if len(t) == 0 || bytes.Equal(t, []byte("null")) {
		return nil
	}
	if t[0] == '"' {
		s, err := decodeStrictJSONString(t)
		if err != nil {
			*warnings = append(*warnings, fmt.Sprintf("property %q had invalid string value", key))
			return nil
		}
		if strings.TrimSpace(s) != "" {
			return []string{strings.TrimSpace(s)}
		}
		return nil
	}
	items, err := decodeBoundedArray(t, maxSecondaryNetworks)
	if err != nil {
		*warnings = append(*warnings, fmt.Sprintf("property %q had invalid string array", key))
		return nil
	}
	var out []string
	for _, it := range items {
		s, err := decodeStrictJSONString(it)
		if err != nil {
			*warnings = append(*warnings, fmt.Sprintf("property %q array element was not a string", key))
			continue
		}
		if strings.TrimSpace(s) != "" {
			out = append(out, strings.TrimSpace(s))
		}
	}
	return out
}

// extractPointCoords extracts CRS84 [lon, lat] from a GeoJSON Point geometry.
// Returns (nil, nil, nil) when geometry is missing or null.
func extractPointCoords(rawGeom json.RawMessage) (lat, lon *float64, err error) {
	t := trimJSONWhitespace(rawGeom)
	if len(t) == 0 || bytes.Equal(t, []byte("null")) {
		return nil, nil, nil
	}
	fields, err := decodeExactObject(t, geomKnownKeys)
	if err != nil {
		return nil, nil, errors.New("invalid GeoJSON geometry object")
	}
	gType, err := decodeStrictJSONString(fields["type"])
	if err != nil {
		return nil, nil, errors.New("GeoJSON geometry missing valid type")
	}
	if gType != "Point" {
		return nil, nil, fmt.Errorf("unexpected GeoJSON geometry type %q (expected Point)", gType)
	}
	rawCoords := trimJSONWhitespace(fields["coordinates"])
	if len(rawCoords) == 0 || rawCoords[0] != '[' {
		return nil, nil, errors.New("GeoJSON Point missing coordinates array")
	}
	ords, err := decodeBoundedArray(rawCoords, 4)
	if err != nil || len(ords) < 2 {
		return nil, nil, errors.New("GeoJSON Point coordinates must contain at least [lon, lat]")
	}
	lonVal, err := ParseExactJSONFloat64(trimJSONWhitespace(ords[0]))
	if err != nil {
		return nil, nil, errors.New("GeoJSON Point longitude is not a valid number")
	}
	latVal, err := ParseExactJSONFloat64(trimJSONWhitespace(ords[1]))
	if err != nil {
		return nil, nil, errors.New("GeoJSON Point latitude is not a valid number")
	}
	for i := 2; i < len(ords); i++ {
		if _, err := ParseExactJSONFloat64(trimJSONWhitespace(ords[i])); err != nil {
			return nil, nil, fmt.Errorf("GeoJSON Point ordinate[%d] is not a valid number", i)
		}
	}
	if lonVal < -180 || lonVal > 180 || latVal < -90 || latVal > 90 {
		return nil, nil, fmt.Errorf("GeoJSON Point [%v, %v] out of WGS84 bounds", lonVal, latVal)
	}
	return &latVal, &lonVal, nil
}

func checkStationLocation(network string, lat, lon *float64, warnings *[]string) {
	if lat == nil || lon == nil {
		return
	}
	la, lo := *lat, *lon
	if la >= SpainMinLat && la <= SpainMaxLat && lo >= SpainMinLon && lo <= SpainMaxLon {
		return
	}
	// National red_ergnss listings legitimately include Azores RAEGE stations (e.g. RAEG Santa Maria).
	if network == CollectionERGNSS && la >= 36.0 && la <= 40.5 && lo >= -32.0 && lo <= -24.0 {
		return
	}
	if lo >= SpainMinLat && lo <= SpainMaxLat && la >= SpainMinLon && la <= SpainMaxLon {
		*warnings = append(*warnings, "station coordinates lie outside Spain bounds and appear lat/lon-swapped; preserved without auto-swapping")
		return
	}
	*warnings = append(*warnings, "station coordinates lie outside expected Spain/FIR bounds")
}

func checkToponymLocation(lat, lon *float64, warnings *[]string) {
	if lat == nil || lon == nil {
		return
	}
	la, lo := *lat, *lon
	if la >= SpainMinLat && la <= SpainMaxLat && lo >= SpainMinLon && lo <= SpainMaxLon {
		return
	}
	if lo >= SpainMinLat && lo <= SpainMaxLat && la >= SpainMinLon && la <= SpainMaxLon {
		*warnings = append(*warnings, "toponym coordinates lie outside Spain bounds and appear lat/lon-swapped; preserved without auto-swapping")
		return
	}
	*warnings = append(*warnings, "toponym coordinates lie outside expected Spain/FIR bounds")
}

func checkStationUTM(st *Station, warnings *[]string) {
	if st.UTMZone != nil && (*st.UTMZone < 1 || *st.UTMZone > 60) {
		*warnings = append(*warnings, fmt.Sprintf("station UTM zone %d is outside valid range 1..60", *st.UTMZone))
	}
	if (st.UTMX != nil && (*st.UTMX <= 0 || *st.UTMX >= 1000000)) ||
		(st.UTMY != nil && (*st.UTMY < 0 || *st.UTMY > 10000000)) {
		*warnings = append(*warnings, "station UTM coordinates (X/Y) lie outside valid UTM range")
	}
	hasX, hasY, hasZ := st.UTMX != nil, st.UTMY != nil, st.UTMZone != nil
	if (hasX != hasY) || ((hasX || hasY) && !hasZ) {
		*warnings = append(*warnings, "station UTM metadata is incomplete (expected coherent X, Y, and zone)")
	}
}

func nativePropertyCRSLabel(network string) string {
	switch network {
	case CollectionERGNSS:
		return "native_properties:latitud/longitud (datum unspecified, untransformed)"
	case CollectionREGENTE, CollectionROI:
		return "native_properties:lat_etrs89/long_etrs89 (ETRS89/REGCAN95 untransformed)"
	case CollectionREDNAP, CollectionMareografos:
		return "native_properties:latitud_etrs89/longitud_etrs89 (ETRS89/REGCAN95 untransformed)"
	default:
		return "native_properties (untransformed)"
	}
}

func normalizeStationFeature(network string, f rawFeature) Station {
	var warnings []string
	props := f.Properties
	if props == nil {
		warnings = append(warnings, "feature properties object was null or missing")
		props = map[string]json.RawMessage{}
	}

	gLat, gLon, gErr := extractPointCoords(f.Geometry)
	if gErr != nil {
		warnings = append(warnings, "geometry coordinates unusable: "+gErr.Error())
	}

	featID, okID := decodeFeatureID(f.ID)
	if !okID {
		warnings = append(warnings, "feature id had unexpected JSON type; omitted")
	}

	st := Station{
		Network: network,
		ID:      featID,
	}

	var propLat, propLon *float64
	switch network {
	case CollectionERGNSS:
		st.Name = propString(props, "nombre", &warnings)
		st.IERSCode = propString(props, "cod_iers", &warnings)
		st.PrimaryNetwork = propString(props, "red_principal", &warnings)
		st.SecondaryNetworks = propStringSlice(props, "red_secundaria", &warnings)
		st.InstalledAt = propString(props, "fecha_ins", &warnings)
		st.Location = propString(props, "localizacion", &warnings)
		st.Municipality = propString(props, "nombre_muni", &warnings)
		st.Province = propString(props, "nombre_prov", &warnings)
		propLat = propFloat(props, "latitud", &warnings)
		propLon = propFloat(props, "longitud", &warnings)
		st.OrthometricHeightM = propFloat(props, "alt_orto", &warnings)
		st.EllipsoidalHeightM = propFloat(props, "altura_elipsoidal", &warnings)
		st.UTMX = propFloat(props, "x_UTM", &warnings)
		st.UTMY = propFloat(props, "y_UTM", &warnings)
		st.UTMZone = propInt(props, "huso", &warnings)
		st.CartesianX = propFloat(props, "cartX", &warnings)
		st.CartesianY = propFloat(props, "cartY", &warnings)
		st.CartesianZ = propFloat(props, "cartZ", &warnings)
		st.DatasheetURL = propString(props, "resena", &warnings)
		st.LogURL = propString(props, "log", &warnings)

	case CollectionREGENTE, CollectionROI:
		st.Name = propString(props, "nombre", &warnings)
		st.Municipality = propString(props, "municipio", &warnings)
		st.MunicipalityCode = propString(props, "cod_municipio", &warnings)
		st.Province = propString(props, "provincia", &warnings)
		st.ProvinceCode = propString(props, "cod_provincia", &warnings)
		st.Sheet = propString(props, "hoja", &warnings)
		st.InstalledAt = propString(props, "fecha_const", &warnings)
		propLat = propFloat(props, "lat_etrs89", &warnings)
		propLon = propFloat(props, "long_etrs89", &warnings)
		st.OrthometricHeightM = propFloat(props, "alt_orto", &warnings)
		st.EllipsoidalHeightM = propFloat(props, "alt_elip", &warnings)
		st.UTMX = propFloat(props, "x_etrs89", &warnings)
		st.UTMY = propFloat(props, "y_etrs89", &warnings)
		st.UTMZone = propInt(props, "huso", &warnings)
		st.DatasheetURL = propString(props, "resena", &warnings)

	case CollectionREDNAP:
		st.Name = propString(props, "nombre", &warnings)
		st.Municipality = propString(props, "nombre_muni", &warnings)
		st.Province = propString(props, "nombre_prov", &warnings)
		st.StationType = propString(props, "tipo", &warnings)
		st.NodeType = propString(props, "nodo", &warnings)
		st.LineName = propString(props, "linea", &warnings)
		st.Group = propInt(props, "grupo", &warnings)
		propLat = propFloat(props, "latitud_etrs89", &warnings)
		propLon = propFloat(props, "longitud_etrs89", &warnings)
		st.OrthometricHeightM = propFloat(props, "ortometrica", &warnings)
		st.EllipsoidalHeightM = propFloat(props, "altitud_elipsoidal", &warnings)
		st.DatasheetURL = propString(props, "resena", &warnings)
		st.LineDatasheetURL = propString(props, "resena_linea", &warnings)

	case CollectionMareografos:
		propLat = propFloat(props, "latitud_etrs89", &warnings)
		propLon = propFloat(props, "longitud_etrs89", &warnings)
		st.DatasheetURL = propString(props, "resena", &warnings)
		st.ERGNSSStationURL = propString(props, "estacion_ergnss", &warnings)
		st.PSMSLURL = propString(props, "enlace_psmsl", &warnings)
	}

	if (propLat != nil) != (propLon != nil) {
		warnings = append(warnings, "native property coordinates incomplete (missing latitude or longitude)")
	}

	// Prefer geometry CRS84 coordinates when available; fall back to validated native properties
	// (such as when skipGeometry=true was requested) while honestly recording provenance.
	if gLat != nil && gLon != nil {
		st.Latitude = gLat
		st.Longitude = gLon
		st.CoordinateSource = "geometry_crs84"
		st.CoordinateCRS = "OGC:CRS84"
		if propLat != nil && propLon != nil && *propLat >= -90 && *propLat <= 90 && *propLon >= -180 && *propLon <= 180 {
			diffM := HaversineMeters(*gLat, *gLon, *propLat, *propLon)
			if diffM > coordDisagreementMaxM {
				warnings = append(warnings, fmt.Sprintf("geometry coordinates and native property coordinates disagree by %.1f m; using geometry CRS84 coordinates", diffM))
			}
		}
	} else if propLat != nil && propLon != nil {
		if *propLat >= -90 && *propLat <= 90 && *propLon >= -180 && *propLon <= 180 {
			st.Latitude = propLat
			st.Longitude = propLon
			st.CoordinateSource = "properties_fallback"
			st.CoordinateCRS = nativePropertyCRSLabel(network)
			warnings = append(warnings, "coordinates taken from native properties fallback without datum transformation")
		} else {
			warnings = append(warnings, "property coordinates out of geographic bounds; omitted")
		}
	} else {
		warnings = append(warnings, "station is missing usable coordinates")
	}

	if strings.TrimSpace(st.ID) == "" && strings.TrimSpace(st.Name) == "" {
		warnings = append(warnings, "station record is missing usable identity (id and name)")
	}

	checkStationLocation(network, st.Latitude, st.Longitude, &warnings)
	checkStationUTM(&st, &warnings)
	st.Warnings = warnings
	return st
}

func normalizeNamedPlaceFeature(f rawFeature) Toponym {
	var warnings []string
	props := f.Properties
	if props == nil {
		warnings = append(warnings, "feature properties object was null or missing")
		props = map[string]json.RawMessage{}
	}

	lat, lon, gErr := extractPointCoords(f.Geometry)
	if gErr != nil {
		warnings = append(warnings, "geometry coordinates unusable: "+gErr.Error())
	}

	featID, okID := decodeFeatureID(f.ID)
	if !okID {
		warnings = append(warnings, "feature id had unexpected JSON type; omitted")
	}

	t := Toponym{
		ID:        featID,
		Name:      propString(props, "etiqueta", &warnings),
		Category:  propString(props, "tipo", &warnings),
		NameType:  propString(props, "tiponombre", &warnings),
		UpdatedAt: propString(props, "fecha", &warnings),
		NGBECode:  propString(props, "codigo_ngbe", &warnings),
		Source:    propString(props, "fuente", &warnings),
		Latitude:  lat,
		Longitude: lon,
	}
	if lat != nil && lon != nil {
		t.CoordinateSource = "geometry_crs84"
		t.CoordinateCRS = "OGC:CRS84"
		checkToponymLocation(lat, lon, &warnings)
	} else if gErr == nil {
		warnings = append(warnings, "toponym is missing geometry coordinates")
	}
	if strings.TrimSpace(t.ID) == "" && strings.TrimSpace(t.Name) == "" {
		warnings = append(warnings, "toponym record is missing usable identity (id and name)")
	}
	t.Warnings = warnings
	return t
}

type decodedNGBESearch struct {
	Total *int
	Page  *int
	Limit *int
	Items []Toponym
}

func decodeNGBESearchResponse(body []byte, requestedPage int) (*decodedNGBESearch, error) {
	if err := validateUpstreamJSON(body); err != nil {
		return nil, &UpstreamError{Message: "IGN NGBE search response failed JSON validation: " + err.Error()}
	}
	if len(body) == 0 || body[0] != '{' {
		return nil, &UpstreamError{Message: "IGN NGBE search response was not a JSON object"}
	}
	top, err := decodeExactObject(body, ngbeRootKnownKeys)
	if err != nil {
		return nil, &UpstreamError{Message: "IGN NGBE search response had invalid structure: " + err.Error()}
	}

	total, err := decodeOptionalNonNegInt(top["total"], "total")
	if err != nil {
		return nil, &UpstreamError{Message: "IGN NGBE search response: " + err.Error()}
	}
	page, err := decodeOptionalNonNegInt(top["page"], "page")
	if err != nil {
		return nil, &UpstreamError{Message: "IGN NGBE search response: " + err.Error()}
	}
	limit, err := decodeOptionalNonNegInt(top["limit"], "limit")
	if err != nil {
		return nil, &UpstreamError{Message: "IGN NGBE search response: " + err.Error()}
	}

	dataRaw := trimJSONWhitespace(top["data"])
	if len(dataRaw) == 0 || dataRaw[0] != '[' {
		return nil, &UpstreamError{Message: "IGN NGBE search response missing required data array"}
	}
	rawItems, err := decodeBoundedArray(dataRaw, maxNGBEPageItems)
	if err != nil {
		if errors.Is(err, errArrayLimitExceeded) {
			return nil, &UpstreamError{Message: fmt.Sprintf("IGN NGBE search response exceeded %d-item safety limit", maxNGBEPageItems)}
		}
		return nil, &UpstreamError{Message: "IGN NGBE search response had invalid data array"}
	}

	if page != nil {
		if *page < 1 {
			return nil, &UpstreamError{Message: fmt.Sprintf("IGN NGBE search response reported invalid page %d (expected >= 1)", *page)}
		}
		if requestedPage > 0 && *page != requestedPage {
			return nil, &UpstreamError{Message: fmt.Sprintf("IGN NGBE search response returned page %d for requested page %d", *page, requestedPage)}
		}
	}
	if limit != nil {
		if *limit < 1 {
			return nil, &UpstreamError{Message: fmt.Sprintf("IGN NGBE search response reported invalid limit %d (expected >= 1)", *limit)}
		}
		if len(rawItems) > *limit {
			return nil, &UpstreamError{Message: fmt.Sprintf("IGN NGBE search response returned %d rows exceeding reported page limit %d", len(rawItems), *limit)}
		}
	}
	if total != nil {
		if *total < len(rawItems) {
			return nil, &UpstreamError{Message: fmt.Sprintf("IGN NGBE search response total (%d) is smaller than returned data length (%d)", *total, len(rawItems))}
		}
		if requestedPage == 1 && len(rawItems) == 0 && *total > 0 {
			return nil, &UpstreamError{Message: fmt.Sprintf("IGN NGBE search response returned empty first page despite total=%d", *total)}
		}
		if limit != nil && requestedPage > 0 {
			pageStart := (requestedPage - 1) * (*limit)
			if len(rawItems) > 0 && pageStart+len(rawItems) > *total {
				return nil, &UpstreamError{Message: fmt.Sprintf("IGN NGBE search response page %d rows (%d..%d) exceed reported total (%d)", requestedPage, pageStart, pageStart+len(rawItems), *total)}
			}
			if len(rawItems) == 0 && pageStart < *total {
				return nil, &UpstreamError{Message: fmt.Sprintf("IGN NGBE search response returned 0 rows on page %d despite total=%d", requestedPage, *total)}
			}
		}
	}

	items := make([]Toponym, 0, len(rawItems))
	usableCount := 0
	for i, raw := range rawItems {
		ti := trimJSONWhitespace(raw)
		if len(ti) == 0 || ti[0] != '{' {
			return nil, &UpstreamError{Message: fmt.Sprintf("IGN NGBE search item[%d] is not a JSON object", i)}
		}
		obj, err := decodeExactObject(ti, ngbeViewerItemKnownKeys)
		if err != nil {
			return nil, &UpstreamError{Message: fmt.Sprintf("IGN NGBE search item[%d] had invalid JSON structure: %s", i, err.Error())}
		}
		norm := normalizeNGBESearchItem(obj)
		if strings.TrimSpace(norm.ID) != "" || strings.TrimSpace(norm.Name) != "" {
			usableCount++
		}
		items = append(items, norm)
	}
	if len(items) > 0 && usableCount == 0 {
		return nil, &UpstreamError{Message: fmt.Sprintf("IGN NGBE search returned %d unusable item(s) missing both id and name", len(items))}
	}

	return &decodedNGBESearch{
		Total: total,
		Page:  page,
		Limit: limit,
		Items: items,
	}, nil
}

func normalizeNGBESearchItem(obj map[string]json.RawMessage) Toponym {
	var warnings []string

	var variants []string
	for _, vk := range []string{"nombre_variante_1", "nombre_variante_2", "nombre_variante_3", "nombre_alternativo_2", "nombre_alternativo_3"} {
		if v := propString(obj, vk, &warnings); v != "" {
			variants = append(variants, v)
		}
	}

	var latPtr, lonPtr *float64
	hadGeomWarn := false
	if rawGeom, ok := obj["geometry"]; ok {
		tg := trimJSONWhitespace(rawGeom)
		if len(tg) > 0 && !bytes.Equal(tg, []byte("null")) {
			wkt, err := decodeStrictJSONString(tg)
			if err != nil {
				warnings = append(warnings, "geometry WKT field was not a string")
				hadGeomWarn = true
			} else if strings.TrimSpace(wkt) != "" {
				lat, lon, ok := ParseWKTPoint(wkt)
				if !ok {
					warnings = append(warnings, "geometry WKT POINT could not be parsed; coordinates omitted")
					hadGeomWarn = true
				} else {
					latPtr = &lat
					lonPtr = &lon
				}
			}
		}
	}

	itemID, okID := decodeFeatureID(obj["id"])
	if !okID {
		warnings = append(warnings, "item id had unexpected JSON type; omitted")
	}

	t := Toponym{
		ID:           itemID,
		Name:         propString(obj, "identificador_geografico", &warnings),
		ExtendedName: propString(obj, "nombre_extendido", &warnings),
		Variants:     variants,
		NGBECode:     propString(obj, "codigo_ngbe", &warnings),
		NGBECategory: propString(obj, "codigo_ngbe_text", &warnings),
		Language:     propString(obj, "idioma_idg", &warnings),
		Status:       propString(obj, "estatus_idg", &warnings),
		Province:     propString(obj, "provincias_nombre", &warnings),
		ProvinceID:   propString(obj, "provincias_id", &warnings),
		INECode:      propString(obj, "codigo_ine", &warnings),
		MTN25Sheet:   propString(obj, "hojamtn_25", &warnings),
		Source:       propString(obj, "fuente_idg", &warnings),
		Latitude:     latPtr,
		Longitude:    lonPtr,
	}
	if latPtr != nil && lonPtr != nil {
		t.CoordinateSource = "viewer_wkt"
		t.CoordinateCRS = "OGC:CRS84"
		checkToponymLocation(latPtr, lonPtr, &warnings)
	} else if !hadGeomWarn {
		warnings = append(warnings, "toponym is missing geometry coordinates")
	}
	if strings.TrimSpace(t.ID) == "" && strings.TrimSpace(t.Name) == "" {
		warnings = append(warnings, "toponym record is missing usable identity (id and name)")
	}
	t.Warnings = warnings
	return t
}
