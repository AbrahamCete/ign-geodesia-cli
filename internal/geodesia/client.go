package geodesia

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"path"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	defaultHTTPTimeout   = 25 * time.Second
	defaultRetryDelay    = 400 * time.Millisecond
	maxRetryAfterSecs    = 5
	maxRetryAfterDelay   = time.Duration(maxRetryAfterSecs) * time.Second
	maxRetryAfterHintLen = 64
	maxRedirects         = 4
	maxResponseBytes     = 16 << 20 // 16 MiB decompressed cap
	userAgent            = "ign-geodesia-cli/0.1 (+https://github.com/AbrahamCete/ign-geodesia-cli)"
)

type nonRetryableError struct {
	err error
}

func (e *nonRetryableError) Error() string { return e.err.Error() }
func (e *nonRetryableError) Unwrap() error { return e.err }

// ClientOption configures a Client.
type ClientOption func(*Client)

// WithBaseURL overrides the OGC API Features origin (loopback-only when coming from IGN_GEODESIA_BASE_URL).
func WithBaseURL(raw string) ClientOption {
	return func(c *Client) {
		trimmed := strings.TrimRight(strings.TrimSpace(raw), "/")
		if canon, err := ValidateLoopbackBaseURL("IGN_GEODESIA_BASE_URL", trimmed); err == nil {
			c.baseURL = canon
			return
		}
		c.baseURL = trimmed
	}
}

// WithNGBESearchBaseURL overrides the NGBE viewer search origin (loopback-only when coming from IGN_NGBE_SEARCH_BASE_URL).
func WithNGBESearchBaseURL(raw string) ClientOption {
	return func(c *Client) {
		c.ngbeBaseExplicit = true
		trimmed := strings.TrimRight(strings.TrimSpace(raw), "/")
		if canon, err := ValidateLoopbackBaseURL("IGN_NGBE_SEARCH_BASE_URL", trimmed); err == nil {
			c.ngbeSearchBaseURL = canon
			return
		}
		c.ngbeSearchBaseURL = trimmed
	}
}

// WithHTTPClient injects a custom *http.Client (tests/custom transport).
func WithHTTPClient(hc *http.Client) ClientOption {
	return func(c *Client) {
		if hc != nil {
			c.customHTTPClient = hc
		}
	}
}

// WithRetryDelay overrides the transient retry backoff (0 disables sleep in tests).
func WithRetryDelay(d time.Duration) ClientOption {
	return func(c *Client) {
		if d >= 0 {
			c.retryDelay = d
		}
	}
}

// WithNowFunc overrides the current clock for deterministic Retry-After tests.
func WithNowFunc(fn func() time.Time) ClientOption {
	return func(c *Client) {
		if fn != nil {
			c.nowFunc = fn
		}
	}
}

func equalFoldASCII(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		ca, cb := a[i], b[i]
		if ca >= 'A' && ca <= 'Z' {
			ca += 'a' - 'A'
		}
		if cb >= 'A' && cb <= 'Z' {
			cb += 'a' - 'A'
		}
		if ca != cb {
			return false
		}
	}
	return true
}

// ValidateLoopbackBaseURL strictly validates an env base URL override for local testing only.
// Rejects empty/whitespace values, non-loopback hosts, Unicode lookalikes, unbracketed IPv6,
// userinfo, queries, ForceQuery, fragments, empty ports, and invalid UTF-8/controls.
// Canonicalizes scheme and loopback host to lowercase ASCII so proxy/origin checks are uniform.
func ValidateLoopbackBaseURL(envName, raw string) (string, error) {
	if envName == "" {
		envName = "IGN_GEODESIA_BASE_URL"
	}
	if HasInvalidInputText(raw) {
		return "", &ValidationError{Message: envName + " must be valid UTF-8 without control characters"}
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", &ValidationError{Message: envName + " must not be empty"}
	}
	if strings.Contains(trimmed, "#") {
		return "", &ValidationError{Message: envName + " must not contain a fragment"}
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return "", &ValidationError{Message: envName + " is not a valid URL"}
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", &ValidationError{Message: envName + " must use http or https"}
	}
	if u.User != nil {
		return "", &ValidationError{Message: envName + " must not include credentials"}
	}
	if u.RawQuery != "" || u.ForceQuery {
		return "", &ValidationError{Message: envName + " must not include query parameters"}
	}
	if u.Fragment != "" {
		return "", &ValidationError{Message: envName + " must not include a fragment"}
	}
	if u.Host == "" {
		return "", &ValidationError{Message: envName + " must include a loopback host"}
	}
	if strings.HasSuffix(u.Host, ":") {
		return "", &ValidationError{Message: envName + " must not contain an empty port"}
	}
	if strings.Count(u.Host, ":") > 1 && !strings.HasPrefix(u.Host, "[") {
		return "", &ValidationError{Message: envName + " IPv6 addresses must be enclosed in brackets"}
	}
	host := u.Hostname()
	port := u.Port()
	if port != "" {
		p, err := strconv.Atoi(port)
		if err != nil || p < 1 || p > 65535 {
			return "", &ValidationError{Message: envName + " has an invalid port"}
		}
	}
	if !isLoopbackHost(host) {
		return "", &ValidationError{Message: envName + " is restricted to loopback hosts (localhost, 127.0.0.1, ::1)"}
	}

	canonHost := canonicalLoopbackHost(host)
	u.Scheme = scheme
	if port != "" {
		u.Host = net.JoinHostPort(canonHost, port)
	} else if strings.Contains(canonHost, ":") {
		u.Host = "[" + canonHost + "]"
	} else {
		u.Host = canonHost
	}
	return strings.TrimRight(u.String(), "/"), nil
}

func canonicalLoopbackHost(host string) string {
	if equalFoldASCII(host, "localhost") {
		return "localhost"
	}
	if ip := net.ParseIP(host); ip != nil {
		return strings.ToLower(ip.String())
	}
	return strings.ToLower(host)
}

func isLoopbackHost(host string) bool {
	if equalFoldASCII(host, "localhost") {
		return true
	}
	if strings.Contains(host, "%") {
		return false
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func isLoopbackBaseURL(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return false
	}
	return isLoopbackHost(u.Hostname())
}

// Client is a hardened read-only HTTP client for Spain's IGN OGC API Features and NGBE Viewer Search.
type Client struct {
	baseURL           string
	ngbeSearchBaseURL string
	ngbeBaseExplicit  bool
	customHTTPClient  *http.Client
	ogcHTTPClient     *http.Client
	ngbeHTTPClient    *http.Client
	retryDelay        time.Duration
	nowFunc           func() time.Time
}

// NewClient constructs a hardened read-only IGN Geodesia & NGBE client.
func NewClient(opts ...ClientOption) *Client {
	c := &Client{
		baseURL:           DefaultBaseURL,
		ngbeSearchBaseURL: DefaultNGBESearchBaseURL,
		retryDelay:        defaultRetryDelay,
		nowFunc:           time.Now,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	// If only a loopback OGC base URL was configured (e.g. IGN_GEODESIA_BASE_URL in local tests)
	// and IGN_NGBE_SEARCH_BASE_URL was not explicitly set, route NGBE search to the same loopback
	// server so local test harnesses never leak requests to visualizadores.ign.es.
	if !c.ngbeBaseExplicit && isLoopbackBaseURL(c.baseURL) {
		c.ngbeSearchBaseURL = c.baseURL
	}

	c.ogcHTTPClient = buildOriginHTTPClient(c.customHTTPClient, c.baseURL, false)
	c.ngbeHTTPClient = buildOriginHTTPClient(c.customHTTPClient, c.ngbeSearchBaseURL, true)
	return c
}

func buildOriginHTTPClient(custom *http.Client, baseRaw string, blockAllRedirects bool) *http.Client {
	checker := makeRedirectChecker(baseRaw)
	if blockAllRedirects {
		checker = func(req *http.Request, via []*http.Request) error {
			return &nonRetryableError{err: &UpstreamError{Message: "upstream attempted redirect on POST search endpoint (blocked)"}}
		}
	}
	if custom == nil {
		tr := http.DefaultTransport.(*http.Transport).Clone()
		if isLoopbackBaseURL(baseRaw) {
			tr.Proxy = nil
			tr.DialContext = makeLoopbackDialContext(tr.DialContext)
		}
		return &http.Client{
			Transport:     tr,
			CheckRedirect: checker,
		}
	}
	cloned := *custom
	cloned.CheckRedirect = checker
	return &cloned
}

func makeLoopbackDialContext(baseDial func(ctx context.Context, network, addr string) (net.Conn, error)) func(ctx context.Context, network, addr string) (net.Conn, error) {
	if baseDial == nil {
		d := &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}
		baseDial = d.DialContext
	}
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(addr)
		if err != nil || !isLoopbackHost(host) {
			return nil, &nonRetryableError{err: &UpstreamError{Message: "loopback transport refused non-loopback dial target"}}
		}
		if ip := net.ParseIP(host); ip != nil {
			if !ip.IsLoopback() {
				return nil, &nonRetryableError{err: &UpstreamError{Message: "loopback transport refused non-loopback IP"}}
			}
			return baseDial(ctx, network, net.JoinHostPort(ip.String(), port))
		}
		ips, err := net.DefaultResolver.LookupIPAddr(ctx, "localhost")
		if err != nil {
			return nil, err
		}
		var lastErr error
		dialed := false
		for _, ipAddr := range ips {
			if !ipAddr.IP.IsLoopback() {
				continue
			}
			dialed = true
			conn, derr := baseDial(ctx, network, net.JoinHostPort(ipAddr.IP.String(), port))
			if derr == nil {
				return conn, nil
			}
			lastErr = derr
		}
		if !dialed {
			return nil, &nonRetryableError{err: &UpstreamError{Message: "localhost did not resolve to a loopback IP"}}
		}
		return nil, lastErr
	}
}

func canonicalPort(u *url.URL) string {
	if p := u.Port(); p != "" {
		return p
	}
	if equalFoldASCII(u.Scheme, "https") {
		return "443"
	}
	return "80"
}

func makeRedirectChecker(baseRaw string) func(req *http.Request, via []*http.Request) error {
	baseU, _ := url.Parse(baseRaw)
	loopbackBase := baseU != nil && isLoopbackHost(baseU.Hostname())
	return func(req *http.Request, via []*http.Request) error {
		if len(via) > maxRedirects {
			return &nonRetryableError{err: &UpstreamError{Message: "upstream exceeded redirect limit"}}
		}
		orig := baseU
		if orig == nil && len(via) > 0 {
			orig = via[0].URL
		}
		if orig == nil || req.URL == nil {
			return &nonRetryableError{err: &UpstreamError{Message: "upstream redirect target could not be verified"}}
		}
		if !equalFoldASCII(orig.Scheme, req.URL.Scheme) {
			return &nonRetryableError{err: &UpstreamError{Message: "upstream attempted cross-scheme redirect (blocked)"}}
		}
		if !equalFoldASCII(orig.Hostname(), req.URL.Hostname()) || canonicalPort(orig) != canonicalPort(req.URL) {
			return &nonRetryableError{err: &UpstreamError{Message: "upstream attempted cross-origin redirect (blocked)"}}
		}
		if req.URL.User != nil {
			return &nonRetryableError{err: &UpstreamError{Message: "upstream redirect contained credentials (blocked)"}}
		}
		if len(via) > 0 && via[0].URL != nil {
			initURL := via[0].URL
			if cleanRedirectPath(req.URL.Path) != cleanRedirectPath(initURL.Path) {
				return &nonRetryableError{err: &UpstreamError{Message: "upstream redirect altered approved API route (blocked)"}}
			}
			if req.URL.Query().Encode() != initURL.Query().Encode() {
				return &nonRetryableError{err: &UpstreamError{Message: "upstream redirect altered approved query parameters (blocked)"}}
			}
		}
		req.URL.Scheme = strings.ToLower(req.URL.Scheme)
		if loopbackBase {
			canonHost := canonicalLoopbackHost(req.URL.Hostname())
			if p := req.URL.Port(); p != "" {
				req.URL.Host = net.JoinHostPort(canonHost, p)
			} else if strings.Contains(canonHost, ":") {
				req.URL.Host = "[" + canonHost + "]"
			} else {
				req.URL.Host = canonHost
			}
		}
		return nil
	}
}

func cleanRedirectPath(p string) string {
	if p == "" {
		return "/"
	}
	cleaned := path.Clean(p)
	if cleaned != "/" {
		cleaned = strings.TrimRight(cleaned, "/")
	}
	return cleaned
}

func (c *Client) ogcEndpoint(pathSuffix string, params url.Values) string {
	u := strings.TrimRight(c.baseURL, "/") + pathSuffix
	if len(params) > 0 {
		u += "?" + params.Encode()
	}
	return u
}

func (c *Client) ngbeSearchEndpoint() string {
	return strings.TrimRight(c.ngbeSearchBaseURL, "/") + NGBESearchPath
}

// Networks lists the 6 supported IGN geodetic & NGBE OGC API Features collections
// (strictly excluding administrativeunit, administrativeboundary, nuc, etc.).
func (c *Client) Networks(ctx context.Context) (*NetworksResult, error) {
	params := url.Values{}
	params.Set("f", "json")
	body, err := c.doJSON(ctx, c.ogcHTTPClient, http.MethodGet, c.ogcEndpoint("/collections", params), nil, "ign_collections")
	if err != nil {
		return nil, err
	}
	return decodeNetworks(body)
}

// Station performs an exact item lookup for one geodetic station/vertex/benchmark/tide-gauge.
func (c *Client) Station(ctx context.Context, networkRaw, idRaw string, skipGeometry, strictCanonical bool) (*StationDetailResult, error) {
	network, err := ValidateGeodeticNetwork(networkRaw, strictCanonical)
	if err != nil {
		return nil, err
	}
	id, err := ValidateStationID(idRaw)
	if err != nil {
		return nil, err
	}

	params := url.Values{}
	params.Set("f", "json")
	if skipGeometry {
		params.Set("skipGeometry", "true")
	}

	endpoint := c.ogcEndpoint("/collections/"+network+"/items/"+url.PathEscape(id), params)
	body, err := c.doJSON(ctx, c.ogcHTTPClient, http.MethodGet, endpoint, nil, "ign_"+network+"_item")
	if err != nil {
		return nil, err
	}
	f, err := decodeSingleFeature(body)
	if err != nil {
		return nil, err
	}
	st := normalizeStationFeature(network, f)
	if st.ID == "" {
		return nil, &UpstreamError{Message: fmt.Sprintf("IGN %s item response omitted feature id for requested id %q", network, id)}
	}
	if !strings.EqualFold(st.ID, id) {
		return nil, &UpstreamError{Message: fmt.Sprintf("IGN %s item response returned mismatched id %q for requested id %q", network, st.ID, id)}
	}

	summary := QuerySummary{
		Mode:    "id",
		Network: network,
		ID:      id,
	}
	if skipGeometry {
		sg := true
		summary.SkipGeometry = &sg
	}

	return &StationDetailResult{
		Network:     network,
		Query:       summary,
		Station:     st,
		Attribution: Attribution,
		License:     LicenseName,
	}, nil
}

// Stations queries geodetic stations from one supported IGN geodetic network by exact id,
// bbox, point+radius_km, or bounded page (limit <= 200), with optional province filtering.
func (c *Client) Stations(ctx context.Context, q StationQuery, strictCanonical bool) (*StationsResult, error) {
	network, bbox, limit, provFolded, summary, err := ValidateStationQuery(q, strictCanonical)
	if err != nil {
		return nil, err
	}

	if summary.Mode == "id" {
		detail, err := c.Station(ctx, network, summary.ID, q.SkipGeometry, true)
		if err != nil {
			return nil, err
		}
		one := 1
		return &StationsResult{
			Network:        network,
			Query:          summary,
			NumberMatched:  &one,
			NumberReturned: &one,
			Count:          1,
			Truncated:      false,
			Stations:       []Station{detail.Station},
			Attribution:    Attribution,
			License:        LicenseName,
		}, nil
	}

	params := url.Values{}
	params.Set("f", "json")
	params.Set("limit", strconv.Itoa(limit))
	if q.Offset > 0 {
		params.Set("offset", strconv.Itoa(q.Offset))
	}
	if q.SkipGeometry {
		params.Set("skipGeometry", "true")
	}
	if bbox != nil {
		bboxWire := bbox.FormatOGC()
		if _, err := ValidateWireBBox(bboxWire, MaxStationBBoxSpanDeg); err != nil {
			return nil, err
		}
		params.Set("bbox", bboxWire)
	}

	body, err := c.doJSON(ctx, c.ogcHTTPClient, http.MethodGet, c.ogcEndpoint("/collections/"+network+"/items", params), nil, "ign_"+network)
	if err != nil {
		return nil, err
	}
	fc, err := decodeFeatureCollection(body)
	if err != nil {
		return nil, err
	}
	if err := validateFeatureCollectionCounts(fc, network, limit, q.Offset); err != nil {
		return nil, err
	}

	allStations := make([]Station, 0, len(fc.Features))
	for _, f := range fc.Features {
		allStations = append(allStations, normalizeStationFeature(network, f))
	}

	var warnings []string
	truncated, truncWarn := checkTruncation(network, fc.NumberMatched, fc.NumberReturned, len(allStations), fc.HasNextLink)
	if truncWarn != "" {
		warnings = append(warnings, truncWarn)
	}

	filtered := allStations
	// Point+radius exact Haversine distance computation & filtering.
	if summary.Mode == "point_radius" && summary.Lat != nil && summary.Lon != nil && summary.RadiusKM != nil {
		radMeters := *summary.RadiusKM * 1000.0
		var inRadius []Station
		missingCoords := 0
		for _, st := range filtered {
			if st.Latitude == nil || st.Longitude == nil {
				missingCoords++
				continue
			}
			distKM := HaversineMeters(*summary.Lat, *summary.Lon, *st.Latitude, *st.Longitude) / 1000.0
			if distKM <= *summary.RadiusKM+1e-9 || distKM*1000.0 <= radMeters+1e-6 {
				d := math.Round(distKM*1000.0) / 1000.0
				st.DistanceKM = &d
				inRadius = append(inRadius, st)
			}
		}
		if len(filtered) > 0 && missingCoords == len(filtered) {
			return nil, &UpstreamError{Message: fmt.Sprintf("IGN %s returned %d features, all missing valid coordinates for distance calculation", network, len(filtered))}
		}
		if missingCoords > 0 {
			warnings = append(warnings, fmt.Sprintf("skipped %d station(s) missing valid coordinates during radius distance filtering", missingCoords))
		}
		sort.SliceStable(inRadius, func(i, j int) bool {
			di, dj := *inRadius[i].DistanceKM, *inRadius[j].DistanceKM
			if di != dj {
				return di < dj
			}
			return inRadius[i].ID < inRadius[j].ID
		})
		filtered = inRadius
	}

	// Client-side accent-folded province filter (honest warnings on missing province or truncated page).
	if provFolded != "" {
		var matched []Station
		missingProv := 0
		for _, st := range filtered {
			if strings.TrimSpace(st.Province) == "" {
				missingProv++
				continue
			}
			if strings.Contains(FoldSpanishText(st.Province), provFolded) {
				matched = append(matched, st)
			}
		}
		if len(filtered) > 0 && missingProv == len(filtered) {
			return nil, &UpstreamError{Message: fmt.Sprintf("IGN %s returned %d features, all missing province metadata for --province filtering", network, len(filtered))}
		}
		if missingProv > 0 {
			warnings = append(warnings, fmt.Sprintf("skipped %d station(s) missing province metadata during province filtering", missingProv))
		}
		if truncated {
			warnings = append(warnings, "province filter was applied client-side to the truncated OGC page only; narrow with --bbox or --lat/--lon for complete coverage")
		}
		filtered = matched
	}

	if filtered == nil {
		filtered = []Station{}
	}

	return &StationsResult{
		Network:        network,
		Query:          summary,
		NumberMatched:  fc.NumberMatched,
		NumberReturned: fc.NumberReturned,
		Count:          len(filtered),
		Truncated:      truncated,
		Stations:       filtered,
		Warnings:       warnings,
		TimeStamp:      fc.TimeStamp,
		Attribution:    Attribution,
		License:        LicenseName,
	}, nil
}

// TideGauges queries IGN's tide-gauge network (red_mareografos).
func (c *Client) TideGauges(ctx context.Context, q TideGaugeQuery) (*StationsResult, error) {
	return c.Stations(ctx, StationQuery{
		Network:      CollectionMareografos,
		ID:           q.ID,
		BBox:         q.BBox,
		Lat:          q.Lat,
		Lon:          q.Lon,
		RadiusKM:     q.RadiusKM,
		Limit:        q.Limit,
		Offset:       q.Offset,
		SkipGeometry: q.SkipGeometry,
	}, true)
}

// SearchToponyms queries NGBE geographic place names by text using the official IGN NGBE viewer
// search endpoint (POST https://visualizadores.ign.es/api/NGBE) with strict safe literal escaping.
func (c *Client) SearchToponyms(ctx context.Context, q ToponymSearchQuery) (*ToponymSearchResult, error) {
	cleanQuery, _, provFolded, page, limit, summary, err := ValidateToponymSearchQuery(q)
	if err != nil {
		return nil, err
	}

	reqBody, err := json.Marshal(struct {
		Where string `json:"where"`
		Page  int    `json:"page"`
	}{
		Where: BuildNGBEWhereClause(cleanQuery),
		Page:  page,
	})
	if err != nil {
		return nil, &UpstreamError{Message: "failed to encode NGBE search request payload"}
	}

	body, err := c.doJSON(ctx, c.ngbeHTTPClient, http.MethodPost, c.ngbeSearchEndpoint(), reqBody, "ign_ngbe_search")
	if err != nil {
		return nil, err
	}
	decoded, err := decodeNGBESearchResponse(body)
	if err != nil {
		return nil, err
	}

	items := decoded.Items
	var warnings []string

	if provFolded != "" {
		var matched []Toponym
		missingProv := 0
		for _, it := range items {
			if strings.TrimSpace(it.Province) == "" {
				missingProv++
				continue
			}
			if strings.Contains(FoldSpanishText(it.Province), provFolded) {
				matched = append(matched, it)
			}
		}
		if len(items) > 0 && missingProv == len(items) {
			return nil, &UpstreamError{Message: fmt.Sprintf("IGN NGBE search returned %d items, all missing province metadata for province filtering", len(items))}
		}
		if missingProv > 0 {
			warnings = append(warnings, fmt.Sprintf("skipped %d toponym(s) missing province metadata during province filtering", missingProv))
		}
		items = matched
	}

	truncated := false
	if len(items) > limit {
		items = items[:limit]
		truncated = true
	}
	if decoded.Total != nil && *decoded.Total > len(items) {
		truncated = true
		warnings = append(warnings, fmt.Sprintf("results truncated: showing %d of %d total NGBE matches (page %d; adjust --limit up to %d or --page)",
			len(items), *decoded.Total, page, MaxLimit))
	} else if truncated {
		warnings = append(warnings, fmt.Sprintf("results capped at --limit %d", limit))
	}

	if items == nil {
		items = []Toponym{}
	}

	return &ToponymSearchResult{
		SourceEndpoint: DefaultNGBESearchBaseURL + NGBESearchPath,
		Query:          summary,
		Total:          decoded.Total,
		Page:           decoded.Page,
		UpstreamLimit:  decoded.Limit,
		Count:          len(items),
		Truncated:      truncated,
		Toponyms:       items,
		Warnings:       warnings,
		Attribution:    Attribution,
		License:        LicenseName,
	}, nil
}

// NearbyToponyms queries NGBE geographic place names (namedplace) spatially via OGC API Features.
// Never sends skipGeometry=true because namedplace coordinates reside exclusively in GeoJSON geometry.
func (c *Client) NearbyToponyms(ctx context.Context, q NearbyToponymsQuery) (*NearbyToponymsResult, error) {
	bbox, limit, radiusM, summary, err := ValidateNearbyToponymsQuery(q)
	if err != nil {
		return nil, err
	}

	bboxWire := bbox.FormatOGC()
	if _, err := ValidateWireBBox(bboxWire, MaxToponymBBoxSpanDeg); err != nil {
		return nil, err
	}
	params := url.Values{}
	params.Set("f", "json")
	params.Set("bbox", bboxWire)
	params.Set("limit", strconv.Itoa(limit))
	if q.Offset > 0 {
		params.Set("offset", strconv.Itoa(q.Offset))
	}

	body, err := c.doJSON(ctx, c.ogcHTTPClient, http.MethodGet, c.ogcEndpoint("/collections/"+CollectionNamedPlace+"/items", params), nil, "ign_namedplace")
	if err != nil {
		return nil, err
	}
	fc, err := decodeFeatureCollection(body)
	if err != nil {
		return nil, err
	}
	if err := validateFeatureCollectionCounts(fc, CollectionNamedPlace, limit, q.Offset); err != nil {
		return nil, err
	}

	all := make([]Toponym, 0, len(fc.Features))
	for _, f := range fc.Features {
		all = append(all, normalizeNamedPlaceFeature(f))
	}

	var warnings []string
	truncated, truncWarn := checkTruncation(CollectionNamedPlace, fc.NumberMatched, fc.NumberReturned, len(all), fc.HasNextLink)
	if truncWarn != "" {
		warnings = append(warnings, truncWarn)
	}

	resultItems := all
	if summary.Mode == "point_radius" && summary.Lat != nil && summary.Lon != nil && radiusM != nil {
		var inRadius []Toponym
		missingCoords := 0
		for _, item := range all {
			if item.Latitude == nil || item.Longitude == nil {
				missingCoords++
				continue
			}
			distM := HaversineMeters(*summary.Lat, *summary.Lon, *item.Latitude, *item.Longitude)
			if distM <= *radiusM+1e-6 {
				dm := math.Round(distM*10.0) / 10.0
				dkm := math.Round((distM/1000.0)*1000.0) / 1000.0
				item.DistanceM = &dm
				item.DistanceKM = &dkm
				inRadius = append(inRadius, item)
			}
		}
		if len(all) > 0 && missingCoords == len(all) {
			return nil, &UpstreamError{Message: fmt.Sprintf("IGN namedplace returned %d features, all missing valid coordinates for distance calculation", len(all))}
		}
		if missingCoords > 0 {
			warnings = append(warnings, fmt.Sprintf("skipped %d toponym(s) missing valid coordinates during radius distance filtering", missingCoords))
		}
		sort.SliceStable(inRadius, func(i, j int) bool {
			di, dj := *inRadius[i].DistanceM, *inRadius[j].DistanceM
			if di != dj {
				return di < dj
			}
			return inRadius[i].ID < inRadius[j].ID
		})
		resultItems = inRadius
	}

	if resultItems == nil {
		resultItems = []Toponym{}
	}

	return &NearbyToponymsResult{
		Collection:     CollectionNamedPlace,
		Query:          summary,
		NumberMatched:  fc.NumberMatched,
		NumberReturned: fc.NumberReturned,
		Count:          len(resultItems),
		Truncated:      truncated,
		Toponyms:       resultItems,
		Warnings:       warnings,
		TimeStamp:      fc.TimeStamp,
		Attribution:    Attribution,
		License:        LicenseName,
	}, nil
}

func (c *Client) doJSON(ctx context.Context, hc *http.Client, method, endpoint string, reqBody []byte, routeLabel string) ([]byte, error) {
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, defaultHTTPTimeout)
		defer cancel()
	}

	var lastErr error
	for attempt := 0; attempt < 2; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		body, retryWait, err := c.doSingleRequest(ctx, hc, method, endpoint, reqBody, routeLabel)
		if err == nil {
			return body, nil
		}
		lastErr = err

		var nr *nonRetryableError
		if errors.As(err, &nr) {
			return nil, nr.err
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if attempt == 0 {
			wait := retryWait
			if wait < 0 {
				return nil, err
			}
			if wait == 0 {
				wait = c.retryDelay
			}
			if wait > 0 {
				if dl, ok := ctx.Deadline(); ok && time.Until(dl) <= wait {
					return nil, err
				}
				timer := time.NewTimer(wait)
				select {
				case <-timer.C:
				case <-ctx.Done():
					timer.Stop()
					return nil, ctx.Err()
				}
			}
		}
	}
	return nil, lastErr
}

func (c *Client) doSingleRequest(ctx context.Context, hc *http.Client, method, endpoint string, reqBody []byte, routeLabel string) ([]byte, time.Duration, error) {
	var bodyReader io.Reader
	if len(reqBody) > 0 {
		bodyReader = bytes.NewReader(reqBody)
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, bodyReader)
	if err != nil {
		return nil, -1, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("failed to build request for %s", routeLabel)}}
	}
	req.Header.Set("Accept", "application/geo+json, application/json")
	req.Header.Set("User-Agent", userAgent)
	if len(reqBody) > 0 {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := hc.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, -1, ctx.Err()
		}
		var nr *nonRetryableError
		if errors.As(err, &nr) {
			return nil, -1, nr
		}
		if isMalformedRedirectError(err) {
			return nil, -1, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("upstream returned malformed redirect target on %s", routeLabel)}}
		}
		var netErr net.Error
		if errors.As(err, &netErr) && netErr.Timeout() {
			return nil, 0, context.DeadlineExceeded
		}
		return nil, 0, &UpstreamError{Message: fmt.Sprintf("network error fetching %s", routeLabel)}
	}
	defer resp.Body.Close()

	// Classify 403/429 immediately at headers without reading body or retrying.
	if resp.StatusCode == http.StatusForbidden || resp.StatusCode == http.StatusTooManyRequests {
		raHint, _, _ := parseRetryAfterHeaders(resp.Header.Values("Retry-After"), c.nowFunc())
		return nil, -1, &nonRetryableError{err: &UpstreamError{
			StatusCode: resp.StatusCode,
			Blocked:    true,
			RetryAfter: raHint,
			Message:    fmt.Sprintf("IGN blocked or rate-limited %s (HTTP %d)", routeLabel, resp.StatusCode),
		}}
	}

	if resp.StatusCode == http.StatusNotFound {
		return nil, -1, &nonRetryableError{err: &NotFoundError{
			Message: fmt.Sprintf("IGN resource not found on %s (HTTP 404)", routeLabel),
		}}
	}

	if resp.StatusCode == http.StatusServiceUnavailable {
		raHint, wait, ok := parseRetryAfterHeaders(resp.Header.Values("Retry-After"), c.nowFunc())
		if !ok {
			return nil, -1, &nonRetryableError{err: &UpstreamError{
				StatusCode: resp.StatusCode,
				RetryAfter: raHint,
				Message:    fmt.Sprintf("IGN service unavailable on %s (HTTP 503)", routeLabel),
			}}
		}
		return nil, wait, &UpstreamError{
			StatusCode: resp.StatusCode,
			RetryAfter: raHint,
			Message:    fmt.Sprintf("IGN service unavailable on %s (HTTP 503)", routeLabel),
		}
	}

	if resp.StatusCode == http.StatusInternalServerError || resp.StatusCode == http.StatusBadGateway || resp.StatusCode == http.StatusGatewayTimeout {
		return nil, -1, &nonRetryableError{err: &UpstreamError{
			StatusCode: resp.StatusCode,
			Message:    fmt.Sprintf("IGN upstream server error on %s (HTTP %d)", routeLabel, resp.StatusCode),
		}}
	}

	if resp.StatusCode != http.StatusOK {
		return nil, -1, &nonRetryableError{err: &UpstreamError{
			StatusCode: resp.StatusCode,
			Message:    fmt.Sprintf("IGN returned unexpected HTTP %d on %s", resp.StatusCode, routeLabel),
		}}
	}

	limited := io.LimitReader(resp.Body, maxResponseBytes+1)
	body, err := io.ReadAll(limited)
	if err != nil {
		if ctx.Err() != nil {
			return nil, -1, ctx.Err()
		}
		return nil, 0, &UpstreamError{Message: fmt.Sprintf("interrupted response reading %s", routeLabel)}
	}
	if len(body) > maxResponseBytes {
		return nil, -1, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("IGN response for %s exceeded %d-byte safety limit", routeLabel, maxResponseBytes)}}
	}
	if !utf8.Valid(body) {
		return nil, -1, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("IGN response for %s contained invalid UTF-8", routeLabel)}}
	}

	trimmed := trimJSONWhitespace(body)
	if len(trimmed) == 0 || !json.Valid(trimmed) {
		return nil, -1, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("IGN response for %s was not valid JSON", routeLabel)}}
	}
	if HasUnpairedSurrogateEscape(trimmed) {
		return nil, -1, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("IGN response for %s contained unpaired UTF-16 surrogate escape", routeLabel)}}
	}
	return trimmed, 0, nil
}

func trimJSONWhitespace(b []byte) []byte {
	start := 0
	for start < len(b) && (b[start] == ' ' || b[start] == '\t' || b[start] == '\r' || b[start] == '\n') {
		start++
	}
	end := len(b)
	for end > start && (b[end-1] == ' ' || b[end-1] == '\t' || b[end-1] == '\r' || b[end-1] == '\n') {
		end--
	}
	return b[start:end]
}

func isMalformedRedirectError(err error) bool {
	var urlErr *url.Error
	if errors.As(err, &urlErr) && urlErr.Err != nil {
		msg := strings.ToLower(urlErr.Err.Error())
		if strings.Contains(msg, "location") || strings.Contains(msg, "invalid url escape") || strings.Contains(msg, "missing protocol scheme") || strings.Contains(msg, "invalid port") {
			return true
		}
	}
	return false
}

// parseRetryAfterHeaders inspects all Retry-After header values per RFC 9110 §10.2.3.
// Fails closed on multiple/conflicting headers or blank/invalid/oversized values.
func parseRetryAfterHeaders(values []string, now time.Time) (string, time.Duration, bool) {
	if len(values) == 0 {
		return "", 0, true
	}
	if len(values) > 1 {
		return "", -1, false
	}
	val := strings.TrimSpace(values[0])
	if val == "" {
		return "", -1, false
	}
	if len(val) > maxRetryAfterHintLen || HasInvalidInputText(val) {
		return "", -1, false
	}
	if isAllASCIIDigits(val) {
		secs, err := strconv.ParseUint(val, 10, 64)
		if err != nil {
			return "", -1, false
		}
		if secs > maxRetryAfterSecs {
			return val, -1, false
		}
		return val, time.Duration(secs) * time.Second, true
	}
	if t, err := http.ParseTime(val); err == nil {
		d := t.Sub(now)
		if d < 0 {
			return val, 0, true
		}
		if d > maxRetryAfterDelay {
			return val, -1, false
		}
		return val, d, true
	}
	return "", -1, false
}
