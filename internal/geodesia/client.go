package geodesia

import (
	"bytes"
	"compress/flate"
	"compress/gzip"
	"compress/zlib"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	defaultHTTPTimeout    = 25 * time.Second
	defaultRetryDelay     = 400 * time.Millisecond
	maxRetryAfterSecs     = 5
	maxRetryAfterDelay    = time.Duration(maxRetryAfterSecs) * time.Second
	maxRetryAfterHintLen  = 64
	maxRedirects          = 4
	maxResponseBytes      = 16 << 20 // 16 MiB decompressed cap
	maxCandidatePages     = 5        // Bounded OGC candidate gathering (up to 1,000 raw features at limit=200)
	maxViewerScanPages    = 5        // Bounded NGBE viewer scan for province filtering (up to 4,000 raw rows)
	defaultViewerPageSize = 800      // Standard IGN NGBE viewer page size
	bboxCheckToleranceDeg = 1e-5     // ~1.1 m tolerance for checking returned points against requested bbox
	userAgent             = "ign-geodesia-cli/0.1 (+https://github.com/AbrahamCete/ign-geodesia-cli)"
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
	if addr, err := netip.ParseAddr(host); err == nil {
		return strings.ToLower(addr.String())
	}
	return strings.ToLower(host)
}

var (
	ipv4LoopbackAddr = netip.MustParseAddr("127.0.0.1")
	ipv6LoopbackAddr = netip.MustParseAddr("::1")
)

func isLoopbackHost(host string) bool {
	if equalFoldASCII(host, "localhost") {
		return true
	}
	if strings.Contains(host, "%") {
		return false
	}
	addr, err := netip.ParseAddr(host)
	if err != nil || addr.Zone() != "" || addr.Is4In6() {
		return false
	}
	return addr == ipv4LoopbackAddr || addr == ipv6LoopbackAddr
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
			if !sameEscapedRedirectPath(req.URL, initURL) {
				return &nonRetryableError{err: &UpstreamError{Message: "upstream redirect altered approved API route (blocked)"}}
			}
			if !sameStrictRedirectQuery(req.URL, initURL) {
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

func hasAmbiguousRedirectPath(escaped string) bool {
	if escaped == "" {
		return false
	}
	lower := strings.ToLower(escaped)
	if strings.Contains(lower, "%2f") || strings.Contains(lower, "%5c") || strings.Contains(escaped, "//") {
		return true
	}
	for _, seg := range strings.Split(escaped, "/") {
		ls := strings.ToLower(seg)
		if ls == "." || ls == ".." || ls == "%2e" || ls == "%2e%2e" || ls == ".%2e" || ls == "%2e." {
			return true
		}
	}
	return false
}

func normalizeRedirectEscapedPath(u *url.URL) (string, bool) {
	escaped := u.EscapedPath()
	if hasAmbiguousRedirectPath(escaped) {
		return "", false
	}
	if u.RawPath != "" && hasAmbiguousRedirectPath(u.RawPath) {
		return "", false
	}
	if escaped == "" {
		return "/", true
	}
	if len(escaped) > 1 && strings.HasSuffix(escaped, "/") {
		escaped = escaped[:len(escaped)-1]
	}
	return escaped, true
}

func sameEscapedRedirectPath(target, initURL *url.URL) bool {
	tp, okT := normalizeRedirectEscapedPath(target)
	ip, okI := normalizeRedirectEscapedPath(initURL)
	return okT && okI && tp == ip
}

func sameStrictRedirectQuery(target, initURL *url.URL) bool {
	if strings.Contains(target.RawQuery, ";") || strings.Contains(initURL.RawQuery, ";") {
		return false
	}
	if target.RawQuery == "" && initURL.RawQuery == "" {
		return target.ForceQuery == initURL.ForceQuery
	}
	tq, errT := url.ParseQuery(target.RawQuery)
	iq, errI := url.ParseQuery(initURL.RawQuery)
	if errT != nil || errI != nil {
		return false
	}
	if len(tq) != len(iq) {
		return false
	}
	for k, iv := range iq {
		tv, ok := tq[k]
		if !ok || len(tv) != len(iv) {
			return false
		}
		tSorted := append([]string(nil), tv...)
		iSorted := append([]string(nil), iv...)
		sort.Strings(tSorted)
		sort.Strings(iSorted)
		for idx := range tSorted {
			if tSorted[idx] != iSorted[idx] {
				return false
			}
		}
	}
	return true
}

func (c *Client) ogcProvenance() string {
	if strings.TrimRight(c.baseURL, "/") == DefaultBaseURL {
		return "official"
	}
	if isLoopbackBaseURL(c.baseURL) {
		return "loopback_override"
	}
	return "custom_override"
}

func (c *Client) ngbeProvenance() string {
	if strings.TrimRight(c.ngbeSearchBaseURL, "/") == DefaultNGBESearchBaseURL {
		return "official"
	}
	if isLoopbackBaseURL(c.ngbeSearchBaseURL) {
		return "loopback_override"
	}
	return "custom_override"
}

func (c *Client) ngbeReportedSourceEndpoint() string {
	if c.ngbeProvenance() == "official" {
		return DefaultNGBESearchBaseURL + NGBESearchPath
	}
	return c.ngbeProvenance() + ":" + NGBESearchPath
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
	body, err := c.doJSON(ctx, c.ogcHTTPClient, http.MethodGet, c.ogcEndpoint("/collections", params), nil, "ign_collections", true)
	if err != nil {
		return nil, err
	}
	res, err := decodeNetworks(body)
	if err != nil {
		return nil, err
	}
	res.EndpointProvenance = c.ogcProvenance()
	return res, nil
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
	body, err := c.doJSON(ctx, c.ogcHTTPClient, http.MethodGet, endpoint, nil, "ign_"+network+"_item", true)
	if err != nil {
		return nil, err
	}
	f, err := decodeSingleFeature(body, network)
	if err != nil {
		return nil, err
	}
	featID, okID := decodeFeatureID(f.ID)
	if !okID {
		return nil, &UpstreamError{Message: fmt.Sprintf("IGN %s item response had invalid feature id type for requested id %q", network, id)}
	}
	if featID == "" {
		return nil, &UpstreamError{Message: fmt.Sprintf("IGN %s item response omitted feature id for requested id %q", network, id)}
	}
	if featID != id {
		return nil, &UpstreamError{Message: fmt.Sprintf("IGN %s item response returned a mismatched feature id for requested id %q", network, id)}
	}
	st := normalizeStationFeature(network, f)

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
		Network:            network,
		Query:              summary,
		Station:            st,
		EndpointProvenance: c.ogcProvenance(),
		Attribution:        AttributionOGC,
		License:            LicenseName,
		LicenseURL:         LicenseURL,
	}, nil
}

func pointInBBoxWithTolerance(lat, lon float64, b BBox) bool {
	return lon >= b.MinLon-bboxCheckToleranceDeg && lon <= b.MaxLon+bboxCheckToleranceDeg &&
		lat >= b.MinLat-bboxCheckToleranceDeg && lat <= b.MaxLat+bboxCheckToleranceDeg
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
		f := false
		t := true
		return &StationsResult{
			Network:            network,
			Query:              summary,
			Count:              1,
			Truncated:          false,
			HasMore:            &f,
			Completeness:       "complete",
			ScanComplete:       &t,
			Stations:           []Station{detail.Station},
			EndpointProvenance: c.ogcProvenance(),
			Attribution:        AttributionOGC,
			License:            LicenseName,
			LicenseURL:         LicenseURL,
		}, nil
	}

	var warnings []string
	if summary.Mode == "point_radius" && summary.Lat != nil && summary.Lon != nil && summary.RadiusKM != nil {
		if _, clipped, cerr := bboxFromPointRadiusMetersDetailed(*summary.Lat, *summary.Lon, *summary.RadiusKM*1000.0, MinStationRadiusKM*1000.0, MaxStationRadiusKM*1000.0, MaxStationBBoxSpanDeg); cerr == nil && clipped {
			warnings = append(warnings, "search envelope was clipped to Spain/FIR bounds (lat [26.0, 45.5], lon [-20.0, 6.0])")
		}
	}

	needsClientFilter := summary.Mode == "point_radius" || provFolded != ""
	var (
		allStations     []Station
		firstMatched    *int
		firstTimeStamp  string
		totalRawScanned int
		singlePageRet   *int
		truncated       bool
		hasMore         *bool
		completeness    string
		scanCompletePtr *bool
	)

	fetchPage := func(reqLimit, reqOffset int) (*decodedFeatureCollection, error) {
		params := url.Values{}
		params.Set("f", "json")
		params.Set("limit", strconv.Itoa(reqLimit))
		if reqOffset > 0 {
			params.Set("offset", strconv.Itoa(reqOffset))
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
		body, err := c.doJSON(ctx, c.ogcHTTPClient, http.MethodGet, c.ogcEndpoint("/collections/"+network+"/items", params), nil, "ign_"+network, true)
		if err != nil {
			return nil, err
		}
		fc, err := decodeFeatureCollection(body, network)
		if err != nil {
			return nil, err
		}
		if err := validateFeatureCollectionCounts(fc, network, reqLimit, reqOffset); err != nil {
			return nil, err
		}
		return fc, nil
	}

	if !needsClientFilter {
		fc, err := fetchPage(limit, q.Offset)
		if err != nil {
			return nil, err
		}
		firstMatched = fc.NumberMatched
		singlePageRet = fc.NumberReturned
		firstTimeStamp = fc.TimeStamp
		allStations = make([]Station, 0, len(fc.Features))
		usableCount := 0
		for _, f := range fc.Features {
			st := normalizeStationFeature(network, f)
			if strings.TrimSpace(st.ID) != "" || strings.TrimSpace(st.Name) != "" {
				usableCount++
			}
			allStations = append(allStations, st)
		}
		if len(allStations) > 0 && usableCount == 0 {
			return nil, &UpstreamError{Message: fmt.Sprintf("IGN %s returned %d unusable feature(s) missing both id and name", network, len(allStations))}
		}
		var truncWarn string
		truncated, hasMore, completeness, truncWarn = evaluateOGCPageCompleteness(network, fc.NumberMatched, len(allStations), limit, q.Offset, fc.HasNextLink)
		if truncWarn != "" {
			warnings = append(warnings, truncWarn)
		}
		if summary.Mode == "bbox" && bbox != nil {
			var inBox []Station
			outOfBox := 0
			for _, st := range allStations {
				if st.Latitude != nil && st.Longitude != nil && !pointInBBoxWithTolerance(*st.Latitude, *st.Longitude, *bbox) {
					outOfBox++
					continue
				}
				inBox = append(inBox, st)
			}
			if len(allStations) > 0 && outOfBox == len(allStations) {
				return nil, &UpstreamError{Message: fmt.Sprintf("IGN %s returned %d station(s), all outside the requested bbox", network, outOfBox)}
			}
			if outOfBox > 0 {
				warnings = append(warnings, fmt.Sprintf("excluded %d station(s) whose coordinates fell outside the requested bbox", outOfBox))
			}
			allStations = inBox
		}
		if allStations == nil {
			allStations = []Station{}
		}
		return &StationsResult{
			Network:            network,
			Query:              summary,
			NumberMatched:      firstMatched,
			NumberReturned:     singlePageRet,
			Count:              len(allStations),
			Truncated:          truncated,
			HasMore:            hasMore,
			Completeness:       completeness,
			Stations:           allStations,
			Warnings:           warnings,
			TimeStamp:          firstTimeStamp,
			EndpointProvenance: c.ogcProvenance(),
			Attribution:        AttributionOGC,
			License:            LicenseName,
			LicenseURL:         LicenseURL,
		}, nil
	}

	// Client-side filtered/ranked mode (point_radius and/or province): gather bounded candidates
	// using MaxLimit pages before filtering, sorting, and applying user offset/limit.
	seenCrossPageIDs := make(map[string]struct{})
	upOffset := 0
	scanComplete := false
	usableTotal := 0
	for p := 0; p < maxCandidatePages; p++ {
		fc, err := fetchPage(MaxLimit, upOffset)
		if err != nil {
			return nil, err
		}
		if p == 0 {
			firstMatched = fc.NumberMatched
			firstTimeStamp = fc.TimeStamp
		}
		totalRawScanned += len(fc.Features)
		for _, f := range fc.Features {
			st := normalizeStationFeature(network, f)
			if st.ID != "" {
				if _, dup := seenCrossPageIDs[st.ID]; dup {
					return nil, &UpstreamError{Message: fmt.Sprintf("IGN %s pagination returned duplicate feature id across pages", network)}
				}
				seenCrossPageIDs[st.ID] = struct{}{}
			}
			if strings.TrimSpace(st.ID) != "" || strings.TrimSpace(st.Name) != "" {
				usableTotal++
			}
			allStations = append(allStations, st)
		}
		upOffset += len(fc.Features)
		if len(fc.Features) == 0 {
			scanComplete = true
			break
		}
		if fc.NumberMatched != nil {
			if upOffset >= *fc.NumberMatched && !fc.HasNextLink {
				scanComplete = true
				break
			}
		} else if !fc.HasNextLink && len(fc.Features) < MaxLimit {
			scanComplete = true
			break
		}
	}
	if len(allStations) > 0 && usableTotal == 0 {
		return nil, &UpstreamError{Message: fmt.Sprintf("IGN %s returned %d unusable feature(s) missing both id and name", network, len(allStations))}
	}

	// Filter out-of-box stations in explicit bbox + province mode.
	filtered := allStations
	if summary.Mode == "bbox" && bbox != nil {
		var inBox []Station
		outOfBox := 0
		for _, st := range filtered {
			if st.Latitude != nil && st.Longitude != nil && !pointInBBoxWithTolerance(*st.Latitude, *st.Longitude, *bbox) {
				outOfBox++
				continue
			}
			inBox = append(inBox, st)
		}
		if len(filtered) > 0 && outOfBox == len(filtered) {
			return nil, &UpstreamError{Message: fmt.Sprintf("IGN %s returned %d station(s), all outside the requested bbox", network, outOfBox)}
		}
		if outOfBox > 0 {
			warnings = append(warnings, fmt.Sprintf("excluded %d station(s) whose coordinates fell outside the requested bbox", outOfBox))
		}
		filtered = inBox
	}

	// Point+radius exact spherical Haversine distance computation, unrounded sorting, & filtering.
	if summary.Mode == "point_radius" && summary.Lat != nil && summary.Lon != nil && summary.RadiusKM != nil {
		type scoredStation struct {
			st    Station
			distM float64
		}
		radMeters := *summary.RadiusKM * 1000.0
		var scored []scoredStation
		missingCoords := 0
		for _, st := range filtered {
			if st.Latitude == nil || st.Longitude == nil {
				missingCoords++
				continue
			}
			distM := HaversineMeters(*summary.Lat, *summary.Lon, *st.Latitude, *st.Longitude)
			if distM <= radMeters+1e-6 {
				dkm := math.Round(distM) / 1000.0
				st.DistanceKM = &dkm
				scored = append(scored, scoredStation{st: st, distM: distM})
			}
		}
		if len(filtered) > 0 && missingCoords == len(filtered) {
			return nil, &UpstreamError{Message: fmt.Sprintf("IGN %s returned %d features, all missing valid coordinates for distance calculation", network, len(filtered))}
		}
		if missingCoords > 0 {
			warnings = append(warnings, fmt.Sprintf("skipped %d station(s) missing valid coordinates during radius distance filtering", missingCoords))
		}
		sort.SliceStable(scored, func(i, j int) bool {
			if scored[i].distM != scored[j].distM {
				return scored[i].distM < scored[j].distM
			}
			return scored[i].st.ID < scored[j].st.ID
		})
		inRadius := make([]Station, len(scored))
		for i, sc := range scored {
			inRadius[i] = sc.st
		}
		filtered = inRadius
	}

	// Client-side accent-folded province filter.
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
		filtered = matched
	}

	totalQualifying := len(filtered)
	var pageItems []Station
	if q.Offset < totalQualifying {
		end := q.Offset + limit
		if end > totalQualifying {
			end = totalQualifying
		}
		pageItems = filtered[q.Offset:end]
	} else {
		pageItems = []Station{}
	}

	moreMatches := (q.Offset+len(pageItems) < totalQualifying) || !scanComplete
	truncated = moreMatches
	hasMore = &moreMatches
	scanCompletePtr = &scanComplete
	if !scanComplete {
		completeness = "partial"
		matchedStr := "unknown"
		if firstMatched != nil {
			matchedStr = strconv.Itoa(*firstMatched)
		}
		warnings = append(warnings, fmt.Sprintf("partial upstream scan on %s: scanned %d of %s upstream features (page cap %d reached); ranking/filtering is local to the scanned subset — narrow with --bbox or smaller radius for complete coverage",
			network, totalRawScanned, matchedStr, maxCandidatePages))
	} else if q.Offset+len(pageItems) < totalQualifying {
		completeness = "partial"
		warnings = append(warnings, fmt.Sprintf("showing %d of %d qualifying stations on %s (all %d upstream features scanned; increase --limit up to %d or use --offset)",
			len(pageItems), totalQualifying, network, totalRawScanned, MaxLimit))
	} else {
		completeness = "complete"
	}

	rawRet := totalRawScanned
	return &StationsResult{
		Network:            network,
		Query:              summary,
		NumberMatched:      firstMatched,
		NumberReturned:     &rawRet,
		Count:              len(pageItems),
		Truncated:          truncated,
		HasMore:            hasMore,
		Completeness:       completeness,
		ScanComplete:       scanCompletePtr,
		Stations:           pageItems,
		Warnings:           warnings,
		TimeStamp:          firstTimeStamp,
		EndpointProvenance: c.ogcProvenance(),
		Attribution:        AttributionOGC,
		License:            LicenseName,
		LicenseURL:         LicenseURL,
	}, nil
}

// TideGauges queries IGN's tide-gauge network (red_mareografos).
func (c *Client) TideGauges(ctx context.Context, q TideGaugeQuery) (*StationsResult, error) {
	return c.Stations(ctx, StationQuery{
		Network:      CollectionMareografos,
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
	}, true)
}

func (c *Client) fetchNGBEViewerPage(ctx context.Context, cleanQuery string, upPage int) (*decodedNGBESearch, error) {
	reqBody, err := json.Marshal(struct {
		Where string `json:"where"`
		Page  int    `json:"page"`
	}{
		Where: BuildNGBEWhereClause(cleanQuery),
		Page:  upPage,
	})
	if err != nil {
		return nil, &UpstreamError{Message: "failed to encode NGBE search request payload"}
	}
	body, err := c.doJSON(ctx, c.ngbeHTTPClient, http.MethodPost, c.ngbeSearchEndpoint(), reqBody, "ign_ngbe_search", false)
	if err != nil {
		return nil, err
	}
	return decodeNGBESearchResponse(body, upPage)
}

// SearchToponyms queries NGBE geographic place names by text using the official IGN NGBE viewer
// search endpoint (POST https://visualizadores.ign.es/api/NGBE) with strict safe literal escaping
// and bounded logical pagination across upstream viewer pages (typically 800 rows/page).
func (c *Client) SearchToponyms(ctx context.Context, q ToponymSearchQuery) (*ToponymSearchResult, error) {
	cleanQuery, _, provFolded, page, limit, summary, err := ValidateToponymSearchQuery(q)
	if err != nil {
		return nil, err
	}

	startIdx := (page - 1) * limit
	endIdx := startIdx + limit
	var (
		warnings      []string
		upstreamTotal *int
		upstreamLimit *int
		firstUpPage   int
		pageItems     []Toponym
		hasMore       bool
		scanComplete  bool
	)

	if provFolded == "" {
		// Unfiltered logical windowing across upstream viewer pages.
		estUpPage := startIdx/defaultViewerPageSize + 1
		firstDec, err := c.fetchNGBEViewerPage(ctx, cleanQuery, estUpPage)
		if err != nil {
			return nil, err
		}
		upstreamTotal = firstDec.Total
		upstreamLimit = firstDec.Limit

		upSize := defaultViewerPageSize
		if firstDec.Limit != nil && *firstDec.Limit > 0 {
			upSize = *firstDec.Limit
		} else if len(firstDec.Items) > 0 && estUpPage == 1 {
			upSize = len(firstDec.Items)
		}

		actualFirstUpPage := startIdx/upSize + 1
		var dec1 *decodedNGBESearch
		if actualFirstUpPage == estUpPage {
			dec1 = firstDec
		} else {
			dec1, err = c.fetchNGBEViewerPage(ctx, cleanQuery, actualFirstUpPage)
			if err != nil {
				return nil, err
			}
			upstreamTotal = dec1.Total
			if dec1.Limit != nil {
				upstreamLimit = dec1.Limit
				upSize = *dec1.Limit
			}
		}
		firstUpPage = actualFirstUpPage

		localStart := startIdx - (actualFirstUpPage-1)*upSize
		collected := make([]Toponym, 0, limit)
		if localStart >= 0 && localStart < len(dec1.Items) {
			take := dec1.Items[localStart:]
			if len(take) > limit {
				take = take[:limit]
			}
			collected = append(collected, take...)
		}

		// If the logical window straddles an upstream page boundary and more rows exist, fetch the next upstream page.
		needMoreForWindow := len(collected) < limit && len(dec1.Items) >= upSize
		if upstreamTotal != nil && actualFirstUpPage*upSize >= *upstreamTotal {
			needMoreForWindow = false
		}
		var dec2 *decodedNGBESearch
		if needMoreForWindow {
			dec2, err = c.fetchNGBEViewerPage(ctx, cleanQuery, actualFirstUpPage+1)
			if err != nil {
				return nil, err
			}
			if dec2.Total != nil {
				upstreamTotal = dec2.Total
			}
			rem := limit - len(collected)
			if rem > len(dec2.Items) {
				rem = len(dec2.Items)
			}
			collected = append(collected, dec2.Items[:rem]...)
		}

		pageItems = collected
		scanComplete = true
		if upstreamTotal != nil {
			hasMore = startIdx+len(pageItems) < *upstreamTotal
		} else if dec2 != nil {
			rem := limit - (len(dec1.Items) - localStart)
			if rem < 0 {
				rem = 0
			}
			hasMore = len(dec2.Items) > rem || len(dec2.Items) >= upSize
		} else {
			hasMore = localStart+len(pageItems) < len(dec1.Items) || len(dec1.Items) >= upSize
		}
		if hasMore {
			if upstreamTotal != nil {
				warnings = append(warnings, fmt.Sprintf("more NGBE matches remain: showing %d of %d total matches (logical page %d; use --page %d for next page)",
					len(pageItems), *upstreamTotal, page, page+1))
			} else {
				warnings = append(warnings, fmt.Sprintf("more NGBE matches may remain beyond logical page %d (use --page %d)", page, page+1))
			}
		}
	} else {
		// Province-filtered search: scan bounded upstream viewer pages until we collect enough
		// matching rows for the requested logical page (+1 lookahead) or exhaust upstream.
		var matchedAll []Toponym
		totalMissingProv := 0
		totalRawSeen := 0
		firstUpPage = 1
		upPage := 1
		exhausted := false

		for scanned := 0; scanned < maxViewerScanPages; scanned++ {
			dec, err := c.fetchNGBEViewerPage(ctx, cleanQuery, upPage)
			if err != nil {
				return nil, err
			}
			if scanned == 0 {
				upstreamTotal = dec.Total
				upstreamLimit = dec.Limit
			}
			upSize := defaultViewerPageSize
			if dec.Limit != nil && *dec.Limit > 0 {
				upSize = *dec.Limit
			}
			totalRawSeen += len(dec.Items)
			for _, it := range dec.Items {
				if strings.TrimSpace(it.Province) == "" {
					totalMissingProv++
					continue
				}
				if strings.Contains(FoldSpanishText(it.Province), provFolded) {
					matchedAll = append(matchedAll, it)
				}
			}

			pageEndRow := (upPage-1)*upSize + len(dec.Items)
			if len(dec.Items) == 0 || (dec.Total != nil && pageEndRow >= *dec.Total) || (dec.Total == nil && len(dec.Items) < upSize) {
				exhausted = true
				break
			}
			if len(matchedAll) > endIdx {
				break
			}
			upPage++
		}

		if totalRawSeen > 0 && totalMissingProv == totalRawSeen {
			return nil, &UpstreamError{Message: fmt.Sprintf("IGN NGBE search returned %d items, all missing province metadata for province filtering", totalRawSeen)}
		}
		if totalMissingProv > 0 {
			warnings = append(warnings, fmt.Sprintf("skipped %d toponym(s) missing province metadata during province filtering", totalMissingProv))
		}

		if startIdx < len(matchedAll) {
			end := endIdx
			if end > len(matchedAll) {
				end = len(matchedAll)
			}
			pageItems = matchedAll[startIdx:end]
		} else {
			pageItems = []Toponym{}
		}
		scanComplete = exhausted
		hasMore = (len(matchedAll) > endIdx) || !exhausted

		if !exhausted {
			warnings = append(warnings, fmt.Sprintf("province filter scanned %d upstream viewer page(s) (%d raw rows; upstream total %s); additional matching rows may exist on later pages (use --page %d or refine --query)",
				upPage, totalRawSeen, formatOptionalInt(upstreamTotal), page+1))
		} else if len(matchedAll) > endIdx {
			warnings = append(warnings, fmt.Sprintf("showing %d of %d province-filtered NGBE matches (logical page %d; use --page %d for next page)",
				len(pageItems), len(matchedAll), page, page+1))
		}
	}

	if pageItems == nil {
		pageItems = []Toponym{}
	}
	truncated := hasMore || !scanComplete
	pageVal := page
	var nextPagePtr *int
	if hasMore {
		np := page + 1
		nextPagePtr = &np
	}
	var upPagePtr *int
	if firstUpPage > 0 {
		up := firstUpPage
		upPagePtr = &up
	}

	return &ToponymSearchResult{
		SourceEndpoint:     c.ngbeReportedSourceEndpoint(),
		EndpointProvenance: c.ngbeProvenance(),
		Query:              summary,
		Total:              upstreamTotal,
		TotalScope:         "upstream_unfiltered",
		Page:               &pageVal,
		UpstreamPage:       upPagePtr,
		UpstreamLimit:      upstreamLimit,
		NextPage:           nextPagePtr,
		Count:              len(pageItems),
		Truncated:          truncated,
		HasMore:            hasMore,
		ScanComplete:       scanComplete,
		Toponyms:           pageItems,
		Warnings:           warnings,
		Attribution:        AttributionNGBEViewer,
		License:            LicenseName,
		LicenseURL:         LicenseURL,
	}, nil
}

func formatOptionalInt(v *int) string {
	if v == nil {
		return "unknown"
	}
	return strconv.Itoa(*v)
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

	var warnings []string
	if summary.Mode == "point_radius" && summary.Lat != nil && summary.Lon != nil && radiusM != nil {
		if _, clipped, cerr := bboxFromPointRadiusMetersDetailed(*summary.Lat, *summary.Lon, *radiusM, MinToponymRadiusM, MaxToponymRadiusM, MaxToponymBBoxSpanDeg); cerr == nil && clipped {
			warnings = append(warnings, "search envelope was clipped to Spain/FIR bounds (lat [26.0, 45.5], lon [-20.0, 6.0])")
		}
	}

	fetchPage := func(reqLimit, reqOffset int) (*decodedFeatureCollection, error) {
		params := url.Values{}
		params.Set("f", "json")
		params.Set("bbox", bboxWire)
		params.Set("limit", strconv.Itoa(reqLimit))
		if reqOffset > 0 {
			params.Set("offset", strconv.Itoa(reqOffset))
		}
		body, err := c.doJSON(ctx, c.ogcHTTPClient, http.MethodGet, c.ogcEndpoint("/collections/"+CollectionNamedPlace+"/items", params), nil, "ign_namedplace", true)
		if err != nil {
			return nil, err
		}
		fc, err := decodeFeatureCollection(body, CollectionNamedPlace)
		if err != nil {
			return nil, err
		}
		if err := validateFeatureCollectionCounts(fc, CollectionNamedPlace, reqLimit, reqOffset); err != nil {
			return nil, err
		}
		return fc, nil
	}

	if summary.Mode != "point_radius" {
		fc, err := fetchPage(limit, q.Offset)
		if err != nil {
			return nil, err
		}
		all := make([]Toponym, 0, len(fc.Features))
		usableCount := 0
		for _, f := range fc.Features {
			t := normalizeNamedPlaceFeature(f)
			if strings.TrimSpace(t.ID) != "" || strings.TrimSpace(t.Name) != "" {
				usableCount++
			}
			all = append(all, t)
		}
		if len(all) > 0 && usableCount == 0 {
			return nil, &UpstreamError{Message: fmt.Sprintf("IGN namedplace returned %d unusable feature(s) missing both id and name", len(all))}
		}
		truncated, hasMore, completeness, truncWarn := evaluateOGCPageCompleteness(CollectionNamedPlace, fc.NumberMatched, len(all), limit, q.Offset, fc.HasNextLink)
		if truncWarn != "" {
			warnings = append(warnings, truncWarn)
		}

		var inBox []Toponym
		outOfBox := 0
		for _, item := range all {
			if item.Latitude != nil && item.Longitude != nil && !pointInBBoxWithTolerance(*item.Latitude, *item.Longitude, bbox) {
				outOfBox++
				continue
			}
			inBox = append(inBox, item)
		}
		if len(all) > 0 && outOfBox == len(all) {
			return nil, &UpstreamError{Message: fmt.Sprintf("IGN namedplace returned %d toponym(s), all outside the requested bbox", outOfBox)}
		}
		if outOfBox > 0 {
			warnings = append(warnings, fmt.Sprintf("excluded %d toponym(s) whose coordinates fell outside the requested bbox", outOfBox))
		}
		if inBox == nil {
			inBox = []Toponym{}
		}
		return &NearbyToponymsResult{
			Collection:         CollectionNamedPlace,
			Query:              summary,
			NumberMatched:      fc.NumberMatched,
			NumberReturned:     fc.NumberReturned,
			Count:              len(inBox),
			Truncated:          truncated,
			HasMore:            hasMore,
			Completeness:       completeness,
			Toponyms:           inBox,
			Warnings:           warnings,
			TimeStamp:          fc.TimeStamp,
			EndpointProvenance: c.ogcProvenance(),
			Attribution:        AttributionOGC,
			License:            LicenseName,
			LicenseURL:         LicenseURL,
		}, nil
	}

	// Point+radius mode: gather bounded candidates at MaxLimit before Haversine filtering,
	// unrounded sorting, and applying user offset/limit.
	seenCrossPageIDs := make(map[string]struct{})
	var (
		all             []Toponym
		firstMatched    *int
		firstTimeStamp  string
		totalRawScanned int
		usableTotal     int
	)
	upOffset := 0
	scanComplete := false
	for p := 0; p < maxCandidatePages; p++ {
		fc, err := fetchPage(MaxLimit, upOffset)
		if err != nil {
			return nil, err
		}
		if p == 0 {
			firstMatched = fc.NumberMatched
			firstTimeStamp = fc.TimeStamp
		}
		totalRawScanned += len(fc.Features)
		for _, f := range fc.Features {
			t := normalizeNamedPlaceFeature(f)
			if t.ID != "" {
				if _, dup := seenCrossPageIDs[t.ID]; dup {
					return nil, &UpstreamError{Message: "IGN namedplace pagination returned duplicate feature id across pages"}
				}
				seenCrossPageIDs[t.ID] = struct{}{}
			}
			if strings.TrimSpace(t.ID) != "" || strings.TrimSpace(t.Name) != "" {
				usableTotal++
			}
			all = append(all, t)
		}
		upOffset += len(fc.Features)
		if len(fc.Features) == 0 {
			scanComplete = true
			break
		}
		if fc.NumberMatched != nil {
			if upOffset >= *fc.NumberMatched && !fc.HasNextLink {
				scanComplete = true
				break
			}
		} else if !fc.HasNextLink && len(fc.Features) < MaxLimit {
			scanComplete = true
			break
		}
	}
	if len(all) > 0 && usableTotal == 0 {
		return nil, &UpstreamError{Message: fmt.Sprintf("IGN namedplace returned %d unusable feature(s) missing both id and name", len(all))}
	}

	type scoredToponym struct {
		item  Toponym
		distM float64
	}
	var scored []scoredToponym
	missingCoords := 0
	for _, item := range all {
		if item.Latitude == nil || item.Longitude == nil {
			missingCoords++
			continue
		}
		distM := HaversineMeters(*summary.Lat, *summary.Lon, *item.Latitude, *item.Longitude)
		if distM <= *radiusM+1e-6 {
			dm := math.Round(distM*10.0) / 10.0
			dkm := math.Round((dm/1000.0)*10000.0) / 10000.0
			item.DistanceM = &dm
			item.DistanceKM = &dkm
			scored = append(scored, scoredToponym{item: item, distM: distM})
		}
	}
	if len(all) > 0 && missingCoords == len(all) {
		return nil, &UpstreamError{Message: fmt.Sprintf("IGN namedplace returned %d features, all missing valid coordinates for distance calculation", len(all))}
	}
	if missingCoords > 0 {
		warnings = append(warnings, fmt.Sprintf("skipped %d toponym(s) missing valid coordinates during radius distance filtering", missingCoords))
	}
	sort.SliceStable(scored, func(i, j int) bool {
		if scored[i].distM != scored[j].distM {
			return scored[i].distM < scored[j].distM
		}
		return scored[i].item.ID < scored[j].item.ID
	})

	totalQualifying := len(scored)
	var pageItems []Toponym
	if q.Offset < totalQualifying {
		end := q.Offset + limit
		if end > totalQualifying {
			end = totalQualifying
		}
		pageItems = make([]Toponym, 0, end-q.Offset)
		for _, sc := range scored[q.Offset:end] {
			pageItems = append(pageItems, sc.item)
		}
	} else {
		pageItems = []Toponym{}
	}

	moreMatches := (q.Offset+len(pageItems) < totalQualifying) || !scanComplete
	completeness := "complete"
	if !scanComplete {
		completeness = "partial"
		warnings = append(warnings, fmt.Sprintf("partial upstream scan on namedplace: scanned %d of %s upstream features (page cap %d reached); nearest ranking is local to the scanned subset — reduce --radius-m or narrow --bbox for complete coverage",
			totalRawScanned, formatOptionalInt(firstMatched), maxCandidatePages))
	} else if q.Offset+len(pageItems) < totalQualifying {
		completeness = "partial"
		warnings = append(warnings, fmt.Sprintf("showing %d of %d qualifying nearby toponyms (all %d upstream features scanned; increase --limit up to %d or use --offset)",
			len(pageItems), totalQualifying, totalRawScanned, MaxLimit))
	}

	rawRet := totalRawScanned
	return &NearbyToponymsResult{
		Collection:         CollectionNamedPlace,
		Query:              summary,
		NumberMatched:      firstMatched,
		NumberReturned:     &rawRet,
		Count:              len(pageItems),
		Truncated:          moreMatches,
		HasMore:            &moreMatches,
		Completeness:       completeness,
		ScanComplete:       &scanComplete,
		Toponyms:           pageItems,
		Warnings:           warnings,
		TimeStamp:          firstTimeStamp,
		EndpointProvenance: c.ogcProvenance(),
		Attribution:        AttributionOGC,
		License:            LicenseName,
		LicenseURL:         LicenseURL,
	}, nil
}

func (c *Client) doJSON(ctx context.Context, hc *http.Client, method, endpoint string, reqBody []byte, routeLabel string, checkContentCRS bool) ([]byte, error) {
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
		body, retryWait, err := c.doSingleRequest(ctx, hc, method, endpoint, reqBody, routeLabel, checkContentCRS)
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

func (c *Client) doSingleRequest(ctx context.Context, hc *http.Client, method, endpoint string, reqBody []byte, routeLabel string, checkContentCRS bool) ([]byte, time.Duration, error) {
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
		if isPermanentTLSError(err) {
			return nil, -1, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("TLS verification failed fetching %s", routeLabel)}}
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
				Message:    fmt.Sprintf("IGN service unavailable on %s (HTTP %d)", routeLabel, resp.StatusCode),
			}}
		}
		return nil, wait, &UpstreamError{
			StatusCode: resp.StatusCode,
			RetryAfter: raHint,
			Message:    fmt.Sprintf("IGN service unavailable on %s (HTTP %d)", routeLabel, resp.StatusCode),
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

	if checkContentCRS {
		if err := validateOGCContentCRS(resp.Header.Values("Content-Crs"), routeLabel); err != nil {
			return nil, -1, &nonRetryableError{err: err}
		}
	}

	limited := io.LimitReader(resp.Body, maxResponseBytes+1)
	body, err := io.ReadAll(limited)
	if err != nil {
		if ctx.Err() != nil {
			return nil, -1, ctx.Err()
		}
		if isPermanentDecompressionError(err) {
			return nil, -1, &nonRetryableError{err: &UpstreamError{Message: fmt.Sprintf("invalid compressed response reading %s", routeLabel)}}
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

func validateOGCContentCRS(values []string, routeLabel string) error {
	if len(values) == 0 {
		return nil
	}
	if len(values) > 1 {
		return &UpstreamError{Message: fmt.Sprintf("IGN %s response included multiple Content-Crs headers", routeLabel)}
	}
	raw := trimHTTPOWS(values[0])
	if raw == "" {
		return &UpstreamError{Message: fmt.Sprintf("IGN %s response included an empty Content-Crs header", routeLabel)}
	}
	if strings.HasPrefix(raw, "<") && strings.HasSuffix(raw, ">") {
		raw = strings.TrimSpace(raw[1 : len(raw)-1])
	}
	upper := strings.ToUpper(raw)
	switch upper {
	case "HTTP://WWW.OPENGIS.NET/DEF/CRS/OGC/1.3/CRS84",
		"HTTPS://WWW.OPENGIS.NET/DEF/CRS/OGC/1.3/CRS84",
		"HTTP://WWW.OPENGIS.NET/DEF/CRS/OGC/1.3/CRS84H",
		"HTTPS://WWW.OPENGIS.NET/DEF/CRS/OGC/1.3/CRS84H",
		"HTTP://WWW.OPENGIS.NET/DEF/CRS/OGC/0/CRS84",
		"HTTPS://WWW.OPENGIS.NET/DEF/CRS/OGC/0/CRS84",
		"HTTP://WWW.OPENGIS.NET/DEF/CRS/OGC/0/CRS84H",
		"HTTPS://WWW.OPENGIS.NET/DEF/CRS/OGC/0/CRS84H":
		return nil
	default:
		return &UpstreamError{Message: fmt.Sprintf("IGN %s response declared incompatible Content-Crs (expected OGC CRS84)", routeLabel)}
	}
}

func isPermanentTLSError(err error) bool {
	var (
		unknownAuth   x509.UnknownAuthorityError
		certInvalid   x509.CertificateInvalidError
		hostErr       x509.HostnameError
		sysRootsErr   x509.SystemRootsError
		constraintErr x509.ConstraintViolationError
		insecureAlg   x509.InsecureAlgorithmError
		tlsVerifyErr  *tls.CertificateVerificationError
		tlsRecordErr  tls.RecordHeaderError
		tlsAlertErr   tls.AlertError
	)
	return errors.As(err, &unknownAuth) ||
		errors.As(err, &certInvalid) ||
		errors.As(err, &hostErr) ||
		errors.As(err, &sysRootsErr) ||
		errors.As(err, &constraintErr) ||
		errors.As(err, &insecureAlg) ||
		errors.As(err, &tlsVerifyErr) ||
		errors.As(err, &tlsRecordErr) ||
		errors.As(err, &tlsAlertErr)
}

func isPermanentDecompressionError(err error) bool {
	var flateCorrupt flate.CorruptInputError
	return errors.Is(err, gzip.ErrHeader) ||
		errors.Is(err, gzip.ErrChecksum) ||
		errors.Is(err, zlib.ErrHeader) ||
		errors.Is(err, zlib.ErrChecksum) ||
		errors.Is(err, zlib.ErrDictionary) ||
		errors.As(err, &flateCorrupt)
}

func trimHTTPOWS(s string) string {
	start := 0
	for start < len(s) && (s[start] == ' ' || s[start] == '\t') {
		start++
	}
	end := len(s)
	for end > start && (s[end-1] == ' ' || s[end-1] == '\t') {
		end--
	}
	return s[start:end]
}

func isPrintableASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] > 0x7e {
			return false
		}
	}
	return true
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
	val := trimHTTPOWS(values[0])
	if val == "" {
		return "", -1, false
	}
	if len(val) > maxRetryAfterHintLen || !isPrintableASCII(val) || HasInvalidInputText(val) {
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
