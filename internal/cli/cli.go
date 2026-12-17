package cli

import (
	"context"
	"flag"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/AbrahamCete/ign-geodesia-cli/internal/geodesia"
)

const defaultCommandTimeout = 25 * time.Second

// App encapsulates CLI dependencies for testable execution.
type App struct {
	Version string
	Client  *geodesia.Client
	Stdin   io.Reader
	Stdout  io.Writer
	Stderr  io.Writer
	RunMCP  func(ctx context.Context, client *geodesia.Client, in io.Reader, out io.Writer) error
}

// Run executes the CLI command and returns a stable exit code (0/1/2/3).
func (a *App) Run(ctx context.Context, args []string) int {
	if a.Client == nil {
		a.Client = geodesia.NewClient()
	}
	if a.Version == "" {
		a.Version = "dev"
	}

	if len(args) == 0 {
		if err := writeUsageContext(ctx, a.Stdout); err != nil {
			return writeErrorContext(ctx, a.Stderr, false, err)
		}
		return ExitOK
	}

	cmd := args[0]
	rest := args[1:]

	switch cmd {
	case "-h", "--help":
		if len(rest) > 0 {
			return writeErrorContext(ctx, a.Stderr, EffectiveHumanFlag(rest), &geodesia.ValidationError{Message: fmt.Sprintf("unexpected argument %q for %s", rest[0], cmd)})
		}
		if err := writeUsageContext(ctx, a.Stdout); err != nil {
			return writeErrorContext(ctx, a.Stderr, false, err)
		}
		return ExitOK
	case "help":
		return a.runHelp(ctx, rest)
	case "version", "--version":
		return a.runVersion(ctx, rest)
	case "networks":
		return a.runNetworks(ctx, rest)
	case "stations":
		return a.runStations(ctx, rest)
	case "station":
		return a.runStation(ctx, rest)
	case "tide-gauges":
		return a.runTideGauges(ctx, rest)
	case "toponyms":
		return a.runToponyms(ctx, rest)
	case "toponyms-near":
		return a.runToponymsNear(ctx, rest)
	case "mcp":
		return a.runMCP(ctx, rest)
	default:
		return writeErrorContext(ctx, a.Stderr, EffectiveHumanFlag(args), &geodesia.ValidationError{Message: fmt.Sprintf("unknown command %q (run 'ign-geodesia help' for usage)", cmd)})
	}
}

func (a *App) runHelp(ctx context.Context, args []string) int {
	if len(args) == 0 {
		if err := writeUsageContext(ctx, a.Stdout); err != nil {
			return writeErrorContext(ctx, a.Stderr, false, err)
		}
		return ExitOK
	}
	if len(args) > 1 {
		return writeErrorContext(ctx, a.Stderr, EffectiveHumanFlag(args), &geodesia.ValidationError{Message: "help accepts at most one command name"})
	}
	if strings.HasPrefix(args[0], "-") {
		return writeErrorContext(ctx, a.Stderr, EffectiveHumanFlag(args), &geodesia.ValidationError{Message: fmt.Sprintf("unknown flag %q for help", args[0])})
	}
	text, ok := commandHelpText(args[0])
	if !ok {
		return writeErrorContext(ctx, a.Stderr, false, &geodesia.ValidationError{Message: fmt.Sprintf("unknown help topic %q", args[0])})
	}
	if err := writeBytesContext(ctx, a.Stdout, []byte(text)); err != nil {
		return writeErrorContext(ctx, a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runVersion(ctx context.Context, args []string) int {
	humanHint := EffectiveHumanFlag(args)
	fs := newFlagSet("version")
	var human bool
	fs.BoolVar(&human, "human", false, "human-readable output")
	pos, err := parseFlags(fs, args, map[string]bool{"--human": true, "-human": true}, nil, nil)
	if err != nil {
		return writeErrorContext(ctx, a.Stderr, humanHint, err)
	}
	if len(pos) > 0 {
		return writeErrorContext(ctx, a.Stderr, human, &geodesia.ValidationError{Message: fmt.Sprintf("unexpected argument %q", pos[0])})
	}
	if human {
		line := fmt.Sprintf("ign-geodesia-cli %s\n", sanitizeText(a.Version))
		if err := writeBytesContext(ctx, a.Stdout, []byte(line)); err != nil {
			return writeErrorContext(ctx, a.Stderr, true, err)
		}
		return ExitOK
	}
	if err := writeJSONContext(ctx, a.Stdout, map[string]string{"name": "ign-geodesia-cli", "version": a.Version}); err != nil {
		return writeErrorContext(ctx, a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runMCP(ctx context.Context, args []string) int {
	if len(args) > 0 {
		return writeErrorContext(ctx, a.Stderr, EffectiveHumanFlag(args), &geodesia.ValidationError{Message: fmt.Sprintf("mcp does not accept arguments (got %q)", args[0])})
	}
	if a.RunMCP == nil {
		return writeErrorContext(ctx, a.Stderr, false, fmt.Errorf("MCP server runner is not configured"))
	}
	if err := a.RunMCP(ctx, a.Client, a.Stdin, a.Stdout); err != nil {
		return writeErrorContext(ctx, a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runNetworks(ctx context.Context, args []string) int {
	humanHint := EffectiveHumanFlag(args)
	fs := newFlagSet("networks")
	var (
		human   bool
		timeout time.Duration
	)
	fs.BoolVar(&human, "human", false, "human-readable output")
	fs.DurationVar(&timeout, "timeout", defaultCommandTimeout, "request timeout")

	pos, err := parseFlags(fs, args,
		map[string]bool{"--human": true, "-human": true},
		map[string]bool{"--timeout": true, "-timeout": true},
		nil,
	)
	if err != nil {
		return writeErrorContext(ctx, a.Stderr, humanHint, err)
	}
	if timeout <= 0 {
		return writeErrorContext(ctx, a.Stderr, human, &geodesia.ValidationError{Message: "--timeout must be greater than 0"})
	}
	if len(pos) > 0 {
		return writeErrorContext(ctx, a.Stderr, human, &geodesia.ValidationError{Message: fmt.Sprintf("networks does not accept positional arguments (got %q)", pos[0])})
	}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	res, err := a.Client.Networks(reqCtx)
	if err != nil {
		return writeErrorContext(ctx, a.Stderr, human, err)
	}
	if human {
		if err := renderNetworksHumanContext(ctx, a.Stdout, res); err != nil {
			return writeErrorContext(ctx, a.Stderr, true, err)
		}
		return ExitOK
	}
	if err := writeJSONContext(ctx, a.Stdout, res); err != nil {
		return writeErrorContext(ctx, a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runStations(ctx context.Context, args []string) int {
	humanHint := EffectiveHumanFlag(args)
	fs := newFlagSet("stations")
	var (
		networkStr   string
		bboxStr      string
		latStr       string
		lonStr       string
		radiusKMStr  string
		provinceStr  string
		limitStr     string
		offsetStr    string
		skipGeometry bool
		human        bool
		timeout      time.Duration
	)
	fs.StringVar(&networkStr, "network", geodesia.CollectionERGNSS, "geodetic network collection")
	fs.StringVar(&bboxStr, "bbox", "", "CRS84 bounding box minLon,minLat,maxLon,maxLat")
	fs.StringVar(&latStr, "lat", "", "latitude in WGS84 degrees (Spain: 26.0..45.5)")
	fs.StringVar(&lonStr, "lon", "", "longitude in WGS84 degrees (Spain: -20.0..6.0)")
	fs.StringVar(&radiusKMStr, "radius-km", "", "search radius in km around lat/lon (0.1..250, default 25; 100 for red_mareografos; latitude-bounded by 5.0° bbox span)")
	fs.StringVar(&provinceStr, "province", "", "client-side province name filter (accent-insensitive)")
	fs.StringVar(&limitStr, "limit", "", "maximum features to return (1..200, default 50; 20 for red_mareografos)")
	fs.StringVar(&offsetStr, "offset", "", "pagination offset (0..100000)")
	fs.BoolVar(&skipGeometry, "skip-geometry", false, "pass skipGeometry=true upstream (falls back to untransformed native property coordinates)")
	fs.BoolVar(&human, "human", false, "human-readable output")
	fs.DurationVar(&timeout, "timeout", defaultCommandTimeout, "request timeout")

	boolFlags := map[string]bool{
		"--human": true, "-human": true,
		"--skip-geometry": true, "-skip-geometry": true,
	}
	valFlags := map[string]bool{
		"--network": true, "-network": true,
		"--bbox": true, "-bbox": true,
		"--lat": true, "-lat": true,
		"--lon": true, "-lon": true,
		"--radius-km": true, "-radius-km": true,
		"--province": true, "-province": true,
		"--limit": true, "-limit": true,
		"--offset": true, "-offset": true,
		"--timeout": true, "-timeout": true,
	}
	signedFlags := map[string]bool{
		"--bbox": true, "-bbox": true,
		"--lat": true, "-lat": true,
		"--lon": true, "-lon": true,
	}

	pos, err := parseFlags(fs, args, boolFlags, valFlags, signedFlags)
	if err != nil {
		return writeErrorContext(ctx, a.Stderr, humanHint, err)
	}
	if timeout <= 0 {
		return writeErrorContext(ctx, a.Stderr, human, &geodesia.ValidationError{Message: "--timeout must be greater than 0"})
	}
	if len(pos) > 0 {
		return writeErrorContext(ctx, a.Stderr, human, &geodesia.ValidationError{Message: fmt.Sprintf("stations does not accept positional arguments (got %q)", pos[0])})
	}

	q, err := buildStationQuery(networkStr, "", bboxStr, latStr, lonStr, radiusKMStr, provinceStr, limitStr, offsetStr, skipGeometry)
	if err != nil {
		return writeErrorContext(ctx, a.Stderr, human, err)
	}
	if _, _, _, _, _, err := geodesia.ValidateStationQuery(q, false); err != nil {
		return writeErrorContext(ctx, a.Stderr, human, err)
	}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	res, err := a.Client.Stations(reqCtx, q, false)
	if err != nil {
		return writeErrorContext(ctx, a.Stderr, human, err)
	}
	if human {
		if err := renderStationsHumanContext(ctx, a.Stdout, res); err != nil {
			return writeErrorContext(ctx, a.Stderr, true, err)
		}
		return ExitOK
	}
	if err := writeJSONContext(ctx, a.Stdout, res); err != nil {
		return writeErrorContext(ctx, a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runStation(ctx context.Context, args []string) int {
	humanHint := EffectiveHumanFlag(args)
	fs := newFlagSet("station")
	var (
		networkStr   string
		idStr        string
		skipGeometry bool
		human        bool
		timeout      time.Duration
	)
	fs.StringVar(&networkStr, "network", geodesia.CollectionERGNSS, "geodetic network collection (default red_ergnss)")
	fs.StringVar(&idStr, "id", "", "exact station/vertex/benchmark/tide-gauge ID")
	fs.BoolVar(&skipGeometry, "skip-geometry", false, "pass skipGeometry=true upstream")
	fs.BoolVar(&human, "human", false, "human-readable output")
	fs.DurationVar(&timeout, "timeout", defaultCommandTimeout, "request timeout")

	boolFlags := map[string]bool{
		"--human": true, "-human": true,
		"--skip-geometry": true, "-skip-geometry": true,
	}
	valFlags := map[string]bool{
		"--network": true, "-network": true,
		"--id": true, "-id": true,
		"--timeout": true, "-timeout": true,
	}

	pos, err := parseFlags(fs, args, boolFlags, valFlags, nil)
	if err != nil {
		return writeErrorContext(ctx, a.Stderr, humanHint, err)
	}
	if timeout <= 0 {
		return writeErrorContext(ctx, a.Stderr, human, &geodesia.ValidationError{Message: "--timeout must be greater than 0"})
	}
	if len(pos) > 0 {
		return writeErrorContext(ctx, a.Stderr, human, &geodesia.ValidationError{Message: fmt.Sprintf("station does not accept positional arguments (got %q; pass --id)", pos[0])})
	}
	if _, err := geodesia.ValidateGeodeticNetwork(networkStr, false); err != nil {
		return writeErrorContext(ctx, a.Stderr, human, err)
	}
	if _, err := geodesia.ValidateStationID(idStr); err != nil {
		return writeErrorContext(ctx, a.Stderr, human, err)
	}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	res, err := a.Client.Station(reqCtx, networkStr, idStr, skipGeometry, false)
	if err != nil {
		return writeErrorContext(ctx, a.Stderr, human, err)
	}
	if human {
		if err := renderStationDetailHumanContext(ctx, a.Stdout, res); err != nil {
			return writeErrorContext(ctx, a.Stderr, true, err)
		}
		return ExitOK
	}
	if err := writeJSONContext(ctx, a.Stdout, res); err != nil {
		return writeErrorContext(ctx, a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runTideGauges(ctx context.Context, args []string) int {
	humanHint := EffectiveHumanFlag(args)
	fs := newFlagSet("tide-gauges")
	var (
		idStr        string
		bboxStr      string
		latStr       string
		lonStr       string
		radiusKMStr  string
		limitStr     string
		offsetStr    string
		skipGeometry bool
		human        bool
		timeout      time.Duration
	)
	fs.StringVar(&idStr, "id", "", "exact IGN tide gauge ID (e.g. ACOR1)")
	fs.StringVar(&bboxStr, "bbox", "", "CRS84 bounding box minLon,minLat,maxLon,maxLat")
	fs.StringVar(&latStr, "lat", "", "latitude in WGS84 degrees (Spain: 26.0..45.5)")
	fs.StringVar(&lonStr, "lon", "", "longitude in WGS84 degrees (Spain: -20.0..6.0)")
	fs.StringVar(&radiusKMStr, "radius-km", "", "search radius in km around lat/lon (0.1..250, default 100)")
	fs.StringVar(&limitStr, "limit", "", "maximum tide gauges to return (1..200, default 20)")
	fs.StringVar(&offsetStr, "offset", "", "pagination offset (0..100000)")
	fs.BoolVar(&skipGeometry, "skip-geometry", false, "pass skipGeometry=true upstream")
	fs.BoolVar(&human, "human", false, "human-readable output")
	fs.DurationVar(&timeout, "timeout", defaultCommandTimeout, "request timeout")

	boolFlags := map[string]bool{
		"--human": true, "-human": true,
		"--skip-geometry": true, "-skip-geometry": true,
	}
	valFlags := map[string]bool{
		"--id": true, "-id": true,
		"--bbox": true, "-bbox": true,
		"--lat": true, "-lat": true,
		"--lon": true, "-lon": true,
		"--radius-km": true, "-radius-km": true,
		"--limit": true, "-limit": true,
		"--offset": true, "-offset": true,
		"--timeout": true, "-timeout": true,
	}
	signedFlags := map[string]bool{
		"--bbox": true, "-bbox": true,
		"--lat": true, "-lat": true,
		"--lon": true, "-lon": true,
	}

	pos, err := parseFlags(fs, args, boolFlags, valFlags, signedFlags)
	if err != nil {
		return writeErrorContext(ctx, a.Stderr, humanHint, err)
	}
	if timeout <= 0 {
		return writeErrorContext(ctx, a.Stderr, human, &geodesia.ValidationError{Message: "--timeout must be greater than 0"})
	}
	if len(pos) > 0 {
		return writeErrorContext(ctx, a.Stderr, human, &geodesia.ValidationError{Message: fmt.Sprintf("tide-gauges does not accept positional arguments (got %q)", pos[0])})
	}

	sq, err := buildStationQuery(geodesia.CollectionMareografos, idStr, bboxStr, latStr, lonStr, radiusKMStr, "", limitStr, offsetStr, skipGeometry)
	if err != nil {
		return writeErrorContext(ctx, a.Stderr, human, err)
	}
	if _, _, _, _, _, err := geodesia.ValidateStationQuery(sq, true); err != nil {
		return writeErrorContext(ctx, a.Stderr, human, err)
	}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	res, err := a.Client.TideGauges(reqCtx, geodesia.TideGaugeQuery{
		ID:           sq.ID,
		HasID:        sq.HasID,
		BBox:         sq.BBox,
		Lat:          sq.Lat,
		Lon:          sq.Lon,
		RadiusKM:     sq.RadiusKM,
		Limit:        sq.Limit,
		Offset:       sq.Offset,
		HasOffset:    sq.HasOffset,
		SkipGeometry: sq.SkipGeometry,
	})
	if err != nil {
		return writeErrorContext(ctx, a.Stderr, human, err)
	}
	if human {
		if err := renderStationsHumanContext(ctx, a.Stdout, res); err != nil {
			return writeErrorContext(ctx, a.Stderr, true, err)
		}
		return ExitOK
	}
	if err := writeJSONContext(ctx, a.Stdout, res); err != nil {
		return writeErrorContext(ctx, a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runToponyms(ctx context.Context, args []string) int {
	humanHint := EffectiveHumanFlag(args)
	fs := newFlagSet("toponyms")
	var (
		queryStr    string
		provinceStr string
		pageStr     string
		limitStr    string
		human       bool
		timeout     time.Duration
	)
	fs.StringVar(&queryStr, "query", "", "place-name text query (NGBE viewer search)")
	fs.StringVar(&provinceStr, "province", "", "optional client-side province filter (accent-insensitive)")
	fs.StringVar(&pageStr, "page", "", "NGBE result page (1..1000, default 1)")
	fs.StringVar(&limitStr, "limit", "", "maximum results to return from page (1..200, default 20)")
	fs.BoolVar(&human, "human", false, "human-readable output")
	fs.DurationVar(&timeout, "timeout", defaultCommandTimeout, "request timeout")

	boolFlags := map[string]bool{"--human": true, "-human": true}
	valFlags := map[string]bool{
		"--query": true, "-query": true,
		"--province": true, "-province": true,
		"--page": true, "-page": true,
		"--limit": true, "-limit": true,
		"--timeout": true, "-timeout": true,
	}

	pos, err := parseFlags(fs, args, boolFlags, valFlags, nil)
	if err != nil {
		return writeErrorContext(ctx, a.Stderr, humanHint, err)
	}
	if timeout <= 0 {
		return writeErrorContext(ctx, a.Stderr, human, &geodesia.ValidationError{Message: "--timeout must be greater than 0"})
	}
	if len(pos) > 0 {
		return writeErrorContext(ctx, a.Stderr, human, &geodesia.ValidationError{Message: fmt.Sprintf("toponyms does not accept positional arguments (got %q; pass --query)", pos[0])})
	}

	q := geodesia.ToponymSearchQuery{
		Query:       queryStr,
		Province:    provinceStr,
		HasProvince: provinceStr != "",
	}
	if pageStr != "" {
		v, err := parseStrictBase10Int(pageStr, "page")
		if err != nil {
			return writeErrorContext(ctx, a.Stderr, human, err)
		}
		if v < geodesia.MinPage || v > geodesia.MaxPage {
			return writeErrorContext(ctx, a.Stderr, human, &geodesia.ValidationError{Message: fmt.Sprintf("invalid --page %d: must be between %d and %d", v, geodesia.MinPage, geodesia.MaxPage)})
		}
		q.Page = v
	}
	if limitStr != "" {
		v, err := parseStrictBase10Int(limitStr, "limit")
		if err != nil {
			return writeErrorContext(ctx, a.Stderr, human, err)
		}
		if v < geodesia.MinLimit || v > geodesia.MaxLimit {
			return writeErrorContext(ctx, a.Stderr, human, &geodesia.ValidationError{Message: fmt.Sprintf("invalid --limit %d: must be between %d and %d", v, geodesia.MinLimit, geodesia.MaxLimit)})
		}
		q.Limit = v
	}
	if _, _, _, _, _, _, err := geodesia.ValidateToponymSearchQuery(q); err != nil {
		return writeErrorContext(ctx, a.Stderr, human, err)
	}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	res, err := a.Client.SearchToponyms(reqCtx, q)
	if err != nil {
		return writeErrorContext(ctx, a.Stderr, human, err)
	}
	if human {
		if err := renderToponymSearchHumanContext(ctx, a.Stdout, res); err != nil {
			return writeErrorContext(ctx, a.Stderr, true, err)
		}
		return ExitOK
	}
	if err := writeJSONContext(ctx, a.Stdout, res); err != nil {
		return writeErrorContext(ctx, a.Stderr, false, err)
	}
	return ExitOK
}

func (a *App) runToponymsNear(ctx context.Context, args []string) int {
	humanHint := EffectiveHumanFlag(args)
	fs := newFlagSet("toponyms-near")
	var (
		bboxStr   string
		latStr    string
		lonStr    string
		radiusStr string
		limitStr  string
		offsetStr string
		human     bool
		timeout   time.Duration
	)
	fs.StringVar(&bboxStr, "bbox", "", "CRS84 bounding box minLon,minLat,maxLon,maxLat (max 0.5° x 0.5°)")
	fs.StringVar(&latStr, "lat", "", "latitude in WGS84 degrees (Spain: 26.0..45.5)")
	fs.StringVar(&lonStr, "lon", "", "longitude in WGS84 degrees (Spain: -20.0..6.0)")
	fs.StringVar(&radiusStr, "radius-m", "", "search radius in meters around lat/lon (10..25000, default 1000)")
	fs.StringVar(&limitStr, "limit", "", "maximum toponyms to return (1..200, default 20)")
	fs.StringVar(&offsetStr, "offset", "", "pagination offset (0..100000)")
	fs.BoolVar(&human, "human", false, "human-readable output")
	fs.DurationVar(&timeout, "timeout", defaultCommandTimeout, "request timeout")

	boolFlags := map[string]bool{"--human": true, "-human": true}
	valFlags := map[string]bool{
		"--bbox": true, "-bbox": true,
		"--lat": true, "-lat": true,
		"--lon": true, "-lon": true,
		"--radius-m": true, "-radius-m": true,
		"--limit": true, "-limit": true,
		"--offset": true, "-offset": true,
		"--timeout": true, "-timeout": true,
	}
	signedFlags := map[string]bool{
		"--bbox": true, "-bbox": true,
		"--lat": true, "-lat": true,
		"--lon": true, "-lon": true,
	}

	pos, err := parseFlags(fs, args, boolFlags, valFlags, signedFlags)
	if err != nil {
		return writeErrorContext(ctx, a.Stderr, humanHint, err)
	}
	if timeout <= 0 {
		return writeErrorContext(ctx, a.Stderr, human, &geodesia.ValidationError{Message: "--timeout must be greater than 0"})
	}
	if len(pos) > 0 {
		return writeErrorContext(ctx, a.Stderr, human, &geodesia.ValidationError{Message: fmt.Sprintf("toponyms-near does not accept positional arguments (got %q)", pos[0])})
	}

	var q geodesia.NearbyToponymsQuery
	if bboxStr != "" {
		b, err := geodesia.ParseBBoxString(bboxStr, geodesia.MaxToponymBBoxSpanDeg)
		if err != nil {
			return writeErrorContext(ctx, a.Stderr, human, err)
		}
		q.BBox = &b
	}
	if latStr != "" && lonStr != "" {
		lat, lon, err := parseStrictSpainCoords(latStr, lonStr)
		if err != nil {
			return writeErrorContext(ctx, a.Stderr, human, err)
		}
		q.Lat = &lat
		q.Lon = &lon
	} else {
		if latStr != "" {
			v, err := parseStrictDecimal(latStr, "lat")
			if err != nil {
				return writeErrorContext(ctx, a.Stderr, human, err)
			}
			q.Lat = &v
		}
		if lonStr != "" {
			v, err := parseStrictDecimal(lonStr, "lon")
			if err != nil {
				return writeErrorContext(ctx, a.Stderr, human, err)
			}
			q.Lon = &v
		}
	}
	if radiusStr != "" {
		v, err := parseStrictToponymRadiusM(radiusStr)
		if err != nil {
			return writeErrorContext(ctx, a.Stderr, human, err)
		}
		q.RadiusM = &v
	}
	if limitStr != "" {
		v, err := parseStrictBase10Int(limitStr, "limit")
		if err != nil {
			return writeErrorContext(ctx, a.Stderr, human, err)
		}
		if v < geodesia.MinLimit || v > geodesia.MaxLimit {
			return writeErrorContext(ctx, a.Stderr, human, &geodesia.ValidationError{Message: fmt.Sprintf("invalid --limit %d: must be between %d and %d", v, geodesia.MinLimit, geodesia.MaxLimit)})
		}
		q.Limit = v
	}
	if offsetStr != "" {
		v, err := parseStrictBase10Int(offsetStr, "offset")
		if err != nil {
			return writeErrorContext(ctx, a.Stderr, human, err)
		}
		q.Offset = v
	}
	if _, _, _, _, err := geodesia.ValidateNearbyToponymsQuery(q); err != nil {
		return writeErrorContext(ctx, a.Stderr, human, err)
	}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	res, err := a.Client.NearbyToponyms(reqCtx, q)
	if err != nil {
		return writeErrorContext(ctx, a.Stderr, human, err)
	}
	if human {
		if err := renderNearbyToponymsHumanContext(ctx, a.Stdout, res); err != nil {
			return writeErrorContext(ctx, a.Stderr, true, err)
		}
		return ExitOK
	}
	if err := writeJSONContext(ctx, a.Stdout, res); err != nil {
		return writeErrorContext(ctx, a.Stderr, false, err)
	}
	return ExitOK
}

func buildStationQuery(networkStr, idStr, bboxStr, latStr, lonStr, radiusKMStr, provinceStr, limitStr, offsetStr string, skipGeometry bool) (geodesia.StationQuery, error) {
	q := geodesia.StationQuery{
		Network:      networkStr,
		ID:           idStr,
		HasID:        idStr != "",
		Province:     provinceStr,
		HasProvince:  provinceStr != "",
		HasOffset:    offsetStr != "",
		SkipGeometry: skipGeometry,
	}
	if bboxStr != "" {
		b, err := geodesia.ParseBBoxString(bboxStr, geodesia.MaxStationBBoxSpanDeg)
		if err != nil {
			return q, err
		}
		q.BBox = &b
	}
	if latStr != "" && lonStr != "" {
		lat, lon, err := parseStrictSpainCoords(latStr, lonStr)
		if err != nil {
			return q, err
		}
		q.Lat = &lat
		q.Lon = &lon
	} else {
		if latStr != "" {
			v, err := parseStrictDecimal(latStr, "lat")
			if err != nil {
				return q, err
			}
			q.Lat = &v
		}
		if lonStr != "" {
			v, err := parseStrictDecimal(lonStr, "lon")
			if err != nil {
				return q, err
			}
			q.Lon = &v
		}
	}
	if radiusKMStr != "" {
		v, err := parseStrictStationRadiusKM(radiusKMStr)
		if err != nil {
			return q, err
		}
		q.RadiusKM = &v
	}
	if limitStr != "" {
		v, err := parseStrictBase10Int(limitStr, "limit")
		if err != nil {
			return q, err
		}
		if v < geodesia.MinLimit || v > geodesia.MaxLimit {
			return q, &geodesia.ValidationError{Message: fmt.Sprintf("invalid --limit %d: must be between %d and %d", v, geodesia.MinLimit, geodesia.MaxLimit)}
		}
		q.Limit = v
	}
	if offsetStr != "" {
		v, err := parseStrictBase10Int(offsetStr, "offset")
		if err != nil {
			return q, err
		}
		q.Offset = v
	}
	return q, nil
}

func newFlagSet(name string) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	return fs
}

func parseStrictBase10Int(raw, flagName string) (int, error) {
	v, err := parseStrictBase10Int64(raw, flagName)
	if err != nil {
		return 0, err
	}
	if v < -2147483648 || v > 2147483647 {
		return 0, &geodesia.ValidationError{Message: fmt.Sprintf("invalid --%s %q: integer out of range", flagName, raw)}
	}
	return int(v), nil
}

func parseStrictBase10Int64(raw, flagName string) (int64, error) {
	if geodesia.HasInvalidInputText(raw) {
		return 0, &geodesia.ValidationError{Message: fmt.Sprintf("invalid --%s: contains invalid UTF-8 or control characters", flagName)}
	}
	if raw == "" {
		return 0, &geodesia.ValidationError{Message: fmt.Sprintf("--%s must not be empty", flagName)}
	}
	start := 0
	if raw[0] == '-' {
		start = 1
		if len(raw) == 1 {
			return 0, &geodesia.ValidationError{Message: fmt.Sprintf("invalid --%s %q: expected base-10 integer", flagName, raw)}
		}
	}
	digits := raw[start:]
	if len(digits) > 1 && digits[0] == '0' {
		return 0, &geodesia.ValidationError{Message: fmt.Sprintf("invalid --%s %q: leading zeros are not allowed (base-10 integer expected)", flagName, raw)}
	}
	for i := 0; i < len(digits); i++ {
		if digits[i] < '0' || digits[i] > '9' {
			return 0, &geodesia.ValidationError{Message: fmt.Sprintf("invalid --%s %q: expected base-10 integer", flagName, raw)}
		}
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, &geodesia.ValidationError{Message: fmt.Sprintf("invalid --%s %q: integer out of range", flagName, raw)}
	}
	return v, nil
}

func parseStrictDecimal(raw, flagName string) (float64, error) {
	if geodesia.HasInvalidInputText(raw) {
		return 0, &geodesia.ValidationError{Message: fmt.Sprintf("invalid --%s: contains invalid UTF-8 or control characters", flagName)}
	}
	v, err := geodesia.ParseExactJSONFloat64([]byte(strings.TrimSpace(raw)))
	if err != nil {
		return 0, &geodesia.ValidationError{Message: fmt.Sprintf("invalid --%s %q: %s", flagName, raw, err.Error())}
	}
	return v, nil
}

func parseStrictSpainCoords(latRaw, lonRaw string) (float64, float64, error) {
	if geodesia.HasInvalidInputText(latRaw) {
		return 0, 0, &geodesia.ValidationError{Message: "invalid --lat: contains invalid UTF-8 or control characters"}
	}
	if geodesia.HasInvalidInputText(lonRaw) {
		return 0, 0, &geodesia.ValidationError{Message: "invalid --lon: contains invalid UTF-8 or control characters"}
	}
	return geodesia.ValidateSpainCoordDecimals([]byte(strings.TrimSpace(latRaw)), []byte(strings.TrimSpace(lonRaw)))
}

func parseStrictStationRadiusKM(raw string) (float64, error) {
	if geodesia.HasInvalidInputText(raw) {
		return 0, &geodesia.ValidationError{Message: "invalid --radius-km: contains invalid UTF-8 or control characters"}
	}
	return geodesia.ValidateStationRadiusKMDecimal([]byte(strings.TrimSpace(raw)))
}

func parseStrictToponymRadiusM(raw string) (float64, error) {
	if geodesia.HasInvalidInputText(raw) {
		return 0, &geodesia.ValidationError{Message: "invalid --radius-m: contains invalid UTF-8 or control characters"}
	}
	return geodesia.ValidateToponymRadiusMDecimal([]byte(strings.TrimSpace(raw)))
}

// EffectiveHumanFlag mirrors Go's flag bool parsing (strconv.ParseBool, respecting "--")
// so parse-error and early-env-error formatting match success formatting identically.
func EffectiveHumanFlag(args []string) bool {
	human := false
	for _, tok := range args {
		if tok == "--" {
			break
		}
		if tok == "--human" || tok == "-human" {
			human = true
			continue
		}
		if strings.HasPrefix(tok, "--human=") || strings.HasPrefix(tok, "-human=") {
			idx := strings.IndexByte(tok, '=')
			if v, err := strconv.ParseBool(tok[idx+1:]); err == nil {
				human = v
			}
		}
	}
	return human
}

func canonicalFlagName(tok string) string {
	return "--" + strings.TrimLeft(tok, "-")
}

func isNegativeNumericToken(s string) bool {
	return len(s) >= 2 && s[0] == '-' && s[1] >= '0' && s[1] <= '9'
}

func parseFlags(fs *flag.FlagSet, args []string, boolFlags, valFlags, signedValFlags map[string]bool) ([]string, error) {
	var flagArgs []string
	var posArgs []string
	seen := make(map[string]bool)

	for i := 0; i < len(args); i++ {
		tok := args[i]
		if tok == "--" {
			posArgs = append(posArgs, args[i+1:]...)
			break
		}
		if !strings.HasPrefix(tok, "-") || tok == "-" {
			posArgs = append(posArgs, tok)
			continue
		}
		if tok == "-h" || tok == "--help" {
			return nil, &geodesia.ValidationError{Message: fmt.Sprintf("run 'ign-geodesia help %s' for command usage", fs.Name())}
		}
		if eq := strings.IndexByte(tok, '='); eq >= 0 {
			name := tok[:eq]
			val := tok[eq+1:]
			if valFlags[name] {
				canon := canonicalFlagName(name)
				if seen[canon] {
					return nil, &geodesia.ValidationError{Message: fmt.Sprintf("duplicate flag %s", canon)}
				}
				seen[canon] = true
				if !utf8.ValidString(val) || geodesia.HasInvalidInputText(val) {
					return nil, &geodesia.ValidationError{Message: fmt.Sprintf("%s contains invalid UTF-8 or control characters", canon)}
				}
				if strings.TrimSpace(val) == "" {
					return nil, &geodesia.ValidationError{Message: fmt.Sprintf("%s must not be empty", canon)}
				}
				flagArgs = append(flagArgs, tok)
				continue
			}
			if boolFlags[name] {
				canon := canonicalFlagName(name)
				if seen[canon] {
					return nil, &geodesia.ValidationError{Message: fmt.Sprintf("duplicate flag %s", canon)}
				}
				seen[canon] = true
				flagArgs = append(flagArgs, tok)
				continue
			}
			return nil, &geodesia.ValidationError{Message: fmt.Sprintf("unknown flag %q", name)}
		}
		if boolFlags[tok] {
			canon := canonicalFlagName(tok)
			if seen[canon] {
				return nil, &geodesia.ValidationError{Message: fmt.Sprintf("duplicate flag %s", canon)}
			}
			seen[canon] = true
			flagArgs = append(flagArgs, tok)
			continue
		}
		if valFlags[tok] {
			canon := canonicalFlagName(tok)
			if seen[canon] {
				return nil, &geodesia.ValidationError{Message: fmt.Sprintf("duplicate flag %s", canon)}
			}
			seen[canon] = true
			if i+1 >= len(args) {
				return nil, &geodesia.ValidationError{Message: fmt.Sprintf("flag %s requires a value", tok)}
			}
			next := args[i+1]
			allowNeg := signedValFlags != nil && signedValFlags[tok] && isNegativeNumericToken(next)
			if !allowNeg && (next == "--" || (strings.HasPrefix(next, "-") && next != "-")) {
				return nil, &geodesia.ValidationError{Message: fmt.Sprintf("flag %s requires a value (got option %q; pass %s=%s for a literal leading dash)", tok, next, tok, next)}
			}
			if !utf8.ValidString(next) || geodesia.HasInvalidInputText(next) {
				return nil, &geodesia.ValidationError{Message: fmt.Sprintf("%s contains invalid UTF-8 or control characters", canon)}
			}
			if strings.TrimSpace(next) == "" {
				return nil, &geodesia.ValidationError{Message: fmt.Sprintf("%s must not be empty", canon)}
			}
			flagArgs = append(flagArgs, tok+"="+next)
			i++
			continue
		}
		return nil, &geodesia.ValidationError{Message: fmt.Sprintf("unknown flag %q", tok)}
	}

	if err := fs.Parse(flagArgs); err != nil {
		return nil, &geodesia.ValidationError{Message: err.Error()}
	}
	posArgs = append(posArgs, fs.Args()...)
	return posArgs, nil
}

func writeUsageContext(ctx context.Context, w io.Writer) error {
	const usage = `ign-geodesia — Spain IGN Geodetic Networks & NGBE Toponyms CLI & read-only stdio MCP server

Usage:
  ign-geodesia <command> [flags]

Commands:
  networks                        List supported IGN geodetic & NGBE collections (excludes administrativeunit/administrativeboundary/nuc)
  stations                        Query geodetic network stations (red_ergnss, red_regente, red_roi, red_nap, red_mareografos)
  station                         Look up one geodetic station/vertex/benchmark/tide-gauge by exact --id
  tide-gauges                     List or look up IGN tide gauges (red_mareografos)
  toponyms                        Text search NGBE place names via official IGN NGBE viewer endpoint (visualizadores.ign.es/api/NGBE)
  toponyms-near                   Spatial search of NGBE place names (namedplace) by --lat/--lon/--radius-m or --bbox
  mcp                             Run read-only JSON-RPC 2.0 MCP server over stdio
  version                         Print CLI version
  help [command]                  Show general or per-command help (plain text)

Common flags:
  --human                         Terminal-safe human output (default: JSON for data commands and version; help is text, mcp is JSON-RPC stdio)
  --timeout <duration>            Request timeout (default: 25s)

Exit codes:
  0  Success
  1  Upstream, network, rate-limit (403/429), malformed response, or stdout write error
  2  Invalid arguments, coordinates outside Spain, excessive bbox/radius, or invalid base URL env override
  3  Requested station or resource not found
`
	return writeBytesContext(ctx, w, []byte(usage))
}

func commandHelpText(cmd string) (string, bool) {
	switch cmd {
	case "networks":
		return "Usage: ign-geodesia networks [--human] [--timeout 25s]\n" +
			"List supported IGN Spain OGC API Features collections (red_ergnss, red_regente, red_roi, red_nap, red_mareografos, namedplace; CC-BY 4.0).\n" +
			"Strictly excludes administrativeunit, administrativeboundary, and nuc to avoid overlap with administrative CLIs.\n", true
	case "stations":
		return "Usage: ign-geodesia stations [--network red_ergnss|red_regente|red_roi|red_nap|red_mareografos]\n" +
			"       [--bbox <minLon,minLat,maxLon,maxLat> | --lat <deg> --lon <deg> [--radius-km 25]]\n" +
			"       [--province <name>] [--limit 50] [--offset 0] [--skip-geometry] [--human] [--timeout 25s]\n" +
			"Query geodetic stations/vertices/benchmarks. OGC limit is capped at 1..200 (IGN truncates/times out at >= 1000).\n" +
			"Defaults: limit=50, radius-km=25 (for red_mareografos: limit=20, radius-km=100).\n" +
			"Spatial guards: Spain/FIR bounds lat [26.0, 45.5], lon [-20.0, 6.0]; radius 0.1..250 km; max bbox span 5.0° x 5.0°.\n" +
			"Effective maximum radius depends on latitude (due to the 5.0° longitude span ceiling), and envelopes clip at Spain/FIR edges.\n" +
			"Point+radius mode computes spherical Haversine distances (R=6,371,008.8 m) over bounded candidate pages before slicing --limit.\n" +
			"Note: national red_ergnss listings also include Azores RAEGE stations.\n", true
	case "station":
		return "Usage: ign-geodesia station --id <id> [--network red_ergnss|red_regente|red_roi|red_nap|red_mareografos]\n" +
			"       [--skip-geometry] [--human] [--timeout 25s]\n" +
			"Look up one geodetic station/vertex/benchmark/tide-gauge via GET /collections/<network>/items/<id>?f=json.\n", true
	case "tide-gauges":
		return "Usage: ign-geodesia tide-gauges [--id <id> | --bbox <minLon,minLat,maxLon,maxLat> | --lat <deg> --lon <deg> [--radius-km 100]]\n" +
			"       [--limit 20] [--offset 0] [--skip-geometry] [--human] [--timeout 25s]\n" +
			"List or look up IGN tide gauges from the red_mareografos collection.\n" +
			"Effective maximum radius depends on latitude (max bbox span 5.0° x 5.0°), and envelopes clip at Spain/FIR edges.\n", true
	case "toponyms":
		return "Usage: ign-geodesia toponyms --query <text> [--province <name>] [--page 1] [--limit 20] [--human] [--timeout 25s]\n" +
			"Search NGBE geographic place names by text using the official IGN NGBE viewer endpoint (POST https://visualizadores.ign.es/api/NGBE).\n" +
			"Logical --page and --limit paginate continuously across 800-row upstream viewer pages without skipping rows.\n" +
			"Search text is strictly validated and escaped into a fixed literal match template (raw SQL predicates are never accepted).\n", true
	case "toponyms-near":
		return "Usage: ign-geodesia toponyms-near (--lat <deg> --lon <deg> [--radius-m 1000] | --bbox <minLon,minLat,maxLon,maxLat>)\n" +
			"       [--limit 20] [--offset 0] [--human] [--timeout 25s]\n" +
			"Spatially query NGBE place names (namedplace) via OGC API Features. Point+radius mode gathers bounded candidates, computes spherical Haversine distances (R=6,371,008.8 m), and sorts ascending before slicing --limit.\n" +
			"Spatial guards: Spain/FIR bounds lat [26.0, 45.5], lon [-20.0, 6.0]; radius 10..25000 m; max bbox span 0.5° x 0.5°.\n" +
			"Effective maximum radius depends on latitude (due to the 0.5° longitude span ceiling), and envelopes clip at Spain/FIR edges.\n", true
	case "mcp":
		return "Usage: ign-geodesia mcp\nRun the strictly read-only JSON-RPC 2.0 MCP server over stdin/stdout.\n", true
	case "version":
		return "Usage: ign-geodesia version [--human]\nPrint the CLI version (JSON by default, plain text with --human).\n", true
	case "help":
		return "Usage: ign-geodesia help [command]\nShow general usage or detailed help for one command (networks, stations, station, tide-gauges, toponyms, toponyms-near, mcp, version, help).\n", true
	default:
		return "", false
	}
}
