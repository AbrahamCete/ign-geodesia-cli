# ign-geodesia-cli

Standalone, zero-dependency Go CLI and strictly read-only stdio MCP server for Spain's **Instituto Geográfico Nacional (IGN)** Geodetic Networks and **Nomenclátor Geográfico Básico de España (NGBE)** geographic place names.

## Upstream Data Sources & Scope

- **OGC API Features (Geodetic Networks & Spatial Toponyms)**: `https://api-features.ign.es` (**CC-BY 4.0 ign.es**).
  - Strictly scoped to **6 supported collections**:
    - `red_ergnss` — Permanent GNSS Reference Station Network (ERGNSS; ~125 stations nationally, including Azores RAEGE stations).
    - `red_regente` — REGENTE Geodetic Network (~1,115 vertices).
    - `red_roi` — Lower-Order Geodetic Network (ROI; ~9,994 vertices).
    - `red_nap` — High-Precision Leveling Network (REDNAP; ~30,334 benchmarks).
    - `red_mareografos` — IGN Tide Gauge Network (~10 stations).
    - `namedplace` — NGBE Geographic Place Names (~1.19M toponyms, queried spatially via `bbox`).
  - **Intentionally excluded collections**: `administrativeunit`, `administrativeboundary`, `nuc` (as well as `opob` and `sin_toponimo`) are strictly excluded from listings and queries to avoid overlap with Spanish municipal/INE/CartoCiudad CLIs.
- **Official NGBE Viewer Text Search**: `POST https://visualizadores.ign.es/api/NGBE` (**CC-BY 4.0 ign.es**).
  - `api-features.ign.es` ignores `q=` text-search parameters on `namedplace`. To support text search across the 1.19M NGBE place names without scraping HTML, `toponyms` and `ign_search_toponyms` query the official IGN NGBE viewer JSON search endpoint using a strictly allowlisted character validator and SQL literal escaping (`'` doubled inside a fixed `position(LOWER(...) in LOWER(identificador_geografico)) > 0` template; arbitrary SQL predicates are never accepted).
- **License & Attribution**: Data published by Instituto Geográfico Nacional (IGN España) under [CC-BY 4.0 ign.es](https://www.ign.es/resources/licencia/Condiciones_licenciaUso_IGN.pdf).

## Known Upstream Limits & Honest Normalization

- **OGC page cap (`1..200`) & completeness**: `api-features.ign.es` truncates or times out when `limit >= 1000`. All OGC queries enforce `limit` between `1` and `200`, preserve `number_matched` / `number_returned` honestly (never fabricating `0` or copying counts onto single-item lookups), and separate `has_more`, `completeness` (`complete`/`partial`/`unknown`), and `scan_complete` metadata.
- **Logical NGBE viewer pagination**: `POST https://visualizadores.ign.es/api/NGBE` returns up to 800 rows per upstream page. `toponyms` and `ign_search_toponyms` implement continuous logical windows (`--page` / `--limit`) across upstream viewer pages so rows are never skipped or duplicated, and separate local province filtering from upstream continuation.
- **Coordinate validation & radius envelope**: User `--lat`/`--lon` and `--bbox` inputs are validated using exact rational arithmetic against Spain/FIR bounds (`lat [26.0, 45.5]`, `lon [-20.0, 6.0]`) with an explicit swapped lat/lon hint. Point+radius searches derive a conservative outward-rounded spherical envelope (`R = 6,371,008.8 m`), clip at Spain/FIR edges with a warning, and enforce latitude-dependent effective maximum radii due to the `5.0°` (stations) and `0.5°` (toponyms) bbox span ceilings (reporting the local usable maximum on error). National `red_ergnss` listings preserve legitimate Azores RAEGE stations without false location warnings.
- **Geometry & coordinate provenance**: Responses validate `Content-Crs` (requiring OGC CRS84) and record `coordinate_source` (`geometry_crs84`, `properties_fallback`, or `viewer_wkt`) and `coordinate_crs`. `--skip-geometry` passes `skipGeometry=true` on geodetic station queries and falls back to untransformed native property coordinates (ETRS89/REGCAN95) with an explicit provenance warning. Orthometric and ellipsoidal heights are kept distinct. `toponyms-near` never sets `skipGeometry=true` because `namedplace` stores coordinates exclusively in GeoJSON geometry.
- **Distance ranking, filtering & attribution**: Point+radius and province-filtered queries gather bounded candidate pages (`limit=200`, up to 5 pages / 1,000 raw features), compute full-precision spherical Haversine distances (`R = 6,371,008.8 m`), sort by unrounded meters, and apply `--limit`/`--offset` afterward. Out-of-bbox points, unusable empty pages, and missing coordinate/province records are warned or failed explicitly. Single-source CC-BY 4.0 attribution, `license_url`, and `endpoint_provenance` (`official` vs `loopback_override`) are emitted consistently.

## Installation

Build a static standalone binary (`CGO_ENABLED=0`, Go 1.24+, zero external dependencies):

```bash
CGO_ENABLED=0 go build -o ign-geodesia ./cmd/ign-geodesia
```

Prebuilt archives for Linux, macOS, and Windows (`amd64` and `arm64`) are published via GoReleaser on tagged releases.

## CLI Usage

Output is JSON by default for data commands and `version`; pass `--human` for terminal-sanitized human output. `help` outputs plain text; `mcp` speaks JSON-RPC 2.0 over stdio.

```bash
# List the 6 supported IGN collections
ign-geodesia networks
ign-geodesia networks --human

# List or search geodetic stations (ERGNSS, REGENTE, ROI, REDNAP, Mareógrafos)
ign-geodesia stations --network red_ergnss --limit 20
ign-geodesia stations --network red_regente --bbox -3.75,40.38,-3.65,40.45 --limit 10
ign-geodesia stations --network red_roi --lat 40.4168 --lon -3.7038 --radius-km 15 --human

# Exact lookup of a single station/vertex/benchmark/tide-gauge
ign-geodesia station --network red_ergnss --id ACOR --human
ign-geodesia station --network red_regente --id 55901

# IGN tide gauges
ign-geodesia tide-gauges --human
ign-geodesia tide-gauges --id ACOR1

# Text search NGBE place names (via official NGBE viewer endpoint)
ign-geodesia toponyms --query "Cabo Ortegal" --human
ign-geodesia toponyms --query "Sierra Nevada" --province Granada --limit 10

# Spatial search of NGBE place names (namedplace OGC collection)
ign-geodesia toponyms-near --lat 40.4168 --lon -3.7038 --radius-m 1000 --limit 10 --human
ign-geodesia toponyms-near --bbox -3.71,40.41,-3.70,40.42 --limit 20

# Start hardened read-only MCP server over stdio
ign-geodesia mcp
```

### Exit Codes

| Code | Meaning |
|------|---------|
| `0` | Success |
| `1` | Upstream/network error, rate limit (`403`/`429`), malformed response, or stdout write error |
| `2` | Invalid arguments, out-of-bounds coordinates/bbox/radius, or invalid base URL env override |
| `3` | Requested station or resource not found (`404`) |

## MCP Server (`ign-geodesia mcp`)

Configure in any local MCP client:

```json
{
  "mcpServers": {
    "ign-geodesia": {
      "command": "ign-geodesia",
      "args": ["mcp"]
    }
  }
}
```

All 5 tools are strictly read-only (`readOnlyHint: true`, `destructiveHint: false`, `idempotentHint: true`, `openWorldHint: true`):

- `ign_list_networks` — Lists the 6 supported IGN geodetic and NGBE collections.
- `ign_geodetic_stations` — Queries `red_ergnss`, `red_regente`, `red_roi`, `red_nap`, or `red_mareografos` by exact `id`, `bbox`, `lat`+`lon`+`radius_km`, or bounded page (`limit <= 200`; defaults `limit=50`/`radius_km=25`, or `limit=20`/`radius_km=100` for `red_mareografos`).
- `ign_tide_gauges` — Lists or looks up IGN tide gauges (`red_mareografos`, defaults `limit=20`/`radius_km=100`).
- `ign_search_toponyms` — Searches NGBE place names by text via `POST https://visualizadores.ign.es/api/NGBE` with continuous logical pagination across 800-row upstream pages.
- `ign_nearby_toponyms` — Queries `namedplace` spatially by `lat`+`lon`+`radius_m` or `bbox`.

MCP stdio transport enforces a 2 MiB inbound and outbound per-frame wire cap, an 8 MiB aggregate output queue cap, active request-ID reservation through write completion (`id: null` on collision), and bounded EOF draining with correlated timeout/nonzero exit on incomplete drain.

## Network, Proxy & Environment Variables

- **Proxy support**: Honors standard `HTTP_PROXY`, `HTTPS_PROXY`, and `NO_PROXY` for the official IGN origins.
- **Local test overrides**:
  - `IGN_GEODESIA_BASE_URL`: Overrides `https://api-features.ign.es`. Restricted strictly to ASCII `localhost`, `127.0.0.1`, or `[::1]` (no userinfo, query, or fragment), disables HTTP proxies (`Proxy: nil`), and uses a loopback-only dialer. Setting an empty or whitespace value fails closed with exit code `2`. When set without `IGN_NGBE_SEARCH_BASE_URL`, NGBE search also routes to this loopback server so local tests never hit the live internet.
  - `IGN_NGBE_SEARCH_BASE_URL`: Independently overrides `https://visualizadores.ign.es` with the same strict loopback-only fail-closed policy.
- **HTTP hardening**: Enforces a 16 MiB decompressed body cap, strict same-origin/escaped-path/raw-query redirect guard on OGC `GET` requests, blocks all redirects on NGBE `POST` requests, never retries `403`/`429`/`404`/`500`/`502`/`504` or permanent TLS/decompression failures, and performs at most one bounded retry on `503`/transient network errors respecting strict ASCII OWS `Retry-After <= 5s`.
- **Live tests**: Run `IGN_GEODESIA_LIVE=1 go test -v -count=1 -run TestLive ./...` to verify against the live IGN endpoints.

## License

MIT — see [LICENSE](LICENSE).
