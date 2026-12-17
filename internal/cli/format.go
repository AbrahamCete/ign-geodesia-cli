package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"github.com/AbrahamCete/ign-geodesia-cli/internal/geodesia"
)

// sanitizeText removes ANSI escape sequences (CSI/OSC/ESC), ASCII/C1 control chars,
// Unicode BiDi overrides/isolates/marks, and Unicode line/paragraph separators.
func sanitizeText(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	runes := []rune(s)
	for i := 0; i < len(runes); i++ {
		r := runes[i]
		if r == 0x1b {
			if i+1 < len(runes) {
				next := runes[i+1]
				if next == '[' {
					i += 2
					for i < len(runes) && (runes[i] < 0x40 || runes[i] > 0x7e) {
						i++
					}
					continue
				}
				if next == ']' {
					i += 2
					for i < len(runes) {
						if runes[i] == 0x07 {
							break
						}
						if runes[i] == 0x1b && i+1 < len(runes) && runes[i+1] == '\\' {
							i++
							break
						}
						i++
					}
					continue
				}
				i++
			}
			continue
		}
		if r < 0x20 || r == 0x7f || (r >= 0x80 && r <= 0x9f) {
			if r == '\t' || r == '\n' || r == '\r' {
				b.WriteByte(' ')
			}
			continue
		}
		if r == 0x061c || r == 0x200e || r == 0x200f ||
			(r >= 0x202a && r <= 0x202e) ||
			(r >= 0x2066 && r <= 0x2069) ||
			r == 0x2028 || r == 0x2029 {
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

const stdoutWriteChunkBytes = 32 * 1024

func writeBytesContext(ctx context.Context, w io.Writer, data []byte) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if len(data) == 0 {
		return nil
	}
	if ctx == nil || ctx.Done() == nil {
		_, err := w.Write(data)
		return err
	}
	owned := append([]byte(nil), data...)
	done := make(chan error, 1)
	go func() {
		for len(owned) > 0 {
			if ctx.Err() != nil {
				done <- ctx.Err()
				return
			}
			chunk := owned
			if len(chunk) > stdoutWriteChunkBytes {
				chunk = chunk[:stdoutWriteChunkBytes]
			}
			n, err := w.Write(chunk)
			if err != nil {
				done <- err
				return
			}
			if n <= 0 {
				done <- io.ErrShortWrite
				return
			}
			owned = owned[n:]
		}
		done <- nil
	}()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func writeJSONContext(ctx context.Context, w io.Writer, v any) error {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		return err
	}
	return writeBytesContext(ctx, w, geodesia.EscapeJSONDisplayControls(buf.Bytes()))
}

func fallbackDash(s string) string {
	c := sanitizeText(strings.TrimSpace(s))
	if c == "" {
		return "-"
	}
	return c
}

func formatIntPtr(v *int) string {
	if v == nil {
		return "-"
	}
	return fmt.Sprintf("%d", *v)
}

func formatFloatPtr(v *float64, decimals int, suffix string) string {
	if v == nil {
		return "-"
	}
	return fmt.Sprintf("%.*f%s", decimals, *v, suffix)
}

func formatLatLon(lat, lon *float64) string {
	if lat == nil || lon == nil {
		return "-"
	}
	return fmt.Sprintf("%.5f,%.5f", *lat, *lon)
}

func truncate(s string, max int) string {
	r := []rune(s)
	if len(r) <= max {
		return s
	}
	if max <= 1 {
		return string(r[:max])
	}
	return string(r[:max-1]) + "…"
}

func renderNetworksHumanContext(ctx context.Context, w io.Writer, res *geodesia.NetworksResult) error {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "IGN Spain Supported Collections (%d)\n", res.Count)
	fmt.Fprintf(&buf, "%-18s  %-18s  %s\n", "ID", "CATEGORY", "TITLE")
	for _, n := range res.Networks {
		fmt.Fprintf(&buf, "%-18s  %-18s  %s\n",
			truncate(sanitizeText(n.ID), 18),
			truncate(sanitizeText(n.Category), 18),
			fallbackDash(n.Title),
		)
	}
	fmt.Fprintf(&buf, "Excluded collections: %s\n", strings.Join(res.ExcludedCollections, ", "))
	fmt.Fprintf(&buf, "Attribution: %s\n", sanitizeText(res.Attribution))
	return writeBytesContext(ctx, w, buf.Bytes())
}

func renderStationsHumanContext(ctx context.Context, w io.Writer, res *geodesia.StationsResult) error {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "IGN Geodetic Network (%s) — count=%d matched=%s\n",
		sanitizeText(res.Network), res.Count, formatIntPtr(res.NumberMatched))
	if len(res.Stations) == 0 {
		if res.Truncated || (res.ScanComplete != nil && !*res.ScanComplete) || res.Completeness == "partial" || res.Completeness == "unknown" {
			fmt.Fprintln(&buf, "No matching stations found on the scanned page/subset (additional upstream features may exist).")
		} else {
			fmt.Fprintln(&buf, "No stations matched the query.")
		}
	} else {
		fmt.Fprintf(&buf, "%-10s  %-26s  %-16s  %-10s  %-10s  %s\n",
			"ID", "NAME", "PROVINCE", "ORTHO_M", "DIST_KM", "COORDS (lat,lon)")
		for _, st := range res.Stations {
			fmt.Fprintf(&buf, "%-10s  %-26s  %-16s  %-10s  %-10s  %s\n",
				truncate(fallbackDash(st.ID), 10),
				truncate(fallbackDash(st.Name), 26),
				truncate(fallbackDash(st.Province), 16),
				formatFloatPtr(st.OrthometricHeightM, 2, ""),
				formatFloatPtr(st.DistanceKM, 2, ""),
				formatLatLon(st.Latitude, st.Longitude),
			)
		}
		for i, st := range res.Stations {
			for _, warn := range st.Warnings {
				lbl := fallbackDash(st.ID)
				if lbl == "-" {
					lbl = fmt.Sprintf("#%d", i+1)
				}
				fmt.Fprintf(&buf, "Warning (station %s): %s\n", lbl, sanitizeText(warn))
			}
		}
	}
	for _, warn := range res.Warnings {
		fmt.Fprintf(&buf, "Warning: %s\n", sanitizeText(warn))
	}
	fmt.Fprintf(&buf, "Attribution: %s\n", sanitizeText(res.Attribution))
	return writeBytesContext(ctx, w, buf.Bytes())
}

func renderStationDetailHumanContext(ctx context.Context, w io.Writer, res *geodesia.StationDetailResult) error {
	st := res.Station
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "IGN Geodetic Station — %s / %s\n", sanitizeText(res.Network), fallbackDash(st.ID))
	fmt.Fprintf(&buf, "Name:                %s\n", fallbackDash(st.Name))
	if st.IERSCode != "" {
		fmt.Fprintf(&buf, "IERS code:           %s\n", sanitizeText(st.IERSCode))
	}
	if st.PrimaryNetwork != "" {
		fmt.Fprintf(&buf, "Primary network:     %s\n", sanitizeText(st.PrimaryNetwork))
	}
	if len(st.SecondaryNetworks) > 0 {
		clean := make([]string, len(st.SecondaryNetworks))
		for i, s := range st.SecondaryNetworks {
			clean[i] = sanitizeText(s)
		}
		fmt.Fprintf(&buf, "Secondary networks:  %s\n", strings.Join(clean, ", "))
	}
	if st.Municipality != "" || st.Province != "" {
		fmt.Fprintf(&buf, "Location:            %s (%s)\n", fallbackDash(st.Municipality), fallbackDash(st.Province))
	} else if st.Location != "" {
		fmt.Fprintf(&buf, "Location:            %s\n", sanitizeText(st.Location))
	}
	switch st.CoordinateSource {
	case "geometry_crs84":
		fmt.Fprintf(&buf, "Coordinates (CRS84): %s\n", formatLatLon(st.Latitude, st.Longitude))
	case "properties_fallback":
		fmt.Fprintf(&buf, "Coordinates (native): %s\n", formatLatLon(st.Latitude, st.Longitude))
		if st.CoordinateCRS != "" {
			fmt.Fprintf(&buf, "Coordinate CRS:      %s\n", sanitizeText(st.CoordinateCRS))
		}
	default:
		fmt.Fprintf(&buf, "Coordinates:         %s\n", formatLatLon(st.Latitude, st.Longitude))
	}
	fmt.Fprintf(&buf, "Orthometric height:  %s\n", formatFloatPtr(st.OrthometricHeightM, 3, " m"))
	fmt.Fprintf(&buf, "Ellipsoidal height:  %s\n", formatFloatPtr(st.EllipsoidalHeightM, 3, " m"))
	if st.UTMZone != nil || st.UTMX != nil || st.UTMY != nil {
		fmt.Fprintf(&buf, "UTM (zone %s):       X=%s Y=%s\n",
			formatIntPtr(st.UTMZone), formatFloatPtr(st.UTMX, 3, ""), formatFloatPtr(st.UTMY, 3, ""))
	}
	if st.DatasheetURL != "" {
		fmt.Fprintf(&buf, "Datasheet:           %s\n", sanitizeText(st.DatasheetURL))
	}
	if st.ERGNSSStationURL != "" {
		fmt.Fprintf(&buf, "ERGNSS station:      %s\n", sanitizeText(st.ERGNSSStationURL))
	}
	if st.PSMSLURL != "" {
		fmt.Fprintf(&buf, "PSMSL link:          %s\n", sanitizeText(st.PSMSLURL))
	}
	for _, warn := range st.Warnings {
		fmt.Fprintf(&buf, "Warning: %s\n", sanitizeText(warn))
	}
	for _, warn := range res.Warnings {
		fmt.Fprintf(&buf, "Warning: %s\n", sanitizeText(warn))
	}
	fmt.Fprintf(&buf, "Attribution: %s\n", sanitizeText(res.Attribution))
	return writeBytesContext(ctx, w, buf.Bytes())
}

func renderToponymSearchHumanContext(ctx context.Context, w io.Writer, res *geodesia.ToponymSearchResult) error {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "IGN NGBE Toponym Search (%q) — count=%d total=%s page=%s\n",
		sanitizeText(res.Query.Query), res.Count, formatIntPtr(res.Total), formatIntPtr(res.Page))
	if len(res.Toponyms) == 0 {
		if res.Truncated || !res.ScanComplete {
			fmt.Fprintln(&buf, "No NGBE place names matched on the scanned page/subset (additional upstream results may exist).")
		} else {
			fmt.Fprintln(&buf, "No NGBE place names matched the query.")
		}
	} else {
		fmt.Fprintf(&buf, "%-10s  %-28s  %-16s  %-8s  %s\n",
			"ID", "NAME", "PROVINCE", "NGBE", "COORDS (lat,lon)")
		for _, t := range res.Toponyms {
			fmt.Fprintf(&buf, "%-10s  %-28s  %-16s  %-8s  %s\n",
				truncate(fallbackDash(t.ID), 10),
				truncate(fallbackDash(t.Name), 28),
				truncate(fallbackDash(t.Province), 16),
				truncate(fallbackDash(t.NGBECode), 8),
				formatLatLon(t.Latitude, t.Longitude),
			)
		}
		for i, t := range res.Toponyms {
			for _, warn := range t.Warnings {
				lbl := fallbackDash(t.ID)
				if lbl == "-" {
					lbl = fmt.Sprintf("#%d", i+1)
				}
				fmt.Fprintf(&buf, "Warning (toponym %s): %s\n", lbl, sanitizeText(warn))
			}
		}
	}
	for _, warn := range res.Warnings {
		fmt.Fprintf(&buf, "Warning: %s\n", sanitizeText(warn))
	}
	fmt.Fprintf(&buf, "Source endpoint: %s\n", sanitizeText(res.SourceEndpoint))
	fmt.Fprintf(&buf, "Attribution: %s\n", sanitizeText(res.Attribution))
	return writeBytesContext(ctx, w, buf.Bytes())
}

func renderNearbyToponymsHumanContext(ctx context.Context, w io.Writer, res *geodesia.NearbyToponymsResult) error {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "IGN NGBE Nearby Toponyms (%s) — count=%d matched=%s\n",
		sanitizeText(res.Collection), res.Count, formatIntPtr(res.NumberMatched))
	if len(res.Toponyms) == 0 {
		if res.Truncated || (res.ScanComplete != nil && !*res.ScanComplete) || res.Completeness == "partial" || res.Completeness == "unknown" {
			fmt.Fprintln(&buf, "No NGBE place names matched on the scanned page/subset (additional upstream features may exist).")
		} else {
			fmt.Fprintln(&buf, "No NGBE place names found in the requested area.")
		}
	} else {
		fmt.Fprintf(&buf, "%-10s  %-28s  %-18s  %-9s  %s\n",
			"ID", "NAME", "TYPE", "DIST_M", "COORDS (lat,lon)")
		for _, t := range res.Toponyms {
			fmt.Fprintf(&buf, "%-10s  %-28s  %-18s  %-9s  %s\n",
				truncate(fallbackDash(t.ID), 10),
				truncate(fallbackDash(t.Name), 28),
				truncate(fallbackDash(t.Category), 18),
				formatFloatPtr(t.DistanceM, 1, ""),
				formatLatLon(t.Latitude, t.Longitude),
			)
		}
		for i, t := range res.Toponyms {
			for _, warn := range t.Warnings {
				lbl := fallbackDash(t.ID)
				if lbl == "-" {
					lbl = fmt.Sprintf("#%d", i+1)
				}
				fmt.Fprintf(&buf, "Warning (toponym %s): %s\n", lbl, sanitizeText(warn))
			}
		}
	}
	for _, warn := range res.Warnings {
		fmt.Fprintf(&buf, "Warning: %s\n", sanitizeText(warn))
	}
	fmt.Fprintf(&buf, "Attribution: %s\n", sanitizeText(res.Attribution))
	return writeBytesContext(ctx, w, buf.Bytes())
}
