package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime/debug"
	"strings"
	"syscall"
	"time"
	_ "time/tzdata"

	"github.com/AbrahamCete/ign-geodesia-cli/internal/cli"
	"github.com/AbrahamCete/ign-geodesia-cli/internal/geodesia"
	"github.com/AbrahamCete/ign-geodesia-cli/internal/mcp"
)

var version = ""

func resolveVersion() string {
	if v := strings.TrimSpace(version); v != "" {
		return v
	}
	if bi, ok := debug.ReadBuildInfo(); ok {
		if v := strings.TrimSpace(bi.Main.Version); v != "" && v != "(devel)" {
			return v
		}
		var rev, ts string
		for _, s := range bi.Settings {
			switch s.Key {
			case "vcs.revision":
				rev = s.Value
			case "vcs.time":
				ts = s.Value
			}
		}
		if len(rev) >= 12 {
			if parsed, err := time.Parse(time.RFC3339, ts); err == nil {
				return fmt.Sprintf("v0.0.0-%s-%s", parsed.UTC().Format("20060102150405"), rev[:12])
			}
			return rev[:12]
		}
	}
	return "dev"
}

func main() {
	ignoreSIGPIPE()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var opts []geodesia.ClientOption
	if rawEnvURL, ok := os.LookupEnv("IGN_GEODESIA_BASE_URL"); ok {
		validated, err := geodesia.ValidateLoopbackBaseURL("IGN_GEODESIA_BASE_URL", rawEnvURL)
		if err != nil {
			os.Exit(cli.WriteErrorContext(ctx, os.Stderr, cli.EffectiveHumanFlag(os.Args[1:]), err))
		}
		opts = append(opts, geodesia.WithBaseURL(validated))
	}
	if rawNGBEURL, ok := os.LookupEnv("IGN_NGBE_SEARCH_BASE_URL"); ok {
		validated, err := geodesia.ValidateLoopbackBaseURL("IGN_NGBE_SEARCH_BASE_URL", rawNGBEURL)
		if err != nil {
			os.Exit(cli.WriteErrorContext(ctx, os.Stderr, cli.EffectiveHumanFlag(os.Args[1:]), err))
		}
		opts = append(opts, geodesia.WithNGBESearchBaseURL(validated))
	}

	ver := resolveVersion()
	app := &cli.App{
		Version: ver,
		Client:  geodesia.NewClient(opts...),
		Stdin:   os.Stdin,
		Stdout:  os.Stdout,
		Stderr:  os.Stderr,
		RunMCP: func(ctx context.Context, c *geodesia.Client, in io.Reader, out io.Writer) error {
			return mcp.ServeStdio(ctx, c, ver, in, out)
		},
	}
	os.Exit(app.Run(ctx, os.Args[1:]))
}
