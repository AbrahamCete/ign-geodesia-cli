package main

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func buildTestBinary(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "ign-geodesia")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	cmd := exec.Command("go", "build", "-o", bin, ".")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("failed to build cmd/ign-geodesia test binary: %v\n%s", err, out)
	}
	return bin
}

func TestResolveVersion(t *testing.T) {
	orig := version
	defer func() { version = orig }()

	version = "0.1.0"
	if got := resolveVersion(); got != "0.1.0" {
		t.Fatalf("resolveVersion() = %q, want 0.1.0", got)
	}
	version = ""
	if got := resolveVersion(); strings.TrimSpace(got) == "" {
		t.Fatal("resolveVersion() returned empty string")
	}
}

func TestMainEmptyBaseURLEnvFailsClosed(t *testing.T) {
	bin := buildTestBinary(t)

	var proxyHits atomic.Int32
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyHits.Add(1)
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer proxySrv.Close()

	tests := []struct {
		name    string
		envKey  string
		envVal  string
		cmdArgs []string
	}{
		{name: "IGN_GEODESIA_BASE_URL empty", envKey: "IGN_GEODESIA_BASE_URL", envVal: "", cmdArgs: []string{"networks"}},
		{name: "IGN_GEODESIA_BASE_URL whitespace", envKey: "IGN_GEODESIA_BASE_URL", envVal: "  \t ", cmdArgs: []string{"networks"}},
		{name: "IGN_NGBE_SEARCH_BASE_URL empty", envKey: "IGN_NGBE_SEARCH_BASE_URL", envVal: "", cmdArgs: []string{"toponyms", "--query", "Madrid"}},
		{name: "IGN_NGBE_SEARCH_BASE_URL whitespace", envKey: "IGN_NGBE_SEARCH_BASE_URL", envVal: "   ", cmdArgs: []string{"toponyms", "--query", "Madrid"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxyHits.Store(0)
			cmd := exec.Command(bin, tt.cmdArgs...)
			cmd.Env = append(os.Environ(),
				tt.envKey+"="+tt.envVal,
				"HTTP_PROXY="+proxySrv.URL,
				"HTTPS_PROXY="+proxySrv.URL,
				"NO_PROXY=",
			)
			var stdout, stderr bytes.Buffer
			cmd.Stdout = &stdout
			cmd.Stderr = &stderr
			err := cmd.Run()

			var exitErr *exec.ExitError
			if !errors.As(err, &exitErr) {
				t.Fatalf("expected exit error, got err=%v stdout=%q stderr=%q", err, stdout.String(), stderr.String())
			}
			if exitErr.ExitCode() != 2 {
				t.Fatalf("expected exit code 2 for %s=%q, got %d (stderr=%q)", tt.envKey, tt.envVal, exitErr.ExitCode(), stderr.String())
			}
			if proxyHits.Load() != 0 {
				t.Fatalf("expected 0 proxy hits, got %d", proxyHits.Load())
			}
			if !strings.Contains(stderr.String(), tt.envKey) {
				t.Fatalf("expected %s in stderr, got %q", tt.envKey, stderr.String())
			}
		})
	}
}

func TestMainBrokenStdoutPipeExits1InsteadOfSIGPIPE(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("SIGPIPE broken-pipe semantics apply on Unix")
	}
	bin := buildTestBinary(t)

	tests := []struct {
		name  string
		args  []string
		stdin string
	}{
		{name: "version json", args: []string{"version"}},
		{name: "version human", args: []string{"version", "--human"}},
		{name: "help general", args: []string{"help"}},
		{name: "help stations", args: []string{"help", "stations"}},
		{name: "mcp ping", args: []string{"mcp"}, stdin: `{"jsonrpc":"2.0","id":1,"method":"ping"}` + "\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r, w, err := os.Pipe()
			if err != nil {
				t.Fatalf("os.Pipe: %v", err)
			}
			_ = r.Close()
			defer w.Close()

			cmd := exec.Command(bin, tt.args...)
			if tt.stdin != "" {
				cmd.Stdin = strings.NewReader(tt.stdin)
			}
			cmd.Stdout = w
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			err = cmd.Run()

			var exitErr *exec.ExitError
			if !errors.As(err, &exitErr) {
				t.Fatalf("expected exit error on broken stdout pipe, got %v (stderr=%q)", err, stderr.String())
			}
			if exitErr.ExitCode() != 1 {
				t.Fatalf("expected exit code 1 (EPIPE handled), got %d (stderr=%q)", exitErr.ExitCode(), stderr.String())
			}
			if strings.TrimSpace(stderr.String()) == "" {
				t.Fatalf("expected error diagnostics on stderr")
			}
		})
	}
}

func TestMainMCPSIGTERMExitsPromptly(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("SIGTERM semantics apply on Unix")
	}
	bin := buildTestBinary(t)

	inR, inW, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	defer inW.Close()

	cmd := exec.Command(bin, "mcp")
	cmd.Stdin = inR
	outR, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("StdoutPipe: %v", err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr

	if err := cmd.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	_ = inR.Close()

	_, _ = io.WriteString(inW, `{"jsonrpc":"2.0","id":1,"method":"ping"}`+"\n")
	buf := make([]byte, 256)
	readDone := make(chan struct{})
	go func() {
		_, _ = outR.Read(buf)
		close(readDone)
	}()
	select {
	case <-readDone:
	case <-time.After(3 * time.Second):
		_ = cmd.Process.Kill()
		t.Fatal("timed out waiting for MCP ping response")
	}

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("Signal(SIGTERM): %v", err)
	}
	waitDone := make(chan error, 1)
	go func() {
		waitDone <- cmd.Wait()
	}()
	select {
	case err := <-waitDone:
		if err != nil {
			t.Fatalf("expected clean exit 0 on SIGTERM, got %v (stderr=%q)", err, stderr.String())
		}
	case <-time.After(3 * time.Second):
		_ = cmd.Process.Kill()
		t.Fatal("ign-geodesia mcp hung after SIGTERM")
	}
}

func TestMainCLISIGTERMExitsPromptlyDuringBlockedStdout(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("SIGTERM semantics apply on Unix")
	}
	bin := buildTestBinary(t)

	var sb strings.Builder
	sb.WriteString(`{"collections":[`)
	pad := strings.Repeat("A", 20000)
	cols := []string{"red_ergnss", "red_regente", "red_roi", "red_nap", "red_mareografos", "namedplace"}
	for i, id := range cols {
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString(`{"id":"`)
		sb.WriteString(id)
		sb.WriteString(`","title":"`)
		sb.WriteString(pad)
		sb.WriteString(`"}`)
	}
	sb.WriteString(`]}`)
	bigBody := []byte(sb.String())

	served := make(chan struct{}, 2)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(bigBody)
		select {
		case served <- struct{}{}:
		default:
		}
	}))
	defer srv.Close()

	for _, tc := range []struct {
		name string
		args []string
	}{
		{name: "json mode", args: []string{"networks"}},
		{name: "human mode", args: []string{"networks", "--human"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			outR, outW, err := os.Pipe()
			if err != nil {
				t.Fatalf("os.Pipe: %v", err)
			}
			defer outR.Close()
			defer outW.Close()

			cmd := exec.Command(bin, tc.args...)
			cmd.Env = append(os.Environ(), "IGN_GEODESIA_BASE_URL="+srv.URL)
			cmd.Stdout = outW
			var stderr bytes.Buffer
			cmd.Stderr = &stderr

			if err := cmd.Start(); err != nil {
				t.Fatalf("Start: %v", err)
			}
			_ = outW.Close()

			select {
			case <-served:
			case <-time.After(3 * time.Second):
				_ = cmd.Process.Kill()
				t.Fatal("timed out waiting for HTTP response")
			}

			time.Sleep(50 * time.Millisecond)

			if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
				t.Fatalf("Signal(SIGTERM): %v", err)
			}

			waitDone := make(chan error, 1)
			go func() {
				waitDone <- cmd.Wait()
			}()

			select {
			case err := <-waitDone:
				var exitErr *exec.ExitError
				if !errors.As(err, &exitErr) {
					t.Fatalf("expected non-zero exit after SIGTERM on blocked stdout, got %v (stderr=%q)", err, stderr.String())
				}
				if exitErr.ExitCode() != 1 {
					t.Fatalf("expected exit code 1 on SIGTERM during blocked stdout, got %d (stderr=%q)", exitErr.ExitCode(), stderr.String())
				}
			case <-time.After(1 * time.Second):
				_ = cmd.Process.Kill()
				t.Fatal("CLI remained alive after SIGTERM with stalled stdout pipe")
			}
		})
	}
}
