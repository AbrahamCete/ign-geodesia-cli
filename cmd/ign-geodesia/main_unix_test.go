//go:build !windows

package main

import (
	"bytes"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"
)

// M10: A full stderr pipe must NOT block SIGTERM shutdown (for JSON, human, invalid-env, and upstream errors).
func TestMainCLISIGTERMExitsPromptlyDuringBlockedStderr(t *testing.T) {
	bin := buildTestBinary(t)

	errSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer errSrv.Close()

	cases := []struct {
		name     string
		args     []string
		extraEnv []string
		wantCode int
	}{
		{name: "json usage error", args: []string{"unknown-cmd"}, wantCode: 2},
		{name: "human usage error", args: []string{"unknown-cmd", "--human"}, wantCode: 2},
		{name: "invalid env error", args: []string{"networks"}, extraEnv: []string{"IGN_GEODESIA_BASE_URL=   "}, wantCode: 2},
		{name: "upstream 500 error", args: []string{"networks"}, extraEnv: []string{"IGN_GEODESIA_BASE_URL=" + errSrv.URL}, wantCode: 1},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			errR, errW, err := os.Pipe()
			if err != nil {
				t.Fatalf("os.Pipe: %v", err)
			}
			defer errR.Close()
			defer errW.Close()

			// Fill the OS pipe buffer completely using direct non-blocking syscall.Write so any
			// subsequent write to stderr by the child process blocks without reader progress.
			fd := int(errW.Fd())
			if err := syscall.SetNonblock(fd, true); err != nil {
				t.Fatalf("SetNonblock: %v", err)
			}
			chunk := bytes.Repeat([]byte("X"), 4096)
			for {
				_, werr := syscall.Write(fd, chunk)
				if werr != nil {
					break
				}
			}
			if err := syscall.SetNonblock(fd, false); err != nil {
				t.Fatalf("clear SetNonblock: %v", err)
			}

			cmd := exec.Command(bin, tc.args...)
			cmd.Env = append(os.Environ(), tc.extraEnv...)
			var stdout bytes.Buffer
			cmd.Stdout = &stdout
			cmd.Stderr = errW

			if err := cmd.Start(); err != nil {
				t.Fatalf("Start: %v", err)
			}
			_ = errW.Close()

			// Wait briefly for the process to hit the blocked stderr write.
			time.Sleep(150 * time.Millisecond)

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
					t.Fatalf("expected exit error %d, got %v", tc.wantCode, err)
				}
				if exitErr.ExitCode() != tc.wantCode {
					t.Fatalf("exit code = %d, want %d", exitErr.ExitCode(), tc.wantCode)
				}
			case <-time.After(1 * time.Second):
				_ = cmd.Process.Kill()
				t.Fatalf("M10: CLI remained alive after SIGTERM with full stderr pipe (%s)", tc.name)
			}
		})
	}
}
