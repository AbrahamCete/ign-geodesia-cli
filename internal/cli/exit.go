package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/AbrahamCete/ign-geodesia-cli/internal/geodesia"
)

const (
	ExitOK       = 0
	ExitUpstream = 1
	ExitUsage    = 2
	ExitNotFound = 3
)

type cliErrorEnvelope struct {
	Error cliErrorBody `json:"error"`
}

type cliErrorBody struct {
	Code       string `json:"code"`
	Message    string `json:"message"`
	StatusCode int    `json:"status_code,omitempty"`
	RetryAfter string `json:"retry_after,omitempty"`
}

// WriteError emits a classified error in JSON or human mode and returns the stable exit code.
func WriteError(stderr io.Writer, human bool, err error) int {
	return writeErrorContext(context.Background(), stderr, human, err)
}

// WriteErrorContext emits a classified error in JSON or human mode with context cancellation
// so a stalled stderr pipe never prevents prompt SIGTERM/SIGINT shutdown.
func WriteErrorContext(ctx context.Context, stderr io.Writer, human bool, err error) int {
	return writeErrorContext(ctx, stderr, human, err)
}

func writeErrorContext(ctx context.Context, stderr io.Writer, human bool, err error) int {
	code, body := classifyError(err)
	if human {
		var buf bytes.Buffer
		fmt.Fprintf(&buf, "Error: %s\n", sanitizeText(body.Message))
		_ = writeBytesContext(ctx, stderr, buf.Bytes())
		return code
	}

	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	_ = enc.Encode(cliErrorEnvelope{Error: body})
	_ = writeBytesContext(ctx, stderr, geodesia.EscapeJSONDisplayControls(buf.Bytes()))
	return code
}

func classifyError(err error) (int, cliErrorBody) {
	if err == nil {
		return ExitOK, cliErrorBody{}
	}
	var valErr *geodesia.ValidationError
	if errors.As(err, &valErr) {
		return ExitUsage, cliErrorBody{Code: "invalid_arguments", Message: valErr.Message}
	}
	var nfErr *geodesia.NotFoundError
	if errors.As(err, &nfErr) {
		return ExitNotFound, cliErrorBody{Code: "not_found", Message: nfErr.Message}
	}
	var upErr *geodesia.UpstreamError
	if errors.As(err, &upErr) {
		errCode := "upstream_error"
		if upErr.Blocked {
			errCode = "rate_limited"
		}
		return ExitUpstream, cliErrorBody{
			Code:       errCode,
			Message:    upErr.Error(),
			StatusCode: upErr.StatusCode,
			RetryAfter: upErr.RetryAfter,
		}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return ExitUpstream, cliErrorBody{Code: "timeout", Message: "request timed out"}
	}
	if errors.Is(err, context.Canceled) {
		return ExitUpstream, cliErrorBody{Code: "canceled", Message: "request canceled"}
	}
	return ExitUpstream, cliErrorBody{Code: "error", Message: strings.TrimSpace(err.Error())}
}
