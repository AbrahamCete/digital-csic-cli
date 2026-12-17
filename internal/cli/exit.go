package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"unicode/utf8"

	"github.com/AbrahamCete/digital-csic-cli/internal/csic"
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
	return writeError(stderr, human, err)
}

func writeError(stderr io.Writer, human bool, err error) int {
	code, body := classifyError(err)
	if human {
		var buf bytes.Buffer
		fmt.Fprintf(&buf, "Error: %s\n", sanitizeText(body.Message))
		_, _ = stderr.Write(buf.Bytes())
		return code
	}

	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	_ = enc.Encode(cliErrorEnvelope{Error: body})
	_, _ = stderr.Write(escapeJSONDisplayControls(buf.Bytes()))
	return code
}

func escapeJSONDisplayControls(raw []byte) []byte {
	var out bytes.Buffer
	out.Grow(len(raw))
	for i := 0; i < len(raw); {
		r, size := utf8.DecodeRune(raw[i:])
		if shouldEscapeDisplayRune(r) {
			fmt.Fprintf(&out, "\\u%04x", r)
		} else {
			out.Write(raw[i : i+size])
		}
		i += size
	}
	return out.Bytes()
}

func shouldEscapeDisplayRune(r rune) bool {
	return r == 0x7f ||
		(r >= 0x80 && r <= 0x9f) ||
		r == 0x061c ||
		r == 0x200e || r == 0x200f ||
		(r >= 0x202a && r <= 0x202e) ||
		(r >= 0x2066 && r <= 0x2069) ||
		r == 0x2028 || r == 0x2029
}

func classifyError(err error) (int, cliErrorBody) {
	if err == nil {
		return ExitOK, cliErrorBody{}
	}
	var valErr *csic.ValidationError
	if errors.As(err, &valErr) {
		return ExitUsage, cliErrorBody{Code: "invalid_arguments", Message: valErr.Message}
	}
	var nfErr *csic.NotFoundError
	if errors.As(err, &nfErr) {
		return ExitNotFound, cliErrorBody{Code: "not_found", Message: nfErr.Message}
	}
	var upErr *csic.UpstreamError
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
