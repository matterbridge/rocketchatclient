package rocketchatclient

import (
	"bytes"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/sirupsen/logrus"
)

func TestSetRedactMessageLogsParsing(t *testing.T) {
	var nilClient *Client
	nilClient.SetRedactMessageLogs("all")

	var buf bytes.Buffer

	rootLogger, _ := newLoggers()
	rootLogger.SetOutput(&buf)
	rootLogger.SetLevel(logrus.WarnLevel)

	c := &Client{
		rootLogger: rootLogger,
		logger:     rootLogger.WithFields(logrus.Fields{"prefix": logPrefix}),
	}

	cases := []struct {
		in      string
		want    int32
		wantWrn bool
	}{
		{"", redactLevelOff, false},
		{"off", redactLevelOff, false},
		{"false", redactLevelOff, false},
		{"content", redactLevelContent, false},
		{"true", redactLevelContent, false},
		{"users", redactLevelUsers, false},
		{"all", redactLevelAll, false},
		{"unknown", redactLevelAll, true},
	}

	for _, tc := range cases {
		buf.Reset()
		c.SetRedactMessageLogs(tc.in)

		if got := c.redactLevel(); got != tc.want {
			t.Fatalf("SetRedactMessageLogs(%q) = %d, want %d", tc.in, got, tc.want)
		}

		hasWarn := strings.Contains(buf.String(), "Failed to parse specified redact-message-logs level")
		if hasWarn != tc.wantWrn {
			t.Fatalf("SetRedactMessageLogs(%q): warn=%v, want %v", tc.in, hasWarn, tc.wantWrn)
		}
	}
}

func TestWithRedactMessageLogsOption(t *testing.T) {
	o := defaultOptions()
	WithRedactMessageLogs("all")(&o)

	if o.redactLogs != "all" {
		t.Fatalf("WithRedactMessageLogs: got %q, want %q", o.redactLogs, "all")
	}
}

func TestParseAPIErrorBoundsNonJSONBody(t *testing.T) {
	longBody := []byte(strings.Repeat("x", maxNonJSONErrorBodyLen+200))

	err := parseAPIError(http.StatusBadGateway, longBody)

	apiErr, ok := errors.AsType[*APIError](err)
	if !ok {
		t.Fatalf("expected *APIError, got %T", err)
	}

	if len(apiErr.Message) != maxNonJSONErrorBodyLen+3 || !strings.HasSuffix(apiErr.Message, "...") {
		t.Fatalf("expected bounded error body (%d+3), got len=%d", maxNonJSONErrorBodyLen, len(apiErr.Message))
	}
}

func TestSanitizeRequestErrorAndAPILogTransportRedaction(t *testing.T) {
	uErr := &url.Error{
		Op:  "Get",
		URL: "https://rc.example.org/api/v1/chat.search?roomId=r1&searchText=confidential-query",
		Err: errors.New("dial tcp timeout"),
	}

	clean := sanitizeRequestError(uErr)
	if strings.Contains(clean.Error(), "confidential-query") || strings.Contains(clean.Error(), "roomId=") {
		t.Fatalf("sanitizeRequestError leaked query string: %v", clean)
	}

	if !strings.Contains(clean.Error(), "https://rc.example.org/api/v1/chat.search") {
		t.Fatalf("sanitizeRequestError dropped base URL: %v", clean)
	}

	var apiBuf bytes.Buffer

	_, rootAPI := newLoggers()
	rootAPI.SetOutput(&apiBuf)
	rootAPI.SetLevel(logrus.WarnLevel)

	var redactLogs atomic.Int32
	redactLogs.Store(redactLevelContent)

	tr := newAPILogTransport(rcRoundTripFunc(func(_ *http.Request) (*http.Response, error) {
		return nil, errors.New("proxy-secret-error-body")
	}), rootAPI.WithFields(logrus.Fields{"prefix": apiLogPrefix}))
	tr.redactLogs = &redactLogs

	req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://rc.example.org/api/v1/chat.search", nil)

	resp, _ := tr.RoundTrip(req)
	if resp != nil && resp.Body != nil {
		resp.Body.Close()
	}

	if strings.Contains(apiBuf.String(), "proxy-secret-error-body") || !strings.Contains(apiBuf.String(), "[redacted,") {
		t.Fatalf("apiLogTransport did not redact error:\n%s", apiBuf.String())
	}
}

type rcRoundTripFunc func(*http.Request) (*http.Response, error)

func (f rcRoundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}
