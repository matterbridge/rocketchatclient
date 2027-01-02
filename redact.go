package rocketchatclient

import (
	"errors"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
)

const (
	redactLevelOff     int32 = 0
	redactLevelContent int32 = 1
	redactLevelUsers   int32 = 2
	redactLevelAll     int32 = 3

	maxNonJSONErrorBodyLen = 256
)

func parseRedactLogLevel(level string) (int32, bool) {
	norm := strings.ToLower(strings.TrimSpace(level))
	switch norm {
	case "", "off":
		return redactLevelOff, true
	case "content":
		return redactLevelContent, true
	case "users":
		return redactLevelUsers, true
	case "all":
		return redactLevelAll, true
	}

	if len(norm) >= 4 {
		b, err := strconv.ParseBool(norm)
		if err == nil {
			if b {
				return redactLevelContent, true
			}

			return redactLevelOff, true
		}
	}

	// Fail safe to strictest level so a typo never leaks more than intended.
	return redactLevelAll, false
}

func redactLevelFromAtomic(a *atomic.Int32) int32 {
	if a == nil {
		return redactLevelOff
	}

	return a.Load()
}

func redactPayloadBytes(n int) string {
	if n < 0 {
		n = 0
	}

	return "[redacted, " + strconv.Itoa(n) + "B]"
}

func sanitizeURLString(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		if idx := strings.IndexAny(raw, "?#"); idx >= 0 {
			return raw[:idx]
		}

		return raw
	}

	u.RawQuery = ""
	u.Fragment = ""

	return u.String()
}

// sanitizeRequestError strips query strings and fragments from *url.Error so
// query parameters (such as searchText) never leak in error logs.
func sanitizeRequestError(err error) error {
	if err == nil {
		return nil
	}

	urlErr, ok := errors.AsType[*url.Error](err)
	if !ok || urlErr == nil {
		return err
	}

	cleanURL := sanitizeURLString(urlErr.URL)
	if cleanURL == urlErr.URL {
		return err
	}

	cp := *urlErr
	cp.URL = cleanURL

	return &cp
}

func truncateErrorBody(body []byte) string {
	s := strings.TrimSpace(string(body))
	if len(s) > maxNonJSONErrorBodyLen {
		return s[:maxNonJSONErrorBodyLen] + "..."
	}

	return s
}

func redactErrValue(level int32, err error) error {
	if err == nil {
		return nil
	}

	if level >= redactLevelContent {
		return errors.New(redactPayloadBytes(len(err.Error())))
	}

	return sanitizeRequestError(err)
}

func (c *Client) redactLevel() int32 {
	if c == nil {
		return redactLevelOff
	}

	return c.redactLogs.Load()
}

func (c *Client) redactErr(err error) error {
	return redactErrValue(c.redactLevel(), err)
}

// SetRedactMessageLogs configures sensitive log redaction ("off", "content",
// "users", "all"; boolean aliases "false"/"true" are also accepted). Invalid
// non-empty values log a warning and fail safe to "all".
func (c *Client) SetRedactMessageLogs(level string) {
	if c == nil {
		return
	}

	parsed, ok := parseRedactLogLevel(level)
	c.redactLogs.Store(parsed)

	if !ok && c.logger != nil {
		c.logger.Warnf("Failed to parse specified redact-message-logs level '%s': defaulting to 'all'", level)
	}
}
