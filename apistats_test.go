package rocketchatclient

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type apiStatsRoundTripFunc func(*http.Request) (*http.Response, error)

func (f apiStatsRoundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestClientAPIStatsNilAndZero(t *testing.T) {
	var nilClient *Client
	if got := nilClient.APIStats(); got != (APIStats{}) {
		t.Fatalf("nil Client.APIStats() = %+v, want zero", got)
	}

	c := &Client{}
	if got := c.APIStats(); got != (APIStats{}) {
		t.Fatalf("zero Client.APIStats() = %+v, want zero", got)
	}
}

func TestAPILogTransportRecordsAPIStats(t *testing.T) {
	_, rootAPILogger := newLoggers()
	apiLogger := rootAPILogger.WithField("prefix", "test")

	c := &Client{}
	errNet := errors.New("connection refused")

	var seq atomic.Int32

	fake := apiStatsRoundTripFunc(func(_ *http.Request) (*http.Response, error) {
		time.Sleep(2 * time.Millisecond)

		switch seq.Add(1) {
		case 1:
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("{}"))}, nil
		case 2:
			return &http.Response{StatusCode: http.StatusUnauthorized, Body: io.NopCloser(strings.NewReader("{}"))}, nil
		case 3:
			return &http.Response{StatusCode: http.StatusTooManyRequests, Body: io.NopCloser(strings.NewReader("{}"))}, nil
		case 4:
			return &http.Response{StatusCode: http.StatusBadGateway, Body: io.NopCloser(strings.NewReader("{}"))}, nil
		default:
			return nil, errNet
		}
	})

	rt := newAPILogTransport(fake, apiLogger, &c.apiStats)

	for i := range 5 {
		req, err := http.NewRequest(http.MethodGet, "https://rc.example.com/api/v1/me", http.NoBody)
		if err != nil {
			t.Fatalf("NewRequest: %v", err)
		}

		resp, rtErr := rt.RoundTrip(req)
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}

		if i == 4 && !errors.Is(rtErr, errNet) {
			t.Fatalf("call 5 error = %v, want %v", rtErr, errNet)
		}
	}

	got := c.APIStats()
	if got.Calls != 5 || got.Errors != 4 || got.RateLimits != 1 || got.TotalMs < 5 {
		t.Fatalf("unexpected APIStats: %+v", got)
	}
}

func TestAPILogTransportAPIStatsConcurrent(t *testing.T) {
	_, rootAPILogger := newLoggers()
	apiLogger := rootAPILogger.WithField("prefix", "test")

	c := &Client{}
	fake := apiStatsRoundTripFunc(func(_ *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("{}"))}, nil
	})
	rt := newAPILogTransport(fake, apiLogger, &c.apiStats)

	var wg sync.WaitGroup

	for range 4 {
		wg.Go(func() {
			for range 25 {
				req, _ := http.NewRequest(http.MethodGet, "https://rc.example.com/api/v1/info", http.NoBody)

				resp, err := rt.RoundTrip(req)
				if err == nil && resp != nil && resp.Body != nil {
					_ = resp.Body.Close()
				}

				_ = c.APIStats()
			}
		})
	}

	wg.Wait()

	got := c.APIStats()
	if got.Calls != 100 || got.Errors != 0 || got.RateLimits != 0 {
		t.Fatalf("unexpected concurrent APIStats: %+v", got)
	}
}
