package source

// H2 (live run on the owner's stand, 2026-12-15): Zenodo answered a search in 3-30 s and once with
// 504 after 60 s; a client timeout or a 504 failed the whole zenodo pass. 502, 504 and request
// timeouts are now retried like 429/503; other statuses and a cancelled context are not.

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/scipulse/scipulse/services/harvester-go/internal/ratelimit"
)

const zenodoEmptyPage = `{"hits": {"hits": [], "total": 0}, "links": {}}`

func newTestZenodo(t *testing.T, h http.HandlerFunc, clientTimeout time.Duration) *ZenodoSource {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	s := NewZenodoSource(ZenodoConfig{
		BaseURL:     srv.URL,
		PoliteDelay: time.Second,
		HTTPClient:  &http.Client{Timeout: clientTimeout},
	})
	s.limiter = ratelimit.NewTokenBucket(0, 1) // never blocks: no 1 s pause between attempts in tests
	s.timeoutRetryWait = 10 * time.Millisecond
	return s
}

func TestZenodoRetriesGatewayErrors(t *testing.T) {
	for _, code := range []int{http.StatusBadGateway, http.StatusGatewayTimeout, http.StatusServiceUnavailable, http.StatusTooManyRequests} {
		var calls int32
		s := newTestZenodo(t, func(w http.ResponseWriter, r *http.Request) {
			if atomic.AddInt32(&calls, 1) <= 2 {
				w.Header().Set("Retry-After", "0")
				w.WriteHeader(code)
				return
			}
			_, _ = w.Write([]byte(zenodoEmptyPage))
		}, 5*time.Second)
		body, err := s.getWithRetry(context.Background(), s.buildURL("q"))
		if err != nil {
			t.Fatalf("HTTP %d: want success after retries, got %v", code, err)
		}
		if string(body) != zenodoEmptyPage || atomic.LoadInt32(&calls) != 3 {
			t.Fatalf("HTTP %d: calls=%d body=%q", code, calls, body)
		}
	}
}

func TestZenodoRetriesTimeout(t *testing.T) {
	var calls int32
	s := newTestZenodo(t, func(w http.ResponseWriter, r *http.Request) {
		if atomic.AddInt32(&calls, 1) == 1 {
			select { // first answer is slower than the client timeout
			case <-time.After(2 * time.Second):
			case <-r.Context().Done():
			}
			return
		}
		_, _ = w.Write([]byte(zenodoEmptyPage))
	}, 200*time.Millisecond)
	body, err := s.getWithRetry(context.Background(), s.buildURL("q"))
	if err != nil {
		t.Fatalf("want success after a timed-out attempt, got %v", err)
	}
	if string(body) != zenodoEmptyPage || atomic.LoadInt32(&calls) != 2 {
		t.Fatalf("calls=%d body=%q", calls, body)
	}
}

func TestZenodoGivesUpAfterMaxRetries(t *testing.T) {
	var calls int32
	s := newTestZenodo(t, func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.Header().Set("Retry-After", "0")
		w.WriteHeader(http.StatusGatewayTimeout)
	}, 5*time.Second)
	_, err := s.getWithRetry(context.Background(), s.buildURL("q"))
	if err == nil || !strings.Contains(err.Error(), "504") {
		t.Fatalf("want a 504 error, got %v", err)
	}
	if got := atomic.LoadInt32(&calls); got != zenodoMaxRetries+1 {
		t.Fatalf("calls = %d, want %d", got, zenodoMaxRetries+1)
	}
}

func TestZenodoDoesNotRetryOtherStatuses(t *testing.T) {
	for _, code := range []int{http.StatusBadRequest, http.StatusNotFound, http.StatusInternalServerError} {
		var calls int32
		s := newTestZenodo(t, func(w http.ResponseWriter, r *http.Request) {
			atomic.AddInt32(&calls, 1)
			w.WriteHeader(code)
		}, 5*time.Second)
		if _, err := s.getWithRetry(context.Background(), s.buildURL("q")); err == nil {
			t.Fatalf("HTTP %d: want an error", code)
		}
		if got := atomic.LoadInt32(&calls); got != 1 {
			t.Fatalf("HTTP %d: calls = %d, want 1", code, got)
		}
	}
}

func TestZenodoCancelledContextIsNotRetried(t *testing.T) {
	var calls int32
	ctx, cancel := context.WithCancel(context.Background())
	s := newTestZenodo(t, func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		cancel()
		<-r.Context().Done()
	}, 5*time.Second)
	if _, err := s.getWithRetry(ctx, s.buildURL("q")); err == nil {
		t.Fatal("want an error for a cancelled context")
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("calls = %d, want 1", got)
	}
}
