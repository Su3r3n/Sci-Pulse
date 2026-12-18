package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/scipulse/scipulse/services/loadgen-go/internal/gen"
)

func newMux(t *testing.T) (*http.ServeMux, *gen.Engine) {
	t.Helper()
	e := gen.New(gen.Config{}, nopProducer{}, nopEncoder{}, nil, nil, nil)
	mux := http.NewServeMux()
	Register(mux, e, time.Second, slog.New(slog.NewTextHandler(&strings.Builder{}, nil)))
	return mux, e
}

type nopProducer struct{}

func (nopProducer) Produce([]byte, func(error)) {}
func (nopProducer) Flush(context.Context) error { return nil }

type nopEncoder struct{}

func (nopEncoder) Encode(gen.Event) ([]byte, error) { return nil, nil }

func do(mux *http.ServeMux, method, url string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(method, url, nil))
	return rec
}

func TestParseStressRequest(t *testing.T) {
	params := func(m map[string]string) func(string) string {
		return func(k string) string { return m[k] }
	}
	req, err := ParseStressRequest(params(map[string]string{"rate": "25000", "duration": "60s"}))
	if err != nil {
		t.Fatalf("valid request rejected: %v", err)
	}
	if req.Rate != 25000 || req.Duration != 60*time.Second || req.Profile != ProfileSteady {
		t.Fatalf("unexpected parse result: %+v", req)
	}
	bad := []map[string]string{
		{"duration": "60s"},
		{"rate": "0", "duration": "60s"},
		{"rate": "x", "duration": "60s"},
		{"rate": "10", "duration": "-1s"},
		{"rate": "10", "duration": "60s", "profile": "spiky"},
	}
	for _, b := range bad {
		if _, err := ParseStressRequest(params(b)); err == nil {
			t.Errorf("expected rejection for %v", b)
		}
	}
}

func TestStartConflictStopAndStatus(t *testing.T) {
	mux, e := newMux(t)
	defer e.Shutdown(context.Background())

	if rec := do(mux, http.MethodPost, "/api/v1/stress-test?rate=0&duration=60s"); rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid rate: %d, want 400", rec.Code)
	}

	rec := do(mux, http.MethodPost, "/api/v1/stress-test?rate=5000&duration=60s&profile=burst")
	if rec.Code != http.StatusAccepted {
		t.Fatalf("start: %d %s, want 202", rec.Code, rec.Body)
	}
	var info map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &info); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"run_id", "rate", "duration", "profile"} {
		if _, ok := info[k]; !ok {
			t.Errorf("202 body lacks %q: %v", k, info)
		}
	}

	if rec := do(mux, http.MethodPost, "/api/v1/stress-test?rate=10&duration=5s"); rec.Code != http.StatusConflict {
		t.Fatalf("second start: %d, want 409", rec.Code)
	}

	rec = do(mux, http.MethodGet, "/api/v1/status")
	var st map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &st); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"state", "run_id", "rate", "profile", "started_at", "sent", "errors", "offered_rate", "achieved_rate"} {
		if _, ok := st[k]; !ok {
			t.Errorf("status lacks %q: %v", k, st)
		}
	}
	if st["state"] != "running" || st["run_id"] != info["run_id"] {
		t.Fatalf("status %v does not match started run %v", st, info)
	}

	if rec := do(mux, http.MethodDelete, "/api/v1/stress-test"); rec.Code != http.StatusOK {
		t.Fatalf("delete: %d, want 200", rec.Code)
	}
	json.Unmarshal(do(mux, http.MethodGet, "/api/v1/status").Body.Bytes(), &st)
	if st["state"] != "idle" {
		t.Fatalf("state %v after DELETE, want idle", st["state"])
	}
	// DELETE without a run is an idempotent 200.
	rec = do(mux, http.MethodDelete, "/api/v1/stress-test")
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"stopped":false`) {
		t.Fatalf("idle delete: %d %s", rec.Code, rec.Body)
	}
	// A new run is possible after the stop.
	if rec := do(mux, http.MethodPost, "/api/v1/stress-test?rate=10&duration=5s"); rec.Code != http.StatusAccepted {
		t.Fatalf("restart: %d", rec.Code)
	}
}
