package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/scipulse/scipulse/services/common-go/config"
	"github.com/scipulse/scipulse/services/common-go/obs"
	"github.com/scipulse/scipulse/services/harvester-go/internal/cache"
	"github.com/scipulse/scipulse/services/harvester-go/internal/metrics"
	"github.com/scipulse/scipulse/services/harvester-go/internal/ratelimit"
	"github.com/scipulse/scipulse/services/harvester-go/internal/replay"
	"github.com/scipulse/scipulse/services/harvester-go/internal/state"
)

func TestMetricsRegisteredAndServed(t *testing.T) {
	reg := obs.NewRegistry()
	m := metrics.New(reg)
	now := time.Unix(1794571200, 0).UTC()

	m.IncFetched("openalex")
	m.IncValid("openalex")
	m.IncDLQ("arxiv", "parse_error")
	m.IncHTTPRequest("openalex", 200)
	m.SetBudgetRemaining("openalex", 999)
	m.IncCacheHit("arxiv")
	m.ObserveProduceLatency("raw.papers.openalex", 25*time.Millisecond)
	m.SetLastSuccess("openalex", "default", now)
	m.SetRegistryProjects("active", 3)

	mux := obs.NewMux(reg, map[string]obs.HealthCheck{
		"state": func(context.Context) error { return nil },
	})

	healthReq := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	healthRec := httptest.NewRecorder()
	mux.ServeHTTP(healthRec, healthReq)
	if healthRec.Code != http.StatusOK {
		t.Fatalf("expected /healthz 200, got %d", healthRec.Code)
	}

	metricsReq := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	metricsRec := httptest.NewRecorder()
	mux.ServeHTTP(metricsRec, metricsReq)
	if metricsRec.Code != http.StatusOK {
		t.Fatalf("expected /metrics 200, got %d", metricsRec.Code)
	}

	body := metricsRec.Body.String()
	expected := []string{
		"harvester_fetched_total",
		"harvester_valid_total",
		"harvester_dlq_total",
		"harvester_http_requests_total",
		"harvester_budget_remaining",
		"harvester_cache_hits_total",
		"harvester_produce_latency_seconds",
		"harvester_last_success_timestamp_seconds",
		"harvester_registry_projects",
	}
	for _, name := range expected {
		if !strings.Contains(body, name) {
			t.Errorf("missing expected metric %q in /metrics output", name)
		}
	}
}

func TestBuildSourcesAndSplitCSV(t *testing.T) {
	cfg := appConfig{
		OpenAlexBaseURL:     "https://api.openalex.org",
		OpenAlexDailyBudget: 1000,
		OpenAlexRateLimit:   5,
		ArxivBaseURL:        "https://export.arxiv.org/oai2",
		ArxivSets:           "cs, physics:hep-ex",
		ArxivPoliteDelay:    3 * time.Second,
	}
	srcs, err := buildSources(
		splitCSV("openalex, arxiv"),
		cfg,
		cache.NewDiskCache(t.TempDir()),
		ratelimit.NewBudgetTracker(state.NewMemoryStore()),
		nil,
		nil,
		true,
	)
	if err != nil {
		t.Fatalf("buildSources failed: %v", err)
	}
	if len(srcs) != 2 || srcs[0].Name() != "openalex" || srcs[1].Name() != "arxiv" {
		t.Fatalf("unexpected sources: %+v", srcs)
	}

	if _, err := buildSources([]string{"unknown"}, cfg, nil, nil, nil, nil, true); err == nil {
		t.Fatal("expected error for unknown source")
	}
}

func TestResolveDSNPrefersHarvesterVariable(t *testing.T) {
	if got := resolveDSN("postgres://a", "postgres://b"); got != "postgres://a" {
		t.Fatalf("HARVESTER_DB_DSN must win, got %q", got)
	}
	if got := resolveDSN("", " postgres://b "); got != "postgres://b" {
		t.Fatalf("DATABASE_URL must be the fallback, got %q", got)
	}
	if got := resolveDSN("", ""); got != "" {
		t.Fatalf("no DSN must stay empty, got %q", got)
	}
}

func TestResolveMetricsAddr(t *testing.T) {
	if got := resolveMetricsAddr("", ":8082", ":8082"); got != ":8082" {
		t.Fatalf("HTTP_ADDR alias not used: %q", got)
	}
	if got := resolveMetricsAddr(":9999", ":8084", ":9999"); got != ":9999" {
		t.Fatalf("explicit HARVESTER_METRICS_ADDR must win: %q", got)
	}
	if got := resolveMetricsAddr("", "", ":8082"); got != ":8082" {
		t.Fatalf("default must be kept: %q", got)
	}
}

func TestRunRequiresStateDatabaseOutsideOffline(t *testing.T) {
	t.Setenv("HARVESTER_DB_DSN", "")
	t.Setenv("DATABASE_URL", "")
	err := run([]string{"--sources=openalex"})
	if err == nil || !strings.Contains(err.Error(), "state database is required") {
		t.Fatalf("expected a hard error without a state DSN outside --offline, got %v", err)
	}
}

func TestParseSourcesAcceptsKnownNamesOnly(t *testing.T) {
	got, err := parseSources(" openalex, arxiv ,inspire,github,gharchive,zenodo")
	if err != nil {
		t.Fatalf("known sources rejected: %v", err)
	}
	if len(got) != 6 || got[0] != "openalex" || got[5] != "zenodo" {
		t.Fatalf("unexpected parse: %v", got)
	}
	for _, bad := range []string{"openalex,unknown", "", " , "} {
		if _, err := parseSources(bad); err == nil {
			t.Errorf("parseSources(%q) must fail", bad)
		}
	}
}

func TestParseUntil(t *testing.T) {
	got, err := parseUntil("2026-12-02T03:00:00+03:00")
	if err != nil {
		t.Fatalf("valid RFC3339 rejected: %v", err)
	}
	if !got.Equal(time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC)) || got.Location() != time.UTC {
		t.Fatalf("want the instant in UTC, got %v", got)
	}
	if zero, err := parseUntil("  "); err != nil || !zero.IsZero() {
		t.Fatalf("empty --until means no bound: %v %v", zero, err)
	}
	if _, err := parseUntil("2026-12-02"); err == nil {
		t.Fatal("a date without time is not RFC3339")
	}
}

func TestRunRejectsUnknownSourceBeforeConnecting(t *testing.T) {
	if err := run([]string{"--sources", "openalex,nope", "--offline"}); err == nil {
		t.Fatal("unknown source must fail the run")
	}
}

func TestUntilFromFlagsIgnoresInvalidValueOffline(t *testing.T) {
	got, err := untilFromFlags(true, "мусор")
	if err != nil {
		t.Fatalf("--offline must ignore --until entirely, got %v", err)
	}
	if !got.IsZero() {
		t.Fatalf("--offline must have no bound, got %v", got)
	}
}

func TestUntilFromFlagsRejectsInvalidValueOnline(t *testing.T) {
	if _, err := untilFromFlags(false, "мусор"); err == nil {
		t.Fatal("an invalid --until outside --offline must be an error")
	}
}

func TestParseUntilIsUTC(t *testing.T) {
	got, err := parseUntil("2026-03-01T12:00:00+03:00")
	if err != nil {
		t.Fatalf("parseUntil: %v", err)
	}
	if got.Location() != time.UTC || got.Hour() != 9 {
		t.Fatalf("want 09:00 UTC, got %v (%v)", got, got.Location())
	}
	if empty, err := parseUntil("  "); err != nil || !empty.IsZero() {
		t.Fatalf("empty --until must mean no bound, got %v, %v", empty, err)
	}
}

func TestStatePoolConfig(t *testing.T) {
	const dsn = "postgres://u:p@localhost:5432/db"
	cfg, err := statePoolConfig(dsn, 4)
	if err != nil {
		t.Fatalf("statePoolConfig: %v", err)
	}
	if cfg.MaxConns != 4 {
		t.Fatalf("MaxConns = %d, want 4", cfg.MaxConns)
	}
	for _, n := range []int{0, -1} {
		if _, err := statePoolConfig(dsn, n); err == nil || !strings.Contains(err.Error(), "HARVESTER_DB_MAX_CONNS") {
			t.Fatalf("maxConns %d: err = %v, want HARVESTER_DB_MAX_CONNS error", n, err)
		}
	}
	if _, err := statePoolConfig("not a dsn ://", 4); err == nil {
		t.Fatal("bad dsn: want error")
	}
}

func TestDBMaxConnsEnv(t *testing.T) {
	var cfg appConfig
	t.Setenv("HARVESTER_DB_MAX_CONNS", "")
	if err := config.Load(&cfg); err != nil {
		t.Fatalf("default: %v", err)
	}
	if cfg.DBMaxConns != 4 {
		t.Fatalf("default DBMaxConns = %d, want 4", cfg.DBMaxConns)
	}
	t.Setenv("HARVESTER_DB_MAX_CONNS", "abc")
	if err := config.Load(&appConfig{}); err == nil {
		t.Fatal("non-numeric HARVESTER_DB_MAX_CONNS: want config error")
	}
}

func TestReplayDLQRejectsUnknownReason(t *testing.T) {
	err := runReplayDLQ([]string{"--reason", "no_such_code", "--since", "2026-01-01T00:00:00Z"})
	var ue *usageError
	if !errors.As(err, &ue) {
		t.Fatalf("err = %v, want usageError (exit code 2)", err)
	}
	for _, code := range replay.KnownReasons() {
		if !strings.Contains(err.Error(), code) {
			t.Fatalf("message %q does not list known reason %q", err, code)
		}
	}
	if err := checkReplayReason("bad_doi"); err != nil {
		t.Fatalf("known reason rejected: %v", err)
	}
}
