package source

// Tests for the INSPIRE source (C3), written before the implementation from
// docs/plans/wave2-s3-round3-spec.md, section 1 "C3" and section 4 "INSPIRE".
//
// Assumed API (mirrors ArxivSource / OpenAlexSource):
//
//	type InspireConfig struct {
//		BaseURL         string        // default https://inspirehep.net/api; requests go to {BaseURL}/literature
//		Query           string        // general query, default "primarch hep-ex"
//		PageSize        int           // default 25 (was 100; H3 live: 100 hits reached 32 MB, OOM at 128m)
//		PoliteDelay     time.Duration // min 1s: 0 or anything lower still means 1s
//		InitialLookback time.Duration // first run without cursor: du >= Now()-InitialLookback (default 168h)
//		Offline         bool
//		HTTPClient      *http.Client
//		Cache           cache.Store
//		Metrics         *metrics.Metrics
//		Logger          *slog.Logger
//		Now             func() time.Time
//	}
//	func NewInspireSource(cfg InspireConfig) *InspireSource
//	Name() == "inspire", OrderedCursor() == false

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/scipulse/scipulse/services/harvester-go/internal/cache"
	"github.com/scipulse/scipulse/services/harvester-go/internal/metrics"
)

// inspirePage builds an /api/literature response with the given control numbers and optional links.next.
func inspirePage(total int, next string, cns ...int) string {
	hits := make([]string, 0, len(cns))
	for _, cn := range cns {
		hits = append(hits, fmt.Sprintf(`{"id":"%d","created":"2026-11-01T00:00:00+00:00","updated":"2026-11-%02dT10:00:00.123456+00:00",`+
			`"metadata":{"control_number":%d,"titles":[{"title":"Paper %d"}],"authors":[{"full_name":"Doe, Jane"}],"earliest_date":"2026-11-01"}}`,
			cn, 10+cn%10, cn, cn))
	}
	links := `{"self":"x"}`
	if next != "" {
		links = fmt.Sprintf(`{"self":"x","next":%q}`, next)
	}
	return fmt.Sprintf(`{"hits":{"hits":[%s],"total":%d},"links":%s}`, strings.Join(hits, ","), total, links)
}

func newTestInspire(baseURL string, mod func(*InspireConfig)) *InspireSource {
	cfg := InspireConfig{
		BaseURL: baseURL,
		Metrics: metrics.New(prometheus.NewRegistry()),
		Now:     func() time.Time { return time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC) },
	}
	if mod != nil {
		mod(&cfg)
	}
	return NewInspireSource(cfg)
}

func fetchAll(t *testing.T, src *InspireSource, job Job) []RawRecord {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	ch, err := src.Fetch(ctx, job)
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	return collectRecords(t, ch)
}

func countErr(recs []RawRecord) int {
	n := 0
	for _, r := range recs {
		if r.Err != nil {
			n++
		}
	}
	return n
}

func TestInspireNameAndUnorderedCursor(t *testing.T) {
	src := newTestInspire("http://127.0.0.1:1", nil)
	if src.Name() != "inspire" {
		t.Fatalf("Name() = %q, want inspire", src.Name())
	}
	if src.OrderedCursor() {
		t.Fatal("inspire must not report an ordered cursor")
	}
	if IsOrdered(src) {
		t.Fatal("IsOrdered(inspire) must be false")
	}
}

func TestInspireFollowsLinksNextAndStopsWithoutIt(t *testing.T) {
	var calls atomic.Int32
	var srvURL string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/literature" && r.URL.Path != "/api/literature/" {
			t.Errorf("unexpected path %q", r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		switch calls.Add(1) {
		case 1:
			q := r.URL.Query()
			if q.Get("size") != "25" {
				t.Errorf("size = %q, want 25 (default)", q.Get("size"))
			}
			if q.Get("fields") == "" {
				t.Error("fields must be set")
			}
			_, _ = w.Write([]byte(inspirePage(2, srvURL+"/api/literature?q=x&size=25&page=2", 1)))
		case 2:
			if r.URL.Query().Get("page") != "2" {
				t.Errorf("second request must follow links.next, got %s", r.URL.RawQuery)
			}
			_, _ = w.Write([]byte(inspirePage(2, "", 2)))
		default:
			t.Errorf("request after the last page (no links.next): %s", r.URL)
			_, _ = w.Write([]byte(inspirePage(2, "")))
		}
	}))
	defer srv.Close()
	srvURL = srv.URL

	recs := fetchAll(t, newTestInspire(srv.URL+"/api", nil), Job{Since: "2026-11-01"})
	if calls.Load() != 2 {
		t.Fatalf("expected 2 requests, got %d", calls.Load())
	}
	if len(recs) != 2 || countErr(recs) != 0 {
		t.Fatalf("expected 2 records without error, got %+v", recs)
	}
	if recs[0].ID != "1" || recs[1].ID != "2" {
		t.Fatalf("ID must be control_number: %q, %q", recs[0].ID, recs[1].ID)
	}
	if recs[0].Source != "inspire" {
		t.Fatalf("Source = %q, want inspire", recs[0].Source)
	}
	if recs[1].Cursor != "2026-11-12T10:00:00.123456+00:00" {
		t.Fatalf("Cursor must be hit.updated, got %q", recs[1].Cursor)
	}
	// Body is the whole hit.
	var hit struct {
		ID       string `json:"id"`
		Metadata struct {
			ControlNumber int `json:"control_number"`
		} `json:"metadata"`
	}
	if err := json.Unmarshal(recs[0].Body, &hit); err != nil || hit.Metadata.ControlNumber != 1 || hit.ID != "1" {
		t.Fatalf("Body must be the whole hit JSON: %s (%v)", recs[0].Body, err)
	}
}

func TestInspireQueryAddsDuFromCursor(t *testing.T) {
	cases := []struct {
		name  string
		since string
		want  string
	}{
		{"date", "2026-11-01", "du >= 2026-11-01"},
		{"hit.updated", "2026-11-20T10:00:00.123456+00:00", "du >= 2026-11-20"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var gotQ string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotQ = r.URL.Query().Get("q")
				_, _ = w.Write([]byte(inspirePage(0, "")))
			}))
			defer srv.Close()
			fetchAll(t, newTestInspire(srv.URL+"/api", nil), Job{Since: tc.since})
			if !strings.Contains(gotQ, tc.want) {
				t.Fatalf("q = %q, want it to contain %q", gotQ, tc.want)
			}
			if !strings.Contains(gotQ, "primarch hep-ex") {
				t.Fatalf("general job must use the default query primarch hep-ex, q = %q", gotQ)
			}
		})
	}
}

func TestInspireFirstRunUsesInitialLookback(t *testing.T) {
	var gotQ string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotQ = r.URL.Query().Get("q")
		_, _ = w.Write([]byte(inspirePage(0, "")))
	}))
	defer srv.Close()
	// Now = 2026-12-07 12:00 UTC, default lookback 168h -> 2026-11-30.
	fetchAll(t, newTestInspire(srv.URL+"/api", nil), Job{})
	if !strings.Contains(gotQ, "du >= 2026-11-30") {
		t.Fatalf("first run without cursor must use now-168h, q = %q", gotQ)
	}
}

func TestInspireProjectQueryFromKeywordsAndTopics(t *testing.T) {
	var gotQ string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotQ = r.URL.Query().Get("q")
		_, _ = w.Write([]byte(inspirePage(0, "")))
	}))
	defer srv.Close()
	fetchAll(t, newTestInspire(srv.URL+"/api", nil), Job{Project: "root", Keywords: []string{"ROOT"}, Topics: []string{"RNTuple"}, Since: "2026-11-01"})
	for _, want := range []string{`"ROOT"`, `"RNTuple"`, " or ", "du >= 2026-11-01"} {
		if !strings.Contains(gotQ, want) {
			t.Fatalf("q = %q, want it to contain %q", gotQ, want)
		}
	}
	if strings.Contains(gotQ, "primarch") {
		t.Fatalf("project query must not use the default query, q = %q", gotQ)
	}
}

// Requests are at least 1 s apart, also when the configured delay is 0 or lower than 1 s.
func TestInspireRateIsAtLeastOneSecond(t *testing.T) {
	for _, delay := range []time.Duration{0, 10 * time.Millisecond} {
		t.Run(delay.String(), func(t *testing.T) {
			var mu sync.Mutex
			var stamps []time.Time
			var srvURL string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				stamps = append(stamps, time.Now())
				n := len(stamps)
				mu.Unlock()
				next := ""
				if n < 3 {
					next = fmt.Sprintf("%s/api/literature?page=%d", srvURL, n+1)
				}
				_, _ = w.Write([]byte(inspirePage(3, next, n)))
			}))
			defer srv.Close()
			srvURL = srv.URL

			recs := fetchAll(t, newTestInspire(srv.URL+"/api", func(c *InspireConfig) { c.PoliteDelay = delay }), Job{Since: "2026-11-01"})
			if len(recs) != 3 || countErr(recs) != 0 {
				t.Fatalf("expected 3 records, got %+v", recs)
			}
			mu.Lock()
			defer mu.Unlock()
			for i := 1; i < len(stamps); i++ {
				if gap := stamps[i].Sub(stamps[i-1]); gap < time.Second-20*time.Millisecond {
					t.Fatalf("PoliteDelay=%s: gap between requests %d and %d is %s, want >= 1s", delay, i, i+1, gap)
				}
			}
		})
	}
}

func TestInspireRetryAfterThenSuccess(t *testing.T) {
	for _, status := range []int{http.StatusTooManyRequests, http.StatusServiceUnavailable} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if calls.Add(1) == 1 {
					w.Header().Set("Retry-After", "0")
					w.WriteHeader(status)
					return
				}
				_, _ = w.Write([]byte(inspirePage(1, "", 7)))
			}))
			defer srv.Close()
			recs := fetchAll(t, newTestInspire(srv.URL+"/api", nil), Job{Since: "2026-11-01"})
			if calls.Load() != 2 {
				t.Fatalf("expected one retry after %d, got %d requests", status, calls.Load())
			}
			if len(recs) != 1 || recs[0].Err != nil || recs[0].ID != "7" {
				t.Fatalf("expected the record after the retry, got %+v", recs)
			}
		})
	}
}

// 429 is retried at most 5 times; after that the pass ends with a terminal Err.
func TestInspire429RetriesExhaustedIsTerminal(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Retry-After", "0")
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer srv.Close()
	recs := fetchAll(t, newTestInspire(srv.URL+"/api", nil), Job{Since: "2026-11-01"})
	if len(recs) != 1 || recs[0].Err == nil {
		t.Fatalf("exhausted 429 retries must end with one terminal Err, got %+v", recs)
	}
	// "не больше 5 раз, как в arXiv": arXiv makes 1 request + 5 retries = 6.
	if n := calls.Load(); n < 5 || n > 6 {
		t.Fatalf("expected 5 retries (5..6 requests), got %d requests", n)
	}
}

func TestInspireHTTP500IsTerminal(t *testing.T) {
	var calls atomic.Int32
	var srvURL string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			_, _ = w.Write([]byte(inspirePage(2, srvURL+"/api/literature?page=2", 1)))
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()
	srvURL = srv.URL
	recs := fetchAll(t, newTestInspire(srv.URL+"/api", nil), Job{Since: "2026-11-01"})
	if calls.Load() != 2 {
		t.Fatalf("500 must not be retried: %d requests", calls.Load())
	}
	if len(recs) != 2 || recs[0].Err != nil || recs[0].ID != "1" {
		t.Fatalf("expected 1 record then a terminal Err, got %+v", recs)
	}
	if recs[1].Err == nil || !strings.Contains(recs[1].Err.Error(), "500") {
		t.Fatalf("last record must carry the HTTP 500 error, got %+v", recs[1])
	}
}

// total > 10000 is beyond INSPIRE deep pagination: the pass ends with Err (the cursor does not move).
func TestInspireTotalOver10000IsTerminal(t *testing.T) {
	var calls atomic.Int32
	var srvURL string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_, _ = w.Write([]byte(inspirePage(10001, srvURL+"/api/literature?page=2", 1)))
	}))
	defer srv.Close()
	srvURL = srv.URL
	recs := fetchAll(t, newTestInspire(srv.URL+"/api", nil), Job{Since: "2026-11-01"})
	if len(recs) == 0 || recs[len(recs)-1].Err == nil || countErr(recs) != 1 {
		t.Fatalf("total > 10000 must end the pass with exactly one terminal Err (last), got %+v", recs)
	}
	if calls.Load() != 1 {
		t.Fatalf("pagination must stop on total > 10000, got %d requests", calls.Load())
	}
}

func TestInspireTotalExactly10000IsAllowed(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(inspirePage(10000, "", 1)))
	}))
	defer srv.Close()
	recs := fetchAll(t, newTestInspire(srv.URL+"/api", nil), Job{Since: "2026-11-01"})
	if len(recs) != 1 || countErr(recs) != 0 {
		t.Fatalf("total == 10000 is within the limit, got %+v", recs)
	}
}

func TestInspireOfflineReadsPagesAndCorruptPageIsParseError(t *testing.T) {
	diskCache := cache.NewDiskCache(t.TempDir())
	if err := diskCache.Put("inspire", "page-1", []byte(inspirePage(2, "", 1, 2))); err != nil {
		t.Fatal(err)
	}
	if err := diskCache.Put("inspire", "page-2", []byte(`{"hits":{"hits":[{"id":"9","metadata":{"control_n`)); err != nil {
		t.Fatal(err)
	}
	src := NewInspireSource(InspireConfig{Offline: true, Cache: diskCache, Metrics: metrics.New(prometheus.NewRegistry())})
	recs := fetchAll(t, src, Job{})
	var ok, parseErr int
	for _, r := range recs {
		switch {
		case r.Err != nil:
			t.Fatalf("offline corrupt page must be a ParseError record, not Err: %+v", r)
		case r.ParseError != nil:
			parseErr++
		default:
			ok++
		}
	}
	if ok != 2 || parseErr != 1 {
		t.Fatalf("expected 2 records and 1 ParseError, got ok=%d parse=%d (%+v)", ok, parseErr, recs)
	}
}
