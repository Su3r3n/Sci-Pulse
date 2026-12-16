package source

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/scipulse/scipulse/services/harvester-go/internal/metrics"
)

const ghFixtureDir = "testdata/gharchive"

var ghFixtureHours = []string{"2026-12-14-8", "2026-12-14-9", "2026-12-14-10"}

// ghServer serves the fixture hours; any other hour is 404. It counts requests.
func ghServer(t *testing.T) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		data, err := os.ReadFile(filepath.Join(ghFixtureDir, strings.TrimPrefix(r.URL.Path, "/")))
		if err != nil {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write(data)
	}))
	t.Cleanup(srv.Close)
	return srv, &hits
}

func ghTestSource(t *testing.T, baseURL string, now time.Time, edit func(*GHArchiveConfig)) *GHArchiveSource {
	t.Helper()
	cfg := GHArchiveConfig{
		BaseURL:  baseURL,
		CacheDir: t.TempDir(),
		Now:      func() time.Time { return now },
	}
	if edit != nil {
		edit(&cfg)
	}
	return NewGHArchiveSource(cfg)
}

func ghCollect(t *testing.T, src Source, job Job) []RawRecord {
	t.Helper()
	ch, err := src.Fetch(context.Background(), job)
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	var out []RawRecord
	for rec := range ch {
		out = append(out, rec)
	}
	return out
}

// ghExpected counts, independently of the source, the supported events of repos in one fixture hour
// and the unparsable lines.
func ghExpected(t *testing.T, hour string, repos map[string]bool) (events []string, bad int) {
	t.Helper()
	f, err := os.Open(filepath.Join(ghFixtureDir, hour+".json.gz"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := io.ReadAll(gz)
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		var ev struct {
			ID   string `json:"id"`
			Type string `json:"type"`
			Repo struct {
				Name string `json:"name"`
			} `json:"repo"`
		}
		if json.Unmarshal([]byte(line), &ev) != nil {
			bad++
			continue
		}
		if !ghArchiveEventTypes[ev.Type] || !repos[strings.ToLower(ev.Repo.Name)] {
			continue
		}
		events = append(events, ev.ID)
	}
	return events, bad
}

func ghSplit(recs []RawRecord) (events []RawRecord, bad []RawRecord, markers []string, fatal error) {
	for _, r := range recs {
		switch {
		case r.Err != nil:
			fatal = r.Err
		case r.Kind == ghArchiveKindHourEnd:
			markers = append(markers, r.Cursor)
		case r.ParseError != nil:
			bad = append(bad, r)
		default:
			events = append(events, r)
		}
	}
	return
}

func TestGHArchiveFiltersByReposAndReadsHoursInOrder(t *testing.T) {
	srv, _ := ghServer(t)
	now := time.Date(2026, 12, 14, 15, 30, 0, 0, time.UTC)
	src := ghTestSource(t, srv.URL, now, nil)

	// Upper case in the job, mixed case in the files: the comparison ignores case.
	repos := map[string]bool{"root-project/root": true}
	recs := ghCollect(t, src, Job{Source: "gharchive", Repos: []string{"ROOT-Project/Root"}, Since: "2026-12-14-07"})
	events, bad, markers, fatal := ghSplit(recs)
	if fatal != nil {
		t.Fatalf("fatal: %v", fatal)
	}
	var want []string
	wantBad := 0
	for _, h := range ghFixtureHours {
		ev, b := ghExpected(t, h, repos)
		want = append(want, ev...)
		wantBad += b
	}
	if len(want) < 50 {
		t.Fatalf("fixture too thin: %d expected events", len(want))
	}
	if len(events) != len(want) {
		t.Fatalf("events = %d, want %d", len(events), len(want))
	}
	for i, e := range events {
		if e.ID != want[i] {
			t.Fatalf("event %d id = %s, want %s", i, e.ID, want[i])
		}
		if e.Cursor != "" {
			t.Fatalf("event %s carries cursor %q; only hour_end may", e.ID, e.Cursor)
		}
		if strings.ToLower(string(e.Body)) == "" || !strings.Contains(strings.ToLower(string(e.Body)), `"name":"root-project/root"`) {
			t.Fatalf("event %s is from another repository: %s", e.ID, e.Body)
		}
	}
	if len(bad) != wantBad || wantBad != 1 {
		t.Fatalf("bad lines = %d (want %d, fixture has 1)", len(bad), wantBad)
	}
	// Hour 11 is a 404: the pass ends without an error and without a marker for it.
	wantMarkers := []string{"2026-12-14-08", "2026-12-14-09", "2026-12-14-10"}
	if strings.Join(markers, ",") != strings.Join(wantMarkers, ",") {
		t.Fatalf("markers = %v, want %v", markers, wantMarkers)
	}
	// Cursor strings must compare in time order for the runner.
	if !(markers[1] > markers[0] && markers[2] > markers[1]) {
		t.Fatalf("cursors do not sort in time order: %v", markers)
	}
	if !strings.HasPrefix(events[0].Kind, ghArchiveKindEventPrefix+"2026-12-14-8") {
		t.Fatalf("kind = %q, want source_hour 2026-12-14-8", events[0].Kind)
	}
}

func TestGHArchiveBadLineGoesToDLQAndFileContinues(t *testing.T) {
	srv, _ := ghServer(t)
	now := time.Date(2026, 12, 14, 15, 30, 0, 0, time.UTC)
	src := ghTestSource(t, srv.URL, now, nil)
	recs := ghCollect(t, src, Job{Repos: []string{"root-project/root"}, Since: "2026-12-14-08"}) // hour 9 and 10
	events, bad, markers, fatal := ghSplit(recs)
	if fatal != nil {
		t.Fatalf("fatal: %v", fatal)
	}
	if len(bad) != 1 || !strings.Contains(string(bad[0].Body), `"id":"broken"`) {
		t.Fatalf("bad = %+v, want the one broken line", bad)
	}
	if bad[0].Kind != ghArchiveKindEventPrefix+"2026-12-14-9" {
		t.Fatalf("bad line kind = %q", bad[0].Kind)
	}
	// Events after the broken line (i > 100) are still there.
	lastHour9 := ""
	for _, e := range events {
		if strings.HasPrefix(e.Kind, ghArchiveKindEventPrefix+"2026-12-14-9") {
			lastHour9 = e.ID
		}
	}
	if lastHour9 == "" || lastHour9 <= "5009"+"0100" {
		t.Fatalf("last hour-9 event %q is not after the broken line", lastHour9)
	}
	if len(markers) != 2 {
		t.Fatalf("markers = %v, want hours 9 and 10", markers)
	}
}

func TestGHArchiveNotPublishedHourEndsPassWithoutError(t *testing.T) {
	srv, hits := ghServer(t)
	now := time.Date(2026, 12, 14, 15, 30, 0, 0, time.UTC)

	// Hour 11 is a 404 on the server.
	src := ghTestSource(t, srv.URL, now, nil)
	recs := ghCollect(t, src, Job{Repos: []string{"root-project/root"}, Since: "2026-12-14-10"})
	if len(recs) != 0 {
		t.Fatalf("404 hour: got %d records (%+v), want none", len(recs), recs[0])
	}
	if hits.Load() != 1 {
		t.Fatalf("requests = %d, want 1", hits.Load())
	}

	// Current hour minus one and later are not requested at all.
	hits.Store(0)
	early := time.Date(2026, 12, 14, 11, 30, 0, 0, time.UTC) // newest readable hour is 9
	src = ghTestSource(t, srv.URL, early, nil)
	recs = ghCollect(t, src, Job{Repos: []string{"root-project/root"}, Since: "2026-12-14-09"})
	if len(recs) != 0 || hits.Load() != 0 {
		t.Fatalf("future hour: records=%d requests=%d, want 0 and 0", len(recs), hits.Load())
	}
}

func TestGHArchiveMaxHoursPerPass(t *testing.T) {
	srv, _ := ghServer(t)
	now := time.Date(2026, 12, 14, 15, 30, 0, 0, time.UTC)
	src := ghTestSource(t, srv.URL, now, func(c *GHArchiveConfig) { c.MaxHoursPerPass = 2 })
	_, _, markers, fatal := ghSplit(ghCollect(t, src, Job{Repos: []string{"root-project/root"}, Since: "2026-12-14-07"}))
	if fatal != nil {
		t.Fatal(fatal)
	}
	if strings.Join(markers, ",") != "2026-12-14-08,2026-12-14-09" {
		t.Fatalf("markers = %v, want two hours", markers)
	}
}

func TestGHArchiveInitialLookbackAndCache(t *testing.T) {
	srv, hits := ghServer(t)
	now := time.Date(2026, 12, 14, 15, 30, 0, 0, time.UTC)
	cacheDir := t.TempDir()
	mk := func() *GHArchiveSource {
		return ghTestSource(t, srv.URL, now, func(c *GHArchiveConfig) {
			c.CacheDir = cacheDir
			c.InitialLookback = 7 * time.Hour // 08:30 -> first hour 08
		})
	}
	_, _, markers, _ := ghSplit(ghCollect(t, mk(), Job{Repos: []string{"root-project/root"}}))
	if len(markers) != 3 || markers[0] != "2026-12-14-08" {
		t.Fatalf("markers = %v, want hours 8..10", markers)
	}
	first := hits.Load()
	for _, h := range ghFixtureHours {
		if _, err := os.Stat(filepath.Join(cacheDir, "live", "gharchive", h+".json.gz")); err != nil {
			t.Fatalf("hour %s not cached: %v", h, err)
		}
	}
	// A second pass over the same hours reads the disk cache: only the 404 probe of hour 11 hits the server.
	_, _, markers, _ = ghSplit(ghCollect(t, mk(), Job{Repos: []string{"root-project/root"}}))
	if len(markers) != 3 || hits.Load() != first+1 {
		t.Fatalf("second pass: markers=%v requests=%d (first pass %d)", markers, hits.Load(), first)
	}
}

func TestGHArchiveServerErrorIsFatalWithoutMarker(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer srv.Close()
	now := time.Date(2026, 12, 14, 15, 30, 0, 0, time.UTC)
	src := ghTestSource(t, srv.URL, now, nil)
	_, _, markers, fatal := ghSplit(ghCollect(t, src, Job{Repos: []string{"root-project/root"}, Since: "2026-12-14-07"}))
	if fatal == nil || len(markers) != 0 {
		t.Fatalf("fatal=%v markers=%v, want an error and no marker", fatal, markers)
	}
}

func TestGHArchiveNoReposReadsNothingOnline(t *testing.T) {
	srv, hits := ghServer(t)
	src := ghTestSource(t, srv.URL, time.Date(2026, 12, 14, 15, 30, 0, 0, time.UTC), nil)
	if recs := ghCollect(t, src, Job{Since: "2026-12-14-07"}); len(recs) != 0 || hits.Load() != 0 {
		t.Fatalf("records=%d requests=%d, want nothing", len(recs), hits.Load())
	}
}

func TestGHArchiveOfflineReadsFixturesInTimeOrder(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "gharchive"), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, h := range ghFixtureHours {
		data, err := os.ReadFile(filepath.Join(ghFixtureDir, h+".json.gz"))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "gharchive", h+".json.gz"), data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	src := NewGHArchiveSource(GHArchiveConfig{CacheDir: dir, Offline: true, BaseURL: "http://127.0.0.1:1"})
	events, bad, markers, fatal := ghSplit(ghCollect(t, src, Job{}))
	if fatal != nil {
		t.Fatal(fatal)
	}
	// Hour 10 sorts after hour 9 although "10" < "9" as text.
	if strings.Join(markers, ",") != "2026-12-14-08,2026-12-14-09,2026-12-14-10" || len(bad) != 1 || len(events) == 0 {
		t.Fatalf("markers=%v bad=%d events=%d", markers, len(bad), len(events))
	}
	// With repositories the offline run filters too.
	src = NewGHArchiveSource(GHArchiveConfig{CacheDir: dir, Offline: true})
	filtered, _, _, _ := ghSplit(ghCollect(t, src, Job{Repos: []string{"scikit-hep/awkward"}}))
	if len(filtered) == 0 || len(filtered) >= len(events) {
		t.Fatalf("filtered = %d of %d", len(filtered), len(events))
	}
}

func TestGHArchivePacerSleepsGapOverSpeed(t *testing.T) {
	p := newGHArchivePacer(1000)
	t0 := time.Date(2026, 12, 14, 8, 0, 0, 0, time.UTC)
	start := time.Now()
	for _, off := range []time.Duration{0, 10 * time.Second, 10 * time.Second, 5 * time.Second} { // gaps 0, 10s, 0, backwards
		if err := p.wait(context.Background(), t0.Add(off)); err != nil {
			t.Fatal(err)
		}
	}
	if d := time.Since(start); d < 8*time.Millisecond || d > 2*time.Second {
		t.Fatalf("slept %s, want about 10ms", d)
	}
	if err := newGHArchivePacer(0).wait(context.Background(), t0); err != nil {
		t.Fatal(err)
	}
}

func TestLineReaderLongLineAndNoTrailingNewline(t *testing.T) {
	in := "short\n" + strings.Repeat("x", 100) + "\r\nlast"
	lr := newLineReader(strings.NewReader(in), 32)
	type got struct {
		s    string
		long bool
	}
	var out []got
	for {
		line, long, err := lr.next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, got{string(line), long})
	}
	if len(out) != 3 || out[0] != (got{"short", false}) || !out[1].long || len(out[1].s) != 32 || out[2] != (got{"last", false}) {
		t.Fatalf("lines = %+v", out)
	}
}

// The reader holds one line at a time: a gzip stream of about 60 MB of text, produced on the fly through a
// pipe (it never exists as a whole), is read with a buffer that stays small. The pipe makes the writer
// wait for the reader, so a reader that tried to load everything would block or grow without bound.
func TestGHArchiveStreamsLargeGzipLineByLine(t *testing.T) {
	const lines = 400_000
	pr, pw := io.Pipe()
	go func() {
		gz := gzip.NewWriter(pw)
		var b bytes.Buffer
		for i := 0; i < lines; i++ {
			b.Reset()
			fmt.Fprintf(&b, `{"id":"%d","type":"WatchEvent","repo":{"name":"org/repo%d"},"created_at":"2026-12-14T08:00:00Z","pad":"%s"}`+"\n",
				i, i%1000, strings.Repeat("p", 100))
			_, _ = gz.Write(b.Bytes())
		}
		_ = gz.Close()
		_ = pw.Close()
	}()
	gz, err := gzip.NewReader(pr)
	if err != nil {
		t.Fatal(err)
	}
	lr := newLineReader(gz, ghArchiveMaxLine)
	n, total, maxCap := 0, 0, 0
	for {
		line, long, err := lr.next()
		if err == io.EOF {
			break
		}
		if err != nil || long {
			t.Fatalf("line %d: err=%v long=%v", n, err, long)
		}
		n++
		total += len(line)
		maxCap = max(maxCap, cap(lr.buf))
	}
	if n != lines {
		t.Fatalf("lines = %d, want %d", n, lines)
	}
	if total < 50<<20 {
		t.Fatalf("stream was only %d bytes", total)
	}
	if maxCap > 64<<10 {
		t.Fatalf("line buffer grew to %d bytes; the reader keeps more than one line", maxCap)
	}
}

// emitStream on the same kind of stream: events go out one by one, filtered, and the marker is last.
func TestGHArchiveEmitStreamFiltersAndEndsWithMarker(t *testing.T) {
	var buf bytes.Buffer
	for i := 0; i < 1000; i++ {
		fmt.Fprintf(&buf, `{"id":"%d","type":"PushEvent","repo":{"name":"org/repo%d"},"created_at":"2026-12-14T08:00:00Z"}`+"\n", i, i%10)
	}
	src := NewGHArchiveSource(GHArchiveConfig{})
	out := make(chan RawRecord, 2000)
	hour := time.Date(2026, 12, 14, 8, 0, 0, 0, time.UTC)
	if err := src.emitStream(context.Background(), &buf, hour, map[string]bool{"org/repo3": true}, out); err != nil {
		t.Fatal(err)
	}
	close(out)
	var recs []RawRecord
	for r := range out {
		recs = append(recs, r)
	}
	if len(recs) != 101 || recs[100].Kind != ghArchiveKindHourEnd || recs[100].Cursor != "2026-12-14-08" {
		t.Fatalf("got %d records, last %+v", len(recs), recs[len(recs)-1])
	}
}

// Every GET is 404; HEAD answers headStatus (0: close the connection, a transport error).
func ghMissingServer(t *testing.T, headStatus int) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			if headStatus == 0 {
				hj, _ := w.(http.Hijacker)
				conn, _, _ := hj.Hijack()
				_ = conn.Close()
				return
			}
			w.WriteHeader(headStatus)
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestGHArchiveOldMissingHourIsSkippedOnlyWhenALaterHourExists(t *testing.T) {
	srv := ghMissingServer(t, http.StatusOK) // the archive has later hours: the 404s are real gaps
	m := metrics.New(prometheus.NewRegistry())
	now := time.Date(2026, 12, 14, 20, 30, 0, 0, time.UTC) // current hour 20
	src := ghTestSource(t, srv.URL, now, func(c *GHArchiveConfig) { c.Metrics = m; c.MaxHoursPerPass = 10 })
	_, _, markers, fatal := ghSplit(ghCollect(t, src, Job{Repos: []string{"a/b"}, Since: "2026-12-14-07"}))
	if fatal != nil {
		t.Fatal(fatal)
	}
	// Hours 8..13 are more than six hours behind hour 20. Hour 14 is only 6 h behind: a fresh 404, the pass stops.
	want := "2026-12-14-08,2026-12-14-09,2026-12-14-10,2026-12-14-11,2026-12-14-12,2026-12-14-13"
	if strings.Join(markers, ",") != want {
		t.Fatalf("markers = %v, want %s", markers, want)
	}
	if got := testutil.ToFloat64(m.GHArchiveMissingHours); got != 6 {
		t.Fatalf("missing hours metric = %v, want 6", got)
	}
}

func TestGHArchiveOldMissingHourWithoutLaterHourStopsWithoutSkipping(t *testing.T) {
	for name, head := range map[string]int{"later hour 404 (wrong BaseURL or long delay)": http.StatusNotFound, "server error": http.StatusInternalServerError, "network error": 0} {
		srv := ghMissingServer(t, head)
		m := metrics.New(prometheus.NewRegistry())
		now := time.Date(2026, 12, 14, 20, 30, 0, 0, time.UTC)
		src := ghTestSource(t, srv.URL, now, func(c *GHArchiveConfig) { c.Metrics = m; c.MaxHoursPerPass = 10 })
		recs := ghCollect(t, src, Job{Repos: []string{"a/b"}, Since: "2026-12-14-07"})
		if len(recs) != 0 || testutil.ToFloat64(m.GHArchiveMissingHours) != 0 {
			t.Fatalf("%s: records=%d missing=%v, want the pass to stop with nothing sent", name, len(recs), testutil.ToFloat64(m.GHArchiveMissingHours))
		}
	}
}

func TestGHArchiveBrokenCacheFileIsRemovedAndRedownloaded(t *testing.T) {
	srv, _ := ghServer(t)
	now := time.Date(2026, 12, 14, 15, 30, 0, 0, time.UTC)
	cacheDir := t.TempDir()
	live := filepath.Join(cacheDir, "live", "gharchive")
	if err := os.MkdirAll(live, 0o755); err != nil {
		t.Fatal(err)
	}
	bad := filepath.Join(live, "2026-12-14-8.json.gz")
	if err := os.WriteFile(bad, []byte("not gzip at all"), 0o644); err != nil {
		t.Fatal(err)
	}
	src := ghTestSource(t, srv.URL, now, func(c *GHArchiveConfig) { c.CacheDir = cacheDir; c.MaxHoursPerPass = 1 })
	job := Job{Repos: []string{"root-project/root"}, Since: "2026-12-14-07"}
	_, _, markers, fatal := ghSplit(ghCollect(t, src, job))
	if fatal == nil || len(markers) != 0 {
		t.Fatalf("fatal=%v markers=%v, want an error for the broken file", fatal, markers)
	}
	if _, err := os.Stat(bad); !os.IsNotExist(err) {
		t.Fatalf("broken cache file still there (stat err = %v)", err)
	}
	_, _, markers, fatal = ghSplit(ghCollect(t, src, job))
	if fatal != nil || len(markers) != 1 {
		t.Fatalf("second pass: fatal=%v markers=%v", fatal, markers)
	}
}

func TestGHArchiveCacheRetention(t *testing.T) {
	srv, _ := ghServer(t)
	now := time.Date(2026, 12, 14, 15, 30, 0, 0, time.UTC)
	cacheDir := t.TempDir()
	live := filepath.Join(cacheDir, "live", "gharchive")
	if err := os.MkdirAll(live, 0o755); err != nil {
		t.Fatal(err)
	}
	fixture, err := os.ReadFile(filepath.Join(ghFixtureDir, "2026-12-14-10.json.gz"))
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"2026-12-14-5.json.gz", "2026-12-14-10.json.gz", ".tmp-12345"} {
		if err := os.WriteFile(filepath.Join(live, name), fixture, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	src := ghTestSource(t, srv.URL, now, func(c *GHArchiveConfig) {
		c.CacheDir = cacheDir
		c.CacheRetention = time.Hour
		c.MaxHoursPerPass = 1
	})
	// Cursor 09: hour 5 is behind it and older than the retention; hour 10 is ahead of it and must stay.
	_, _, _, fatal := ghSplit(ghCollect(t, src, Job{Repos: []string{"root-project/root"}, Since: "2026-12-14-09"}))
	if fatal != nil {
		t.Fatal(fatal)
	}
	for name, wantGone := range map[string]bool{"2026-12-14-5.json.gz": true, "2026-12-14-10.json.gz": false, ".tmp-12345": true} {
		_, err := os.Stat(filepath.Join(live, name))
		if gone := os.IsNotExist(err); gone != wantGone {
			t.Fatalf("%s: gone=%v, want %v", name, gone, wantGone)
		}
	}
}

func TestGHArchiveRejectsNonCanonicalCursor(t *testing.T) {
	srv, hits := ghServer(t)
	src := ghTestSource(t, srv.URL, time.Date(2026, 12, 14, 15, 30, 0, 0, time.UTC), nil)
	_, _, _, fatal := ghSplit(ghCollect(t, src, Job{Repos: []string{"root-project/root"}, Since: "2026-12-14-9"}))
	if fatal == nil || !strings.Contains(fatal.Error(), "2026-12-14-09") || hits.Load() != 0 {
		t.Fatalf("fatal=%v requests=%d, want a canonical-form error and no request", fatal, hits.Load())
	}
}

func TestGHArchiveLongLineWithFilterIsCountedNotDLQd(t *testing.T) {
	long := `{"id":"1","type":"PushEvent","repo":{"name":"org/a"},"pad":"` + strings.Repeat("x", ghArchiveMaxLine+10) + `"}`
	ok := `{"id":"2","type":"PushEvent","repo":{"name":"org/a"},"created_at":"2026-12-14T08:00:00Z"}`
	in := long + "\n" + ok + "\n"
	hour := time.Date(2026, 12, 14, 8, 0, 0, 0, time.UTC)

	run := func(repos map[string]bool, m *metrics.Metrics) []RawRecord {
		src := NewGHArchiveSource(GHArchiveConfig{Metrics: m})
		out := make(chan RawRecord, 10)
		if err := src.emitStream(context.Background(), strings.NewReader(in), hour, repos, out); err != nil {
			t.Fatal(err)
		}
		close(out)
		var recs []RawRecord
		for r := range out {
			recs = append(recs, r)
		}
		return recs
	}
	m := metrics.New(prometheus.NewRegistry())
	recs := run(map[string]bool{"org/a": true}, m)
	_, bad, _, _ := ghSplit(recs)
	if len(recs) != 2 || len(bad) != 0 || testutil.ToFloat64(m.GHArchiveLongLines) != 1 {
		t.Fatalf("with filter: records=%d bad=%d metric=%v, want event+marker, no DLQ, metric 1",
			len(recs), len(bad), testutil.ToFloat64(m.GHArchiveLongLines))
	}
	recs = run(nil, nil)
	if _, bad, _, _ = ghSplit(recs); len(bad) != 1 || len(bad[0].Body) > ghArchiveDLQBody {
		t.Fatalf("without filter: bad=%d, want one truncated DLQ record", len(bad))
	}
}

func TestGHArchiveOfflineHonoursMaxHoursPerPass(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "gharchive"), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, h := range ghFixtureHours {
		data, _ := os.ReadFile(filepath.Join(ghFixtureDir, h+".json.gz"))
		_ = os.WriteFile(filepath.Join(dir, "gharchive", h+".json.gz"), data, 0o644)
	}
	src := NewGHArchiveSource(GHArchiveConfig{CacheDir: dir, Offline: true, MaxHoursPerPass: 2})
	_, _, markers, _ := ghSplit(ghCollect(t, src, Job{}))
	if strings.Join(markers, ",") != "2026-12-14-08,2026-12-14-09" {
		t.Fatalf("markers = %v, want the two oldest hours", markers)
	}
}
