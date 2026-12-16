package source_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/scipulse/scipulse/services/harvester-go/internal/metrics"
	"github.com/scipulse/scipulse/services/harvester-go/internal/runner"
	"github.com/scipulse/scipulse/services/harvester-go/internal/sink"
	"github.com/scipulse/scipulse/services/harvester-go/internal/source"
	"github.com/scipulse/scipulse/services/harvester-go/internal/state"
)

// ghSink records what the pipeline hands over; it fails from call number failFrom on (0: never).
type ghSink struct {
	calls, failFrom int
	events, dlq     int
	topics          map[string]bool
}

func (s *ghSink) ProduceBatch(_ context.Context, items []sink.BatchItem) error {
	s.calls++
	if s.failFrom > 0 && s.calls >= s.failFrom {
		return errors.New("kafka unavailable")
	}
	for _, it := range items {
		switch {
		case it.Result.Record != nil:
			s.events++
			if s.topics == nil {
				s.topics = map[string]bool{}
			}
			s.topics[it.Result.Topic] = true
		case it.Result.DLQ != nil:
			s.dlq++
		}
	}
	return nil
}
func (s *ghSink) Flush(context.Context) error { return nil }
func (s *ghSink) Close() error                { return nil }

func ghRunnerSetup(t *testing.T, sk sink.Sink, st *state.MemoryStore) *runner.Runner {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, err := os.ReadFile(filepath.Join("testdata", "gharchive", strings.TrimPrefix(r.URL.Path, "/")))
		if err != nil {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write(data)
	}))
	t.Cleanup(srv.Close)
	now := time.Date(2026, 12, 14, 15, 30, 0, 0, time.UTC)
	src := source.NewGHArchiveSource(source.GHArchiveConfig{
		BaseURL:  srv.URL,
		CacheDir: t.TempDir(),
		Now:      func() time.Time { return now },
	})
	jobs := map[string][]source.Job{"gharchive": {
		{Source: "gharchive", Project: "global", Repos: []string{"root-project/root", "scikit-hep/awkward"}},
	}}
	return runner.New([]source.Source{src}, jobs, st, sk, nil, nil, runner.Config{BatchSize: 40})
}

func TestGHArchiveRunnerMovesCursorToLastHourAfterAck(t *testing.T) {
	st := state.NewMemoryStore()
	_ = st.SaveCursor(context.Background(), state.Cursor{Source: "gharchive", Scope: "global", CursorValue: "2026-12-14-07"})
	sk := &ghSink{}
	if err := ghRunnerSetup(t, sk, st).RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	cur, ok, _ := st.GetCursor(context.Background(), "gharchive", "global")
	// Hour 10 is the last; "…-10" must not lose to "…-09" in the runner's string comparison.
	if !ok || cur.CursorValue != "2026-12-14-10" {
		t.Fatalf("cursor = %+v, want 2026-12-14-10", cur)
	}
	if sk.events == 0 || sk.dlq != 1 || !sk.topics["raw.code.events"] || len(sk.topics) != 1 {
		t.Fatalf("sink: events=%d dlq=%d topics=%v", sk.events, sk.dlq, sk.topics)
	}
	// One global scope; no per-project cursor exists.
	if _, ok, _ := st.GetCursor(context.Background(), "gharchive", "root"); ok {
		t.Fatal("a per-project cursor was written")
	}
}

func TestGHArchiveRunnerCursorStaysWhenKafkaFails(t *testing.T) {
	for _, failFrom := range []int{1, 3} {
		st := state.NewMemoryStore()
		_ = st.SaveCursor(context.Background(), state.Cursor{Source: "gharchive", Scope: "global", CursorValue: "2026-12-14-07"})
		sk := &ghSink{failFrom: failFrom}
		err := ghRunnerSetup(t, sk, st).RunOnce(context.Background())
		if err == nil {
			t.Fatalf("failFrom=%d: RunOnce returned nil, want the Kafka error", failFrom)
		}
		cur, _, _ := st.GetCursor(context.Background(), "gharchive", "global")
		if failFrom == 1 && cur.CursorValue != "2026-12-14-07" {
			t.Fatalf("cursor moved to %s although nothing was acknowledged", cur.CursorValue)
		}
		if cur.CursorValue >= "2026-12-14-10" {
			t.Fatalf("failFrom=%d: cursor %s reached the last hour despite the failure", failFrom, cur.CursorValue)
		}
	}
}

// With no repositories there is no job: the runner starts nothing for gharchive and records no success
// for a "default" scope.
func TestGHArchiveWithoutJobsRunsNothingAndReportsNoSuccess(t *testing.T) {
	st := state.NewMemoryStore()
	sk := &ghSink{}
	m := metrics.New(prometheus.NewRegistry())
	src := source.NewGHArchiveSource(source.GHArchiveConfig{
		BaseURL: "http://127.0.0.1:1", CacheDir: t.TempDir(),
		Now: func() time.Time { return time.Date(2026, 12, 14, 15, 30, 0, 0, time.UTC) },
	})
	r := runner.New([]source.Source{src}, nil, st, sk, m, nil, runner.Config{})
	if err := r.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if _, ok, _ := st.GetCursor(context.Background(), "gharchive", "default"); ok {
		t.Fatal("a cursor for gharchive/default was written")
	}
	if n := testutil.CollectAndCount(m.LastSuccessTimestampSecond); n != 0 || sk.calls != 0 {
		t.Fatalf("success series=%d sink calls=%d, want 0 and 0", n, sk.calls)
	}
}
