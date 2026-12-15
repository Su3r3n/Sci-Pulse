package runner

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/scipulse/scipulse/services/harvester-go/internal/metrics"
	"github.com/scipulse/scipulse/services/harvester-go/internal/source"
	"github.com/scipulse/scipulse/services/harvester-go/internal/state"
)

// scopeRecorder is a source that only records which scopes were fetched and returns no records.
type scopeRecorder struct {
	name string

	mu      sync.Mutex
	scopes  []string
	fetched chan string
}

func newScopeRecorder(name string) *scopeRecorder {
	return &scopeRecorder{name: name, fetched: make(chan string, 64)}
}

func (s *scopeRecorder) Name() string { return s.name }

func (s *scopeRecorder) Fetch(_ context.Context, job source.Job) (<-chan source.RawRecord, error) {
	s.mu.Lock()
	s.scopes = append(s.scopes, job.Scope())
	s.mu.Unlock()
	select {
	case s.fetched <- job.Scope():
	default:
	}
	out := make(chan source.RawRecord)
	close(out)
	return out, nil
}

func (s *scopeRecorder) fetchedScopes() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.scopes...)
}

// fixedLocker always reports the lock as held by someone else.
type fixedLocker struct{}

func (fixedLocker) TryLock(context.Context, string) (func(), bool, error) { return nil, false, nil }

func newTestRunner(src source.Source, st state.Store, cfg Config, jobs map[string][]source.Job) *Runner {
	return New([]source.Source{src}, jobs, st, &mockSink{}, metrics.New(prometheus.NewRegistry()), nil, cfg)
}

func TestJobsProviderDrivesRunOnce(t *testing.T) {
	src := newScopeRecorder("openalex")
	provider := func() map[string][]source.Job {
		return map[string][]source.Job{"openalex": {{Source: "openalex", Project: "alpha"}, {Source: "openalex", Project: "beta"}}}
	}
	r := newTestRunner(src, state.NewMemoryStore(), Config{BatchSize: 10, Jobs: provider}, nil)
	if err := r.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	got := src.fetchedScopes()
	if len(got) != 2 || got[0] != "alpha" || got[1] != "beta" {
		t.Fatalf("expected scopes alpha and beta, got %v", got)
	}
}

func TestRunOnceFailsWhenSourceLockIsHeld(t *testing.T) {
	src := newScopeRecorder("openalex")
	r := newTestRunner(src, state.NewMemoryStore(), Config{
		BatchSize: 10, Locker: fixedLocker{}, LockWait: 30 * time.Millisecond, LockRetry: 5 * time.Millisecond,
	}, nil)

	err := r.RunOnce(context.Background())
	if !errors.Is(err, ErrLockTimeout) {
		t.Fatalf("expected ErrLockTimeout, got %v", err)
	}
	if n := len(src.fetchedScopes()); n != 0 {
		t.Fatalf("a source without its lock must not fetch, fetched %d scopes", n)
	}
}

func TestRunOnceWaitsForLockAndReleasesIt(t *testing.T) {
	locker := state.NewMemoryLocker()
	unlockOther, ok, err := locker.TryLock(context.Background(), "openalex")
	if err != nil || !ok {
		t.Fatalf("setup lock: ok=%v err=%v", ok, err)
	}
	// The other holder lets go shortly after RunOnce starts waiting.
	go func() {
		time.Sleep(40 * time.Millisecond)
		unlockOther()
	}()

	src := newScopeRecorder("openalex")
	r := newTestRunner(src, state.NewMemoryStore(), Config{
		BatchSize: 10, Locker: locker, LockWait: 2 * time.Second, LockRetry: 5 * time.Millisecond,
	}, map[string][]source.Job{"openalex": {{Project: "alpha"}}})

	if err := r.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce after the lock was released: %v", err)
	}
	if n := len(src.fetchedScopes()); n != 1 {
		t.Fatalf("expected one fetch after the wait, got %d", n)
	}
	unlock, ok, err := locker.TryLock(context.Background(), "openalex")
	if err != nil || !ok {
		t.Fatalf("lock must be released after the batch: ok=%v err=%v", ok, err)
	}
	unlock()
}

func TestUntilSkipsSourceWhenEveryScopeReachedIt(t *testing.T) {
	until := time.Date(2026, 12, 2, 3, 0, 0, 0, time.UTC)
	st := state.NewMemoryStore()
	done := until.Add(time.Hour)
	if err := st.SaveCursor(context.Background(), state.Cursor{
		Source: "openalex", Scope: "alpha", CursorValue: "2026-12-02", LastSuccessAt: &done,
	}); err != nil {
		t.Fatalf("SaveCursor: %v", err)
	}
	src := newScopeRecorder("openalex")
	r := newTestRunner(src, st, Config{BatchSize: 10, Until: until, Locker: state.NewMemoryLocker()},
		map[string][]source.Job{"openalex": {{Project: "alpha"}}})

	if err := r.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if n := len(src.fetchedScopes()); n != 0 {
		t.Fatalf("source covered until --until must be skipped, fetched %d scopes", n)
	}
}

func TestUntilRunsSourceWhenAnyScopeIsBehind(t *testing.T) {
	until := time.Date(2026, 12, 2, 3, 0, 0, 0, time.UTC)
	st := state.NewMemoryStore()
	ahead := until.Add(time.Hour)
	behind := until.Add(-time.Hour)
	ctx := context.Background()
	if err := st.SaveCursor(ctx, state.Cursor{Source: "openalex", Scope: "alpha", LastSuccessAt: &ahead}); err != nil {
		t.Fatal(err)
	}
	if err := st.SaveCursor(ctx, state.Cursor{Source: "openalex", Scope: "beta", LastSuccessAt: &behind}); err != nil {
		t.Fatal(err)
	}
	src := newScopeRecorder("openalex")
	r := newTestRunner(src, st, Config{BatchSize: 10, Until: until},
		map[string][]source.Job{"openalex": {{Project: "alpha"}, {Project: "beta"}}})

	if err := r.RunOnce(ctx); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	// One full pass: every scope is fetched once, the covered one included.
	if got := src.fetchedScopes(); len(got) != 2 {
		t.Fatalf("expected one full pass over 2 scopes, got %v", got)
	}
}

func TestUntilIsIgnoredOffline(t *testing.T) {
	until := time.Date(2026, 12, 2, 3, 0, 0, 0, time.UTC)
	st := state.NewMemoryStore()
	ahead := until.Add(time.Hour)
	if err := st.SaveCursor(context.Background(), state.Cursor{Source: "arxiv", Scope: "default", LastSuccessAt: &ahead}); err != nil {
		t.Fatal(err)
	}
	src := newScopeRecorder("arxiv")
	r := newTestRunner(src, st, Config{BatchSize: 10, Until: until, Offline: true}, nil)
	if err := r.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if n := len(src.fetchedScopes()); n != 1 {
		t.Fatalf("offline run must ignore --until and fetch, fetched %d", n)
	}
}

func TestDaemonPicksUpNewProjectWithoutRestart(t *testing.T) {
	src := newScopeRecorder("openalex")

	var mu sync.Mutex
	projects := []source.Job{{Project: "alpha"}}
	provider := func() map[string][]source.Job {
		mu.Lock()
		defer mu.Unlock()
		return map[string][]source.Job{"openalex": append([]source.Job(nil), projects...)}
	}
	r := newTestRunner(src, state.NewMemoryStore(), Config{
		BatchSize:      10,
		PollInterval:   time.Hour, // a scope would not run again for an hour: only a new scope can run now
		ReloadInterval: 10 * time.Millisecond,
		Jobs:           provider,
	}, nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- r.RunDaemon(ctx) }()

	waitFor(t, src.fetched, "alpha")

	mu.Lock()
	projects = append(projects, source.Job{Project: "gamma"})
	mu.Unlock()

	waitFor(t, src.fetched, "gamma")
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("RunDaemon: %v", err)
	}
}

func waitFor(t *testing.T, ch <-chan string, want string) {
	t.Helper()
	timeout := time.After(5 * time.Second)
	for {
		select {
		case got := <-ch:
			if got == want {
				return
			}
		case <-timeout:
			t.Fatalf("timed out waiting for scope %q", want)
		}
	}
}
