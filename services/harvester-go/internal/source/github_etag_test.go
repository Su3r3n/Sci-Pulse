package source

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/scipulse/scipulse/services/harvester-go/internal/state"
)

type failPutCache struct{}

func (failPutCache) Get(string, string) ([]byte, bool, error) { return nil, false, nil }
func (failPutCache) Put(string, string, []byte) error         { return errors.New("disk full") }
func (failPutCache) List(string) ([][]byte, error)            { return nil, nil }

type memETags struct {
	mu    sync.Mutex
	saved map[string]state.ETagEntry
}

func (m *memETags) GetETag(_ context.Context, url string) (state.ETagEntry, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.saved[url]
	return e, ok, nil
}

func (m *memETags) SaveETag(_ context.Context, e state.ETagEntry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.saved[e.URL] = e
	return nil
}

func TestGitHubETagNotSavedWhenCachePutFails(t *testing.T) {
	var mu sync.Mutex
	var inm []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		inm = append(inm, r.Header.Get("If-None-Match"))
		mu.Unlock()
		w.Header().Set("ETag", `"v1"`)
		_, _ = w.Write([]byte(`{"full_name":"o/r"}`))
	}))
	defer srv.Close()

	store := &memETags{saved: map[string]state.ETagEntry{}}
	src := NewGitHubSource(GitHubConfig{
		BaseURL: srv.URL,
		Cache:   failPutCache{},
		ETags:   store,
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
		Now:     func() time.Time { return time.Unix(0, 0) },
	})
	url := srv.URL + "/repos/o/r"
	for i := 0; i < 2; i++ {
		body, code, err := src.getCached(context.Background(), url)
		if err != nil || code != http.StatusOK || len(body) == 0 {
			t.Fatalf("call %d: body=%q code=%d err=%v", i, body, code, err)
		}
	}
	if len(store.saved) != 0 {
		t.Fatalf("etag saved despite failed cache put: %+v", store.saved)
	}
	for i, v := range inm {
		if v != "" {
			t.Fatalf("request %d sent If-None-Match %q", i, v)
		}
	}
}
