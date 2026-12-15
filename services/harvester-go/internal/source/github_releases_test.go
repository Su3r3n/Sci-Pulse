package source

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// releasesServer serves a repository and total releases in pages of 100, recording the release URLs asked.
func releasesServer(t *testing.T, total int) (*httptest.Server, func() []string) {
	t.Helper()
	var mu sync.Mutex
	var asked []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/releases") {
			_, _ = w.Write([]byte(`{"full_name":"o/r"}`))
			return
		}
		mu.Lock()
		asked = append(asked, r.URL.RequestURI())
		mu.Unlock()
		page := 1
		if p := r.URL.Query().Get("page"); p != "" {
			_, _ = fmt.Sscanf(p, "%d", &page)
		}
		var items []string
		for i := (page - 1) * 100; i < total && i < page*100; i++ {
			items = append(items, fmt.Sprintf(`{"id":%d}`, i))
		}
		_, _ = w.Write([]byte("[" + strings.Join(items, ",") + "]"))
	}))
	t.Cleanup(srv.Close)
	return srv, func() []string { mu.Lock(); defer mu.Unlock(); return append([]string(nil), asked...) }
}

func fetchReleaseIDs(t *testing.T, baseURL string) []string {
	t.Helper()
	src := NewGitHubSource(GitHubConfig{
		BaseURL: baseURL,
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
		Now:     func() time.Time { return time.Unix(0, 0) },
	})
	ch, err := src.Fetch(context.Background(), Job{Repos: []string{"o/r"}})
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	var bodies []string
	for rec := range ch {
		if rec.Err != nil || rec.ParseError != nil {
			t.Fatalf("record error: %v / %v", rec.Err, rec.ParseError)
		}
		if rec.Kind == "release" {
			bodies = append(bodies, string(rec.Body))
		}
	}
	return bodies
}

func TestGitHubReleasesFollowFullPages(t *testing.T) {
	srv, asked := releasesServer(t, 250)
	got := fetchReleaseIDs(t, srv.URL)
	if len(got) != 250 {
		t.Fatalf("releases = %d, want 250", len(got))
	}
	want := []string{"/repos/o/r/releases?per_page=100", "/repos/o/r/releases?per_page=100&page=2", "/repos/o/r/releases?per_page=100&page=3"}
	if a := asked(); strings.Join(a, " ") != strings.Join(want, " ") {
		t.Fatalf("asked %v, want %v", a, want)
	}
}

func TestGitHubReleasesExactlyOneFullPageAsksOneEmptyPage(t *testing.T) {
	srv, asked := releasesServer(t, 100)
	if got := fetchReleaseIDs(t, srv.URL); len(got) != 100 {
		t.Fatalf("releases = %d, want 100", len(got))
	}
	if a := asked(); len(a) != 2 {
		t.Fatalf("asked %v, want page 1 and an empty page 2", a)
	}
}

func TestGitHubReleasesPagesAreCapped(t *testing.T) {
	srv, asked := releasesServer(t, 5000)
	if got := fetchReleaseIDs(t, srv.URL); len(got) != githubMaxReleasePages*100 {
		t.Fatalf("releases = %d, want %d", len(got), githubMaxReleasePages*100)
	}
	if a := asked(); len(a) != githubMaxReleasePages {
		t.Fatalf("asked %d pages, want %d", len(a), githubMaxReleasePages)
	}
}
