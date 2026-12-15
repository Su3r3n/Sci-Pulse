package source

// H2 (live run on the owner's stand, 2026-12-15): anonymous Zenodo answers size=100 with
// HTTP 400 {"errors":[{"field":"size","messages":["Page size cannot be greater than 25. ..."]}]}.
// The harvester sends no Zenodo token, so the page size must never exceed 25.

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"
)

func TestZenodoPageSizeNeverAbove25(t *testing.T) {
	for _, tc := range []struct {
		in, want int
	}{
		{0, 25},   // default
		{-1, 25},  // invalid -> default
		{10, 10},  // smaller page is kept
		{25, 25},  // the limit itself
		{100, 25}, // old default, rejected by Zenodo
	} {
		s := NewZenodoSource(ZenodoConfig{PageSize: tc.in})
		if s.cfg.PageSize != tc.want {
			t.Errorf("PageSize %d -> %d, want %d", tc.in, s.cfg.PageSize, tc.want)
		}
	}
}

// A server that behaves like anonymous Zenodo: size > 25 is a 400.
func TestZenodoOnlineRequestsAcceptedByAnonymousLimit(t *testing.T) {
	var (
		mu    sync.Mutex
		sizes []string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		size := r.URL.Query().Get("size")
		mu.Lock()
		sizes = append(sizes, size)
		mu.Unlock()
		if n, err := strconv.Atoi(size); err != nil || n > 25 {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"status": 400, "message": "A validation error occurred.", "errors": [{"field": "size", "messages": ["Page size cannot be greater than 25. Please use authenticated requests to increase the limit to 100."]}]}`))
			return
		}
		_, _ = w.Write([]byte(`{"hits": {"hits": [], "total": 0}, "links": {}}`))
	}))
	defer srv.Close()

	// PageSize 100 is what ZENODO_PAGE_SIZE=100 in an old .env would give.
	s := NewZenodoSource(ZenodoConfig{BaseURL: srv.URL, PageSize: 100, PoliteDelay: time.Second})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	out := make(chan RawRecord, 10)
	go func() {
		s.fetchOnline(ctx, Job{Repos: []string{"rucio/rucio"}}, out)
		close(out)
	}()
	for rec := range out {
		if rec.Err != nil || rec.ParseError != nil {
			t.Fatalf("unexpected error record: err=%v parse=%v", rec.Err, rec.ParseError)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(sizes) != 1 || sizes[0] != "25" {
		t.Fatalf("size params sent = %v, want [25]", sizes)
	}
}
