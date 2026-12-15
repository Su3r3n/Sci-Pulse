package source

// H2 (live run on the owner's stand, 2026-12-15): with a cursor the query was
//   related.identifier:"https://github.com/root-project/root" AND updated:[2026-09-03T10:37:20.557340+00:00 TO *]
// and Zenodo matched 5809698 records (the unquoted ':' and '+' break the query), paged to page 38 and
// answered HTTP 500. Quoted, the same range gives the 1 expected record.

import (
	"net/url"
	"testing"
)

func TestZenodoQueryWithoutCursor(t *testing.T) {
	got := queryForRepo("root-project/root", "  ")
	want := `related.identifier:"https://github.com/root-project/root"`
	if got != want {
		t.Fatalf("query = %q, want %q", got, want)
	}
}

func TestZenodoQueryQuotesCursor(t *testing.T) {
	got := queryForRepo("root-project/root", "2026-09-03T10:37:20.557340+00:00")
	want := `related.identifier:"https://github.com/root-project/root" AND updated:["2026-09-03T10:37:20.557340+00:00" TO *]`
	if got != want {
		t.Fatalf("query = %q, want %q", got, want)
	}
}

func TestZenodoQueryCursorCannotBreakQuotes(t *testing.T) {
	got := queryForRepo("rucio/rucio", `2026-01-01" OR *:* OR "x`)
	want := `related.identifier:"https://github.com/rucio/rucio" AND updated:["2026-01-01 OR *:* OR x" TO *]`
	if got != want {
		t.Fatalf("query = %q, want %q", got, want)
	}
}

// The URL carries the quoted range intact (url.Values encoding, decoded back by the server).
func TestZenodoURLKeepsQuotedCursor(t *testing.T) {
	s := NewZenodoSource(ZenodoConfig{BaseURL: "https://zenodo.example/api"})
	u, err := url.Parse(s.buildURL(queryForRepo("xrootd/xrootd", "2026-09-03T10:37:20+00:00")))
	if err != nil {
		t.Fatal(err)
	}
	want := `related.identifier:"https://github.com/xrootd/xrootd" AND updated:["2026-09-03T10:37:20+00:00" TO *]`
	if q := u.Query().Get("q"); q != want {
		t.Fatalf("q = %q, want %q", q, want)
	}
}
