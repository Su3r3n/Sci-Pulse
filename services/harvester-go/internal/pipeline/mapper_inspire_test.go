package pipeline

// Tests for the INSPIRE mapper (C3), written before the implementation from
// docs/plans/wave2-s3-round3-spec.md, section 1 "C3" (mapping to paper.v1) and section 4 "INSPIRE".
// RawRecord{Source: "inspire", ID: control_number, Body: one whole hit} goes through Process.

import (
	"context"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/scipulse/scipulse/services/harvester-go/internal/cache"
	"github.com/scipulse/scipulse/services/harvester-go/internal/source"
)

const inspireFullHit = `{
  "id": "2790001",
  "created": "2024-05-08T09:12:44.512345+00:00",
  "updated": "2024-05-20T11:02:13.104851+00:00",
  "metadata": {
    "control_number": 2790001,
    "titles": [{"title": "Top-quark mass with ROOT RDataFrame", "source": "arXiv"}, {"title": "Second title"}],
    "abstracts": [{"value": "We measure the top-quark mass.", "source": "arXiv"}],
    "dois": [{"value": "HTTPS://DOI.ORG/10.1103/PhysRevD.110.012001"}, {"value": "10.9999/other"}],
    "arxiv_eprints": [{"value": "2405.01001", "categories": ["hep-ex"]}],
    "authors": [
      {"full_name": "Brun, Rene",
       "ids": [{"schema": "INSPIRE BAI", "value": "R.Brun.1"}, {"schema": "ORCID", "value": "0000-0001-2345-6789"}],
       "affiliations": [{"value": "CERN"}]},
      {"full_name": "Doe, Jane",
       "ids": [{"schema": "INSPIRE BAI", "value": "J.Doe.7"}],
       "affiliations": [{"value": "DESY"}, {"value": "Hamburg U."}]}
    ],
    "inspire_categories": [{"term": "Experiment-HEP"}, {"term": "Computing"}],
    "earliest_date": "2024-05-07",
    "citation_count": 17,
    "publication_info": [{"journal_title": "Phys.Rev.D", "journal_volume": "110", "year": 2024, "page_start": "012001"}],
    "public_notes": [{"value": "12 pages"}, {"value": "Code at https://github.com/root-project/root"}],
    "urls": [{"value": "https://cds.cern.ch/record/2890001", "description": "CDS"}]
  }
}`

func processInspire(t *testing.T, body string) RouteResult {
	t.Helper()
	return Process(source.RawRecord{Source: "inspire", ID: "2790001", Body: []byte(body), Fetched: fixedNow}, fixedNow)
}

func hasLink(links []Link, url, kind string) bool {
	for _, l := range links {
		if l.URL == url && (kind == "" || l.Kind == kind) {
			return true
		}
	}
	return false
}

func TestInspireMappingFullRecord(t *testing.T) {
	res := processInspire(t, inspireFullHit)
	if res.DLQ != nil || res.Paper == nil {
		t.Fatalf("expected a valid paper, got DLQ=%+v", res.DLQ)
	}
	p := res.Paper
	if res.Topic != "raw.papers.inspire" {
		t.Fatalf("topic = %q", res.Topic)
	}
	if p.Source != "inspire" || p.SourceID != "2790001" {
		t.Fatalf("source/source_id = %q/%q", p.Source, p.SourceID)
	}
	// dois[0], normalized (https://doi.org/ prefix removed, lower case); the key is the DOI.
	if p.DOI == nil || *p.DOI != "10.1103/physrevd.110.012001" {
		t.Fatalf("doi = %v", p.DOI)
	}
	if res.Key != "10.1103/physrevd.110.012001" {
		t.Fatalf("key = %q, want the normalized DOI", res.Key)
	}
	if p.ArxivID == nil || *p.ArxivID != "2405.01001" {
		t.Fatalf("arxiv_id = %v", p.ArxivID)
	}
	if p.Title != "Top-quark mass with ROOT RDataFrame" {
		t.Fatalf("title must be titles[0].title, got %q", p.Title)
	}
	if p.Abstract == nil || *p.Abstract != "We measure the top-quark mass." {
		t.Fatalf("abstract = %v", p.Abstract)
	}
	if p.Comments == nil || *p.Comments != "12 pages; Code at https://github.com/root-project/root" {
		t.Fatalf("comments must be public_notes joined with \"; \", got %v", p.Comments)
	}
	if p.JournalRef == nil || *p.JournalRef != "Phys.Rev.D 110 (2024) 012001" {
		t.Fatalf("journal_ref = %v", p.JournalRef)
	}
	if len(p.Authors) != 2 {
		t.Fatalf("authors = %+v", p.Authors)
	}
	a0, a1 := p.Authors[0], p.Authors[1]
	if a0.Name != "Brun, Rene" || a0.ORCID == nil || *a0.ORCID != "0000-0001-2345-6789" {
		t.Fatalf("author 0 = %+v (ORCID only from ids[schema=ORCID])", a0)
	}
	if len(a0.Affiliations) != 1 || a0.Affiliations[0] != "CERN" {
		t.Fatalf("author 0 affiliations = %v", a0.Affiliations)
	}
	if a1.Name != "Doe, Jane" || a1.ORCID != nil {
		t.Fatalf("author 1 has only an INSPIRE BAI, ORCID must be nil: %+v", a1)
	}
	if len(a1.Affiliations) != 2 || a1.Affiliations[0] != "DESY" || a1.Affiliations[1] != "Hamburg U." {
		t.Fatalf("author 1 affiliations = %v", a1.Affiliations)
	}
	if len(p.Topics) != 2 || p.Topics[0] != "Experiment-HEP" || p.Topics[1] != "Computing" {
		t.Fatalf("topics must be inspire_categories[].term, got %v", p.Topics)
	}
	if !p.PublishedAt.Equal(time.Date(2024, 5, 7, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("published_at = %s", p.PublishedAt)
	}
	if !p.UpdatedAt.Equal(time.Date(2024, 5, 20, 11, 2, 13, 104851000, time.UTC)) {
		t.Fatalf("updated_at must be hit.updated, got %s", p.UpdatedAt)
	}
	if p.CitedByCount == nil || *p.CitedByCount != 17 {
		t.Fatalf("cited_by_count = %v", p.CitedByCount)
	}
	if !hasLink(p.Links, "https://inspirehep.net/literature/2790001", "landing") {
		t.Fatalf("missing INSPIRE landing link: %+v", p.Links)
	}
	if !hasLink(p.Links, "https://arxiv.org/abs/2405.01001", "") || !hasLink(p.Links, "https://arxiv.org/pdf/2405.01001", "pdf") {
		t.Fatalf("missing arXiv abs/pdf links: %+v", p.Links)
	}
	if !hasLink(p.Links, "https://github.com/root-project/root", "code") {
		t.Fatalf("GitHub link from public_notes must have kind code: %+v", p.Links)
	}
	if !hasLink(p.Links, "https://cds.cern.ch/record/2890001", "other") {
		t.Fatalf("other urls[] must have kind other: %+v", p.Links)
	}
}

func TestInspireKeyWithoutDOIIsInspireControlNumber(t *testing.T) {
	res := processInspire(t, `{"id":"2790002","updated":"2024-05-21T08:15:00+00:00","metadata":{
		"control_number":2790002,"titles":[{"title":"No DOI"}],"arxiv_eprints":[{"value":"2405.01002"}],
		"authors":[{"full_name":"Barisits, Martin"}],"earliest_date":"2024-05-07"}}`)
	if res.Paper == nil {
		t.Fatalf("expected a valid paper, got DLQ=%+v", res.DLQ)
	}
	if res.Paper.DOI != nil {
		t.Fatalf("doi must be nil, got %q", *res.Paper.DOI)
	}
	if res.Key != "inspire:2790002" {
		t.Fatalf("key = %q, want inspire:2790002", res.Key)
	}
}

func TestInspireEarliestDatePartialFormsArePaddedWith01(t *testing.T) {
	cases := map[string]time.Time{
		"2024":       time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
		"2024-05":    time.Date(2024, 5, 1, 0, 0, 0, 0, time.UTC),
		"2024-05-07": time.Date(2024, 5, 7, 0, 0, 0, 0, time.UTC),
	}
	for in, want := range cases {
		t.Run(in, func(t *testing.T) {
			res := processInspire(t, `{"id":"1","updated":"2024-06-01T00:00:00+00:00","metadata":{"control_number":1,
				"titles":[{"title":"T"}],"authors":[{"full_name":"A"}],"earliest_date":"`+in+`"}}`)
			if res.Paper == nil {
				t.Fatalf("expected a valid paper, got DLQ=%+v", res.DLQ)
			}
			if !res.Paper.PublishedAt.Equal(want) {
				t.Fatalf("published_at = %s, want %s", res.Paper.PublishedAt, want)
			}
		})
	}
}

func TestInspireJournalRef(t *testing.T) {
	cases := []struct {
		name string
		pub  string
		want *string
	}{
		{"no publication_info", ``, nil},
		{"no journal_title", `"publication_info":[{"journal_volume":"110","year":2024,"page_start":"1"}],`, nil},
		{"artid when no page_start", `"publication_info":[{"journal_title":"JHEP","journal_volume":"05","year":2024,"artid":"123"}],`, strPtr("JHEP 05 (2024) 123")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res := processInspire(t, `{"id":"1","updated":"2024-06-01T00:00:00+00:00","metadata":{"control_number":1,`+tc.pub+`
				"titles":[{"title":"T"}],"authors":[{"full_name":"A"}],"earliest_date":"2024-05-07"}}`)
			if res.Paper == nil {
				t.Fatalf("expected a valid paper, got DLQ=%+v", res.DLQ)
			}
			got := res.Paper.JournalRef
			if (got == nil) != (tc.want == nil) || (got != nil && *got != *tc.want) {
				t.Fatalf("journal_ref = %v, want %v", deref(got), deref(tc.want))
			}
		})
	}
}

func TestInspireDLQReasons(t *testing.T) {
	const ok = `"titles":[{"title":"T"}],"authors":[{"full_name":"A"}],"earliest_date":"2024-05-07"`
	cases := []struct {
		name, body, reason, stage string
	}{
		{"missing_title", `{"id":"1","metadata":{"control_number":1,"authors":[{"full_name":"A"}],"earliest_date":"2024-05-07"}}`, ReasonMissingTitle, StageValidate},
		{"bad_doi", `{"id":"1","metadata":{"control_number":1,"dois":[{"value":"not-a-doi"}],` + ok + `}}`, ReasonBadDOI, StageValidate},
		{"no_authors", `{"id":"1","metadata":{"control_number":1,"titles":[{"title":"T"}],"earliest_date":"2024-05-07"}}`, ReasonNoAuthors, StageValidate},
		{"future_published_at", `{"id":"1","metadata":{"control_number":1,"titles":[{"title":"T"}],"authors":[{"full_name":"A"}],"earliest_date":"2099-01-01"}}`, ReasonFuturePublishedAt, StageValidate},
		{"missing_published_at", `{"id":"1","metadata":{"control_number":1,"titles":[{"title":"T"}],"authors":[{"full_name":"A"}]}}`, ReasonMissingPublishedAt, StageValidate},
		{"parse_error", `{"id":"1","metadata":{"control_n`, ReasonParseError, StageParse},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res := Process(source.RawRecord{Source: "inspire", ID: "1", Body: []byte(tc.body)}, fixedNow)
			if res.DLQ == nil || res.Paper != nil {
				t.Fatalf("expected DLQ, got paper %+v", res.Paper)
			}
			if res.Topic != DLQTopicPapers || res.DLQ.Reason != tc.reason || res.DLQ.Stage != tc.stage {
				t.Fatalf("topic=%s reason=%s stage=%s, want %s/%s", res.Topic, res.DLQ.Reason, res.DLQ.Stage, tc.reason, tc.stage)
			}
			if res.DLQ.Source != "inspire" || res.DLQ.OriginalTopic != "raw.papers.inspire" {
				t.Fatalf("dlq source/original_topic = %s/%s", res.DLQ.Source, res.DLQ.OriginalTopic)
			}
			if string(res.DLQ.Payload) != tc.body {
				t.Fatalf("payload must be the raw hit")
			}
		})
	}
}

func TestInspireParseErrorDLQKeyIsInspireControlNumber(t *testing.T) {
	res := Process(source.RawRecord{Source: "inspire", ID: "2790999", Body: []byte(`{broken`)}, fixedNow)
	if res.DLQ == nil || res.Key != "inspire:2790999" {
		t.Fatalf("DLQ key = %q, want inspire:2790999", res.Key)
	}
}

// Offline fixtures data/cache/inspire/0*_*.json: 3 valid papers and 6 DLQ records.
func TestInspireOfflineFixturesThreeValidSixDLQ(t *testing.T) {
	cacheDir := filepath.Join("..", "..", "..", "..", "data", "cache")
	if _, err := os.Stat(filepath.Join(cacheDir, "inspire", "01_valid_literature.json")); err != nil {
		t.Fatalf("fixtures missing: %v", err)
	}
	src := source.NewInspireSource(source.InspireConfig{Offline: true, Cache: cache.NewDiskCache(cacheDir)})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ch, err := src.Fetch(ctx, source.Job{})
	if err != nil {
		t.Fatal(err)
	}
	var keys, reasons []string
	for raw := range ch {
		if raw.Err != nil {
			t.Fatalf("offline run must not end with a terminal Err: %v", raw.Err)
		}
		res := Process(raw, fixedNow)
		if res.DLQ != nil {
			reasons = append(reasons, res.DLQ.Reason)
			continue
		}
		if res.Topic != "raw.papers.inspire" {
			t.Fatalf("valid record topic = %s", res.Topic)
		}
		keys = append(keys, res.Key)
	}
	sort.Strings(keys)
	sort.Strings(reasons)
	wantKeys := []string{"10.1103/physrevd.110.012001", "10.5281/zenodo.4341376", "inspire:2790002"}
	wantReasons := []string{ReasonBadDOI, ReasonFuturePublishedAt, ReasonMissingPublishedAt, ReasonMissingTitle, ReasonNoAuthors, ReasonParseError}
	sort.Strings(wantReasons)
	if !equalStrings(keys, wantKeys) {
		t.Fatalf("valid keys = %v, want %v", keys, wantKeys)
	}
	if !equalStrings(reasons, wantReasons) {
		t.Fatalf("DLQ reasons = %v, want %v", reasons, wantReasons)
	}
}

func strPtr(s string) *string { return &s }

func deref(p *string) string {
	if p == nil {
		return "<nil>"
	}
	return *p
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
