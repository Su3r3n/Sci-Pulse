package cache

import (
	"bytes"
	"compress/gzip"
	"os"
	"path/filepath"
	"testing"
)

func TestDiskCacheRoundTrip(t *testing.T) {
	dir := t.TempDir()
	c := NewDiskCache(dir)

	key := "https://api.openalex.org/works?per_page=100&cursor=*"
	payload := []byte(`{"results":[{"id":"W123"}],"meta":{"next_cursor":"abc"}}`)

	if got, ok, err := c.Get("openalex", key); err != nil || ok || got != nil {
		t.Fatalf("expected cache miss, got ok=%v err=%v", ok, err)
	}

	if err := c.Put("openalex", key, payload); err != nil {
		t.Fatalf("Put failed: %v", err)
	}

	expectedPath := filepath.Join(dir, "openalex", KeyHash(key)+".json.gz")
	if _, err := os.Stat(expectedPath); err != nil {
		t.Fatalf("expected file at %s: %v", expectedPath, err)
	}

	got, ok, err := c.Get("openalex", key)
	if err != nil || !ok {
		t.Fatalf("expected cache hit, got ok=%v err=%v", ok, err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("payload mismatch: got %q want %q", got, payload)
	}

	listed, err := c.List("openalex")
	if err != nil {
		t.Fatalf("List failed: %v", err)
	}
	if len(listed) != 1 || !bytes.Equal(listed[0], payload) {
		t.Fatalf("List mismatch: got %d items", len(listed))
	}
}

func TestDiskCacheListRawFixtures(t *testing.T) {
	dir := t.TempDir()
	c := NewDiskCache(dir)

	arxivDir := filepath.Join(dir, "arxiv")
	if err := os.MkdirAll(arxivDir, 0o755); err != nil {
		t.Fatal(err)
	}

	rawXML := []byte(`<OAI-PMH><ListRecords/></OAI-PMH>`)
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	if _, err := gz.Write(rawXML); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(arxivDir, "01_fixture.xml.gz"), buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	rawCorrupt := []byte(`{bad json`)
	if err := os.WriteFile(filepath.Join(arxivDir, "02_corrupt.json"), rawCorrupt, 0o644); err != nil {
		t.Fatal(err)
	}

	items, err := c.List("arxiv")
	if err != nil {
		t.Fatalf("List failed: %v", err)
	}
	if len(items) != 2 {
		t.Fatalf("expected 2 items, got %d", len(items))
	}
	if !bytes.Equal(items[0], rawXML) {
		t.Fatalf("item 0 mismatch: %q", items[0])
	}
	if !bytes.Equal(items[1], rawCorrupt) {
		t.Fatalf("item 1 mismatch: %q", items[1])
	}
}

func TestOfflineListIgnoresLiveSubfolder(t *testing.T) {
	root := t.TempDir()
	fixtures := NewDiskCache(root)
	if err := os.MkdirAll(filepath.Join(root, "arxiv"), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(root, "arxiv", "01_fixture.xml"), []byte("<fixture/>"), 0o644); err != nil {
		t.Fatalf("write fixture: %v", err)
	}

	live := NewDiskCache(LiveDir(root))
	if err := live.Put("arxiv", "https://export.arxiv.org/oai2?set=cs", []byte("<live/>")); err != nil {
		t.Fatalf("live Put: %v", err)
	}
	if err := live.Put("openalex", "https://api.openalex.org/works?page=1", []byte(`{"live":true}`)); err != nil {
		t.Fatalf("live Put: %v", err)
	}

	pages, err := fixtures.List("arxiv")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(pages) != 1 || string(pages[0]) != "<fixture/>" {
		t.Fatalf("offline must read only the fixture, got %d payloads", len(pages))
	}
	if pages, err := fixtures.List("openalex"); err != nil || len(pages) != 0 {
		t.Fatalf("offline must not see live openalex payloads: pages=%d err=%v", len(pages), err)
	}

	// The live store reads back what it wrote, under live/<source>/.
	body, ok, err := live.Get("arxiv", "https://export.arxiv.org/oai2?set=cs")
	if err != nil || !ok || string(body) != "<live/>" {
		t.Fatalf("live Get: ok=%v err=%v body=%q", ok, err, body)
	}
	if _, err := os.Stat(filepath.Join(root, "live", "arxiv")); err != nil {
		t.Fatalf("expected live/arxiv folder: %v", err)
	}
}
