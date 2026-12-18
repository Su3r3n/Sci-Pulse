package source

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/scipulse/scipulse/services/harvester-go/internal/cache"
	"github.com/scipulse/scipulse/services/harvester-go/internal/metrics"
)

const (
	defaultGHArchiveBaseURL         = "https://data.gharchive.org"
	defaultGHArchiveInitialLookback = 24 * time.Hour
	defaultGHArchiveMaxHours        = 6
	defaultGHArchiveCacheRetention  = 48 * time.Hour
	// ghArchiveMissingAfter: a 404 for an hour this much older than the current hour is final.
	ghArchiveMissingAfter = 6 * time.Hour
	ghArchiveName         = "gharchive"

	// ghArchiveMaxLine bounds one JSON line. A longer line goes to the DLQ (truncated) instead of growing memory.
	ghArchiveMaxLine = 8 << 20
	// ghArchiveDLQBody is how much of a bad line is kept as the DLQ payload.
	ghArchiveDLQBody = 64 << 10
	// ghArchiveDownloadLimit bounds the download of one hour file.
	ghArchiveDownloadLimit = 30 * time.Minute
)

// GHArchive record kinds; they must match pipeline.GHArchiveKind*.
const (
	ghArchiveKindEventPrefix = "event:"
	ghArchiveKindHourEnd     = "hour_end"
)

// ghArchiveEventTypes are the GH Archive event types that code_event.v1 can carry.
var ghArchiveEventTypes = map[string]bool{
	"PushEvent":        true,
	"ReleaseEvent":     true,
	"WatchEvent":       true,
	"IssuesEvent":      true,
	"PullRequestEvent": true,
	"ForkEvent":        true,
}

var ghArchiveFileRe = regexp.MustCompile(`^(\d{4}-\d{2}-\d{2})-(\d{1,2})\.json(\.gz)?$`)

// errHourNotPublished means GH Archive has no file for the hour yet (HTTP 404).
var errHourNotPublished = errors.New("gharchive: hour not published")

// GHArchiveConfig configures the GH Archive source.
type GHArchiveConfig struct {
	BaseURL string // default https://data.gharchive.org; files are {BaseURL}/YYYY-MM-DD-H.json.gz
	// CacheDir is the cache root (HARVESTER_CACHE_DIR). Hour files are kept as downloaded, as
	// <CacheDir>/live/gharchive/YYYY-MM-DD-H.json.gz; --offline reads <CacheDir>/gharchive/.
	// A file of several MB (historically up to 150 MB) cannot go through cache.Store, which holds whole payloads in memory.
	CacheDir string
	// InitialLookback is how far back the first pass starts when there is no cursor (default 24h).
	InitialLookback time.Duration
	// MaxHoursPerPass bounds the hour files read by one pass (default 6).
	MaxHoursPerPass int
	// CacheRetention is how long a cached hour file at or before the cursor is kept (default 48h).
	CacheRetention time.Duration
	// Speed, when above zero, paces the events of a file by their created_at gaps divided by Speed
	// (60: an hour of events takes a minute). Zero publishes as fast as the file is read.
	Speed      float64
	Offline    bool
	HTTPClient *http.Client
	Metrics    *metrics.Metrics
	Logger     *slog.Logger
	Now        func() time.Time
}

// GHArchiveSource replays GH Archive hour files, keeping the events of the job's repositories.
type GHArchiveSource struct {
	cfg GHArchiveConfig
}

// NewGHArchiveSource creates a GHArchiveSource.
func NewGHArchiveSource(cfg GHArchiveConfig) *GHArchiveSource {
	if cfg.BaseURL == "" {
		cfg.BaseURL = defaultGHArchiveBaseURL
	}
	cfg.BaseURL = strings.TrimRight(cfg.BaseURL, "/")
	if cfg.CacheRetention <= 0 {
		cfg.CacheRetention = defaultGHArchiveCacheRetention
	}
	if cfg.InitialLookback <= 0 {
		cfg.InitialLookback = defaultGHArchiveInitialLookback
	}
	if cfg.MaxHoursPerPass <= 0 {
		cfg.MaxHoursPerPass = defaultGHArchiveMaxHours
	}
	if cfg.CacheDir == "" {
		cfg.CacheDir = filepath.Join("data", "cache")
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.HTTPClient == nil {
		// No overall Timeout: a file takes minutes. The download has its own context limit.
		cfg.HTTPClient = &http.Client{Transport: &http.Transport{
			Proxy:                 http.ProxyFromEnvironment,
			ResponseHeaderTimeout: time.Minute,
			TLSHandshakeTimeout:   15 * time.Second,
		}}
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &GHArchiveSource{cfg: cfg}
}

// Name returns "gharchive".
func (s *GHArchiveSource) Name() string { return ghArchiveName }

// OrderedCursor reports true: hours are read oldest first and only the hour_end marker carries a
// cursor, so the cursor moves to an hour only after the whole hour was acknowledged by Kafka.
func (s *GHArchiveSource) OrderedCursor() bool { return true }

// GHArchiveHourKey formats an hour as the cursor value, YYYY-MM-DD-HH (UTC). The hour is padded
// because the runner compares cursors as strings, and "…-9" would sort after "…-10".
func GHArchiveHourKey(h time.Time) string {
	return h.UTC().Format("2006-01-02-15")
}

// ghArchiveSourceHour formats an hour as in the file name and in source_hour: YYYY-MM-DD-H.
func ghArchiveSourceHour(h time.Time) string {
	h = h.UTC()
	return h.Format("2006-01-02") + "-" + strconv.Itoa(h.Hour())
}

// ParseGHArchiveHour parses YYYY-MM-DD-H or YYYY-MM-DD-HH.
func ParseGHArchiveHour(s string) (time.Time, error) {
	s = strings.TrimSpace(s)
	if len(s) < 12 || s[10] != '-' {
		return time.Time{}, fmt.Errorf("gharchive hour %q: want YYYY-MM-DD-H", s)
	}
	day, err := time.Parse("2006-01-02", s[:10])
	if err != nil {
		return time.Time{}, fmt.Errorf("gharchive hour %q: %w", s, err)
	}
	hour, err := strconv.Atoi(s[11:])
	if err != nil || hour < 0 || hour > 23 {
		return time.Time{}, fmt.Errorf("gharchive hour %q: bad hour", s)
	}
	return day.Add(time.Duration(hour) * time.Hour), nil
}

// Fetch streams the events of the job's repositories from the next hour files as RawRecords.
// The job's Repos are the union of the active projects' repositories. An online job without
// repositories reads nothing. Offline, without repositories, every event in the fixtures is kept.
func (s *GHArchiveSource) Fetch(ctx context.Context, job Job) (<-chan RawRecord, error) {
	repos := ghArchiveRepoSet(job.Repos)
	out := make(chan RawRecord, 8)
	go func() {
		defer close(out)
		if s.cfg.Offline {
			s.fetchOffline(ctx, repos, out)
			return
		}
		if len(repos) == 0 {
			s.cfg.Logger.Info("gharchive: no repositories in the job, nothing to read")
			return
		}
		s.fetchOnline(ctx, job, repos, out)
	}()
	return out, nil
}

func ghArchiveRepoSet(repos []string) map[string]bool {
	var set map[string]bool
	for _, r := range repos {
		r = strings.ToLower(strings.TrimSpace(r))
		if r == "" {
			continue
		}
		if set == nil {
			set = make(map[string]bool, len(repos))
		}
		set[r] = true
	}
	return set
}

func (s *GHArchiveSource) fetchOnline(ctx context.Context, job Job, repos map[string]bool, out chan<- RawRecord) {
	now := s.cfg.Now().UTC()
	currentHour := now.Truncate(time.Hour)
	// An hour file appears after the hour ends and takes a while to be written: the hour before the
	// previous one is the newest that is read.
	newest := currentHour.Add(-2 * time.Hour)

	var next, cursorHour time.Time
	if since := strings.TrimSpace(job.Since); since != "" {
		last, err := ParseGHArchiveHour(since)
		if err != nil {
			sendFatal(ctx, out, ghArchiveName, fmt.Errorf("gharchive cursor: %w", err))
			return
		}
		if canon := GHArchiveHourKey(last); since != canon {
			sendFatal(ctx, out, ghArchiveName, fmt.Errorf("gharchive cursor %q is not in the canonical form YYYY-MM-DD-HH (expected %q); fix harvest_cursors.cursor_value", since, canon))
			return
		}
		cursorHour = last
		next = last.Add(time.Hour)
	} else {
		next = now.Add(-s.cfg.InitialLookback).Truncate(time.Hour)
	}
	s.pruneCache(now, cursorHour)

	for n := 0; n < s.cfg.MaxHoursPerPass && !next.After(newest); n++ {
		if ctx.Err() != nil {
			return
		}
		path, err := s.ensureLocal(ctx, next)
		if errors.Is(err, errHourNotPublished) {
			if currentHour.Sub(next) <= ghArchiveMissingAfter {
				s.cfg.Logger.Info("gharchive: hour not published yet, pass ends", "hour", ghArchiveSourceHour(next))
				return
			}
			// An old hour that is still 404 may never appear, and the cursor would stay in front of it
			// forever. It is skipped only when the archive has published a later hour; a wrong BaseURL or a
			// long publication delay answers 404 for the later hour too, and then the pass stops.
			if ok, herr := s.hourExists(ctx, next.Add(time.Hour)); !ok {
				if ctx.Err() == nil {
					s.cfg.Logger.Warn("gharchive: old hour is 404 and no later hour is available, pass ends without skipping",
						"hour", ghArchiveSourceHour(next), "check_error", herr)
				}
				return
			}
			s.cfg.Logger.Warn("gharchive: hour is missing at the archive, skipped", "hour", ghArchiveSourceHour(next))
			s.cfg.Metrics.IncGHArchiveMissingHour()
			if err := s.sendHourEnd(ctx, next, out); err != nil {
				return
			}
			next = next.Add(time.Hour)
			continue
		}
		if err != nil {
			if ctx.Err() == nil {
				sendFatal(ctx, out, ghArchiveName, err)
			}
			return
		}
		if err := s.emitFile(ctx, path, next, repos, out); err != nil {
			if ctx.Err() == nil {
				// A truncated or corrupt cached file would fail the same way on every pass and hold the
				// cursor back for good: drop it so the next pass downloads the hour again.
				if rmErr := os.Remove(path); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
					s.cfg.Logger.Warn("gharchive: cannot remove broken cache file", "file", path, "error", rmErr)
				}
				sendFatal(ctx, out, ghArchiveName, err)
			}
			return
		}
		next = next.Add(time.Hour)
	}
}

// sendHourEnd sends the marker that carries the cursor of a finished (or skipped) hour.
func (s *GHArchiveSource) sendHourEnd(ctx context.Context, hour time.Time, out chan<- RawRecord) error {
	return sendRecord(ctx, out, RawRecord{
		Source:  ghArchiveName,
		Kind:    ghArchiveKindHourEnd,
		Fetched: s.cfg.Now().UTC(),
		Cursor:  GHArchiveHourKey(hour),
	})
}

// pruneCache removes leftovers of broken downloads and the hour files that are no newer than the cursor
// and older than the retention. Files after the cursor are kept: they have not been processed yet.
func (s *GHArchiveSource) pruneCache(now, cursorHour time.Time) {
	dir := filepath.Join(cache.LiveDir(s.cfg.CacheDir), ghArchiveName)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		path := filepath.Join(dir, e.Name())
		if strings.HasPrefix(e.Name(), ".tmp-") {
			_ = os.Remove(path)
			continue
		}
		m := ghArchiveFileRe.FindStringSubmatch(e.Name())
		if m == nil || cursorHour.IsZero() {
			continue
		}
		h, err := ParseGHArchiveHour(m[1] + "-" + m[2])
		if err != nil {
			continue
		}
		if !h.After(cursorHour) && now.Sub(h) > s.cfg.CacheRetention {
			if err := os.Remove(path); err != nil {
				s.cfg.Logger.Warn("gharchive: cannot remove old cache file", "file", path, "error", err)
			}
		}
	}
}

// ensureLocal returns the path of the cached hour file, downloading it on a miss. A 404 is
// errHourNotPublished.
func (s *GHArchiveSource) ensureLocal(ctx context.Context, hour time.Time) (string, error) {
	dir := filepath.Join(cache.LiveDir(s.cfg.CacheDir), ghArchiveName)
	name := ghArchiveSourceHour(hour) + ".json.gz"
	path := filepath.Join(dir, name)
	if st, err := os.Stat(path); err == nil && st.Mode().IsRegular() {
		s.cfg.Metrics.IncCacheHit(ghArchiveName)
		return path, nil
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", fmt.Errorf("gharchive cache mkdir: %w", err)
	}

	dctx, cancel := context.WithTimeout(ctx, ghArchiveDownloadLimit)
	defer cancel()
	url := s.cfg.BaseURL + "/" + name
	req, err := http.NewRequestWithContext(dctx, http.MethodGet, url, nil)
	if err != nil {
		return "", fmt.Errorf("gharchive build request: %w", err)
	}
	req.Header.Set("User-Agent", "scipulse-harvester")
	resp, err := s.cfg.HTTPClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("gharchive request %s: %w", name, err)
	}
	defer resp.Body.Close()
	s.cfg.Metrics.IncHTTPRequest(ghArchiveName, resp.StatusCode)
	switch {
	case resp.StatusCode == http.StatusNotFound:
		return "", errHourNotPublished
	case resp.StatusCode != http.StatusOK:
		return "", fmt.Errorf("gharchive HTTP %d for %s", resp.StatusCode, url)
	}

	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return "", fmt.Errorf("gharchive cache temp: %w", err)
	}
	tmpPath := tmp.Name()
	defer os.Remove(tmpPath) // no-op after the rename
	if _, err := io.Copy(tmp, resp.Body); err != nil {
		_ = tmp.Close()
		return "", fmt.Errorf("gharchive download %s: %w", name, err)
	}
	if err := tmp.Close(); err != nil {
		return "", fmt.Errorf("gharchive cache close: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return "", fmt.Errorf("gharchive cache rename: %w", err)
	}
	return path, nil
}

// fetchOffline reads the hour files directly under <CacheDir>/gharchive in time order.
func (s *GHArchiveSource) fetchOffline(ctx context.Context, repos map[string]bool, out chan<- RawRecord) {
	dir := filepath.Join(s.cfg.CacheDir, ghArchiveName)
	entries, err := os.ReadDir(dir)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			s.cfg.Logger.Error("gharchive offline cache list failed", "error", err)
		}
		return
	}
	type hourFile struct {
		hour time.Time
		path string
	}
	var files []hourFile
	for _, e := range entries {
		m := ghArchiveFileRe.FindStringSubmatch(e.Name())
		if e.IsDir() || m == nil {
			continue
		}
		h, err := ParseGHArchiveHour(m[1] + "-" + m[2])
		if err != nil {
			continue
		}
		files = append(files, hourFile{hour: h, path: filepath.Join(dir, e.Name())})
	}
	sort.Slice(files, func(i, j int) bool { return files[i].hour.Before(files[j].hour) })
	if len(files) > s.cfg.MaxHoursPerPass {
		s.cfg.Logger.Warn("gharchive: more offline files than MaxHoursPerPass, reading the oldest only",
			"files", len(files), "limit", s.cfg.MaxHoursPerPass)
		files = files[:s.cfg.MaxHoursPerPass]
	}
	for _, f := range files {
		if ctx.Err() != nil {
			return
		}
		s.cfg.Metrics.IncCacheHit(ghArchiveName)
		if err := s.emitFile(ctx, f.path, f.hour, repos, out); err != nil {
			if ctx.Err() == nil {
				s.cfg.Logger.Warn("gharchive offline file error", "file", filepath.Base(f.path), "error", err)
			}
			return
		}
	}
}

// ghArchiveLine is the part of an event the filter needs; the rest of the line is skipped.
type ghArchiveLine struct {
	ID        string `json:"id"`
	Type      string `json:"type"`
	CreatedAt string `json:"created_at"`
	Repo      *struct {
		Name string `json:"name"`
	} `json:"repo"`
}

// emitFile reads one hour file line by line and sends the events of repos, then the hour_end marker
// that carries the cursor. A bad line becomes one ParseError record; the file goes on. A read or
// gunzip error ends the file without a marker, so the cursor stays before the hour.
func (s *GHArchiveSource) emitFile(ctx context.Context, path string, hour time.Time, repos map[string]bool, out chan<- RawRecord) error {
	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("gharchive open %s: %w", filepath.Base(path), err)
	}
	defer f.Close()
	var src io.Reader = f
	if strings.HasSuffix(path, ".gz") {
		gz, err := gzip.NewReader(f)
		if err != nil {
			return fmt.Errorf("gharchive gunzip %s: %w", filepath.Base(path), err)
		}
		defer gz.Close()
		src = gz
	}
	return s.emitStream(ctx, src, hour, repos, out)
}

// emitStream is emitFile on an already opened stream.
func (s *GHArchiveSource) emitStream(ctx context.Context, src io.Reader, hour time.Time, repos map[string]bool, out chan<- RawRecord) error {
	sourceHour := ghArchiveSourceHour(hour)
	kind := ghArchiveKindEventPrefix + sourceHour
	lr := newLineReader(src, ghArchiveMaxLine)
	pace := newGHArchivePacer(s.cfg.Speed)

	for {
		line, tooLong, err := lr.next()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return fmt.Errorf("gharchive read %s: %w", sourceHour, err)
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		line = trimSpaceBytes(line)
		if len(line) == 0 {
			continue
		}
		fetched := s.cfg.Now().UTC()
		if tooLong {
			if repos != nil {
				// Known loss: a line over the limit that belongs to a watched repository is dropped too, because
				// the repository of a truncated line cannot be read. Accepted: such lines are rare and huge.
				// With a repository filter the line cannot be matched to a repository, and a single bad line
				// must not flood the DLQ: count it and move on.
				s.cfg.Logger.Warn("gharchive: line over the size limit dropped", "hour", sourceHour, "limit", ghArchiveMaxLine)
				s.cfg.Metrics.IncGHArchiveLongLine()
				continue
			}
			body := append([]byte(nil), line[:min(len(line), ghArchiveDLQBody)]...)
			rec := RawRecord{Source: ghArchiveName, Kind: kind, Body: body, Fetched: fetched,
				ParseError: fmt.Errorf("gharchive %s: line longer than %d bytes", sourceHour, ghArchiveMaxLine)}
			if err := sendRecord(ctx, out, rec); err != nil {
				return err
			}
			continue
		}

		var ev ghArchiveLine
		if err := json.Unmarshal(line, &ev); err != nil {
			body := append([]byte(nil), line[:min(len(line), ghArchiveDLQBody)]...)
			rec := RawRecord{Source: ghArchiveName, Kind: kind, Body: body, Fetched: fetched,
				ParseError: fmt.Errorf("gharchive %s: json decode: %w", sourceHour, err)}
			if err := sendRecord(ctx, out, rec); err != nil {
				return err
			}
			continue
		}
		if !ghArchiveEventTypes[ev.Type] {
			continue
		}
		if repos != nil && (ev.Repo == nil || !repos[strings.ToLower(strings.TrimSpace(ev.Repo.Name))]) {
			continue
		}
		if t, err := time.Parse(time.RFC3339, ev.CreatedAt); err == nil {
			if err := pace.wait(ctx, t); err != nil {
				return err
			}
		}
		rec := RawRecord{
			Source:  ghArchiveName,
			ID:      strings.TrimSpace(ev.ID),
			Kind:    kind,
			Body:    append([]byte(nil), line...),
			Fetched: s.cfg.Now().UTC(),
		}
		if err := sendRecord(ctx, out, rec); err != nil {
			return err
		}
	}
	return s.sendHourEnd(ctx, hour, out)
}

// lineReader returns the lines of a stream one at a time, holding one line in memory at most.
// A line over max bytes is returned truncated to max with tooLong set, and the rest is discarded.
type lineReader struct {
	r   *bufio.Reader
	buf []byte
	max int
}

func newLineReader(r io.Reader, max int) *lineReader {
	return &lineReader{r: bufio.NewReaderSize(r, 64<<10), max: max}
}

// next returns the next line without its newline. The slice is valid until the next call.
// io.EOF comes after the last line, also when the stream does not end with a newline.
func (l *lineReader) next() (line []byte, tooLong bool, err error) {
	l.buf = l.buf[:0]
	for {
		chunk, err := l.r.ReadSlice('\n')
		if room := l.max - len(l.buf); len(chunk) > room {
			l.buf = append(l.buf, chunk[:room]...)
			tooLong = true
		} else {
			l.buf = append(l.buf, chunk...)
		}
		switch {
		case err == nil:
			return trimEOL(l.buf), tooLong, nil
		case errors.Is(err, bufio.ErrBufferFull):
			continue
		case errors.Is(err, io.EOF):
			if len(l.buf) == 0 {
				return nil, false, io.EOF
			}
			return trimEOL(l.buf), tooLong, nil
		default:
			return nil, false, err
		}
	}
}

func trimEOL(b []byte) []byte {
	for len(b) > 0 && (b[len(b)-1] == '\n' || b[len(b)-1] == '\r') {
		b = b[:len(b)-1]
	}
	return b
}

func trimSpaceBytes(b []byte) []byte {
	start, end := 0, len(b)
	for start < end && (b[start] == ' ' || b[start] == '\t') {
		start++
	}
	for end > start && (b[end-1] == ' ' || b[end-1] == '\t') {
		end--
	}
	return b[start:end]
}

// ghArchivePacer replays events at speed times real time: it sleeps the created_at gap between
// two events divided by speed. Speed 0 never sleeps.
type ghArchivePacer struct {
	speed float64
	prev  time.Time
}

func newGHArchivePacer(speed float64) *ghArchivePacer { return &ghArchivePacer{speed: speed} }

func (p *ghArchivePacer) wait(ctx context.Context, t time.Time) error {
	if p.speed <= 0 {
		return nil
	}
	prev := p.prev
	if t.After(prev) {
		p.prev = t
	}
	if prev.IsZero() || !t.After(prev) {
		return nil
	}
	timer := time.NewTimer(time.Duration(float64(t.Sub(prev)) / p.speed))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// RequiresJobs reports true online: without repositories there is nothing to read, so the runner must
// not run a general job (it would record a success for the scope "default"). Offline runs read the
// fixtures under the general job.
func (s *GHArchiveSource) RequiresJobs() bool { return !s.cfg.Offline }

// hourExists asks with HEAD whether the archive has a file for hour. Any answer but 200, and any
// transport error, is "no".
func (s *GHArchiveSource) hourExists(ctx context.Context, hour time.Time) (bool, error) {
	hctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	url := s.cfg.BaseURL + "/" + ghArchiveSourceHour(hour) + ".json.gz"
	req, err := http.NewRequestWithContext(hctx, http.MethodHead, url, nil)
	if err != nil {
		return false, err
	}
	req.Header.Set("User-Agent", "scipulse-harvester")
	resp, err := s.cfg.HTTPClient.Do(req)
	if err != nil {
		return false, err
	}
	_ = resp.Body.Close()
	s.cfg.Metrics.IncHTTPRequest(ghArchiveName, resp.StatusCode)
	if resp.StatusCode != http.StatusOK {
		return false, fmt.Errorf("HEAD %s: HTTP %d", url, resp.StatusCode)
	}
	return true, nil
}
