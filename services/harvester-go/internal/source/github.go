package source

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/scipulse/scipulse/services/harvester-go/internal/cache"
	"github.com/scipulse/scipulse/services/harvester-go/internal/metrics"
	"github.com/scipulse/scipulse/services/harvester-go/internal/ratelimit"
	"github.com/scipulse/scipulse/services/harvester-go/internal/state"
)

const (
	defaultGitHubBaseURL = "https://api.github.com"
	githubMaxRetries     = 5
	githubMaxBody        = 32 << 20
	// githubReleasesPerPage is the GitHub maximum page size; a full page means there may be a next one.
	githubReleasesPerPage = 100
	// githubMaxReleasePages caps the release pages of one repository (1000 releases) to protect the daily budget.
	githubMaxReleasePages = 10
	githubName            = "github"
	githubReasonHTTP404   = "http_404" // same code as pipeline.ReasonHTTP404; source must not import pipeline
)

// ETagStore keeps the ETag of a request URL (table http_etags).
type ETagStore interface {
	GetETag(ctx context.Context, url string) (state.ETagEntry, bool, error)
	SaveETag(ctx context.Context, entry state.ETagEntry) error
}

// GitHubConfig configures the GitHub REST source.
type GitHubConfig struct {
	BaseURL     string // default https://api.github.com
	Token       string // optional; never logged
	Offline     bool
	HTTPClient  *http.Client
	Cache       cache.Store
	ETags       ETagStore
	Limiter     *ratelimit.TokenBucket
	Budget      *ratelimit.BudgetTracker
	DailyBudget *int
	Metrics     *metrics.Metrics
	Logger      *slog.Logger
	// Now is the clock for Fetched, Cursor and ETag rows (tests inject it).
	Now func() time.Time
}

// GitHubSource fetches repository snapshots and releases from the GitHub REST API.
type GitHubSource struct {
	cfg GitHubConfig
}

// NewGitHubSource creates a GitHubSource.
func NewGitHubSource(cfg GitHubConfig) *GitHubSource {
	if cfg.BaseURL == "" {
		cfg.BaseURL = defaultGitHubBaseURL
	}
	cfg.BaseURL = strings.TrimRight(cfg.BaseURL, "/")
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 45 * time.Second}
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &GitHubSource{cfg: cfg}
}

// Name returns "github".
func (s *GitHubSource) Name() string { return githubName }

// OrderedCursor reports false: the cursor is the fetch time and moves after the whole job.
func (s *GitHubSource) OrderedCursor() bool { return false }

// Fetch streams repository and release records for job.Repos.
func (s *GitHubSource) Fetch(ctx context.Context, job Job) (<-chan RawRecord, error) {
	out := make(chan RawRecord, 64)
	go func() {
		defer close(out)
		if s.cfg.Offline {
			s.fetchOffline(ctx, out)
			return
		}
		s.fetchOnline(ctx, job, out)
	}()
	return out, nil
}

func (s *GitHubSource) stamp() (time.Time, string) {
	now := s.cfg.Now().UTC()
	return now, now.Format(time.RFC3339)
}

func (s *GitHubSource) fetchOffline(ctx context.Context, out chan<- RawRecord) {
	if s.cfg.Cache == nil {
		s.cfg.Logger.Warn("offline mode enabled without cache store", "source", githubName)
		return
	}
	pages, err := s.cfg.Cache.List(githubName)
	if err != nil {
		s.cfg.Logger.Error("github offline cache list failed", "error", err)
		return
	}
	now, cursor := s.stamp()
	for _, page := range pages {
		if ctx.Err() != nil {
			return
		}
		s.cfg.Metrics.IncCacheHit(githubName)
		if err := s.emitOfflinePage(ctx, page, now, cursor, out); err != nil {
			return
		}
	}
}

// emitOfflinePage classifies a cached response by its content: array = releases,
// object with full_name = repository, {"message":"Not Found"} = 404, anything else = parse error.
func (s *GitHubSource) emitOfflinePage(ctx context.Context, page []byte, now time.Time, cursor string, out chan<- RawRecord) error {
	base := RawRecord{Source: githubName, Fetched: now, Cursor: cursor}
	bad := func(err error) error {
		rec := base
		rec.Body, rec.ParseError = page, err
		return sendRecord(ctx, out, rec)
	}
	trimmed := strings.TrimSpace(string(page))
	if strings.HasPrefix(trimmed, "[") {
		var items []json.RawMessage
		if err := json.Unmarshal(page, &items); err != nil {
			return bad(fmt.Errorf("github releases json decode: %w", err))
		}
		for _, it := range items {
			rec := base
			rec.Kind, rec.Body = "release", it
			if err := sendRecord(ctx, out, rec); err != nil {
				return err
			}
		}
		return nil
	}
	var obj struct {
		FullName string `json:"full_name"`
		Message  string `json:"message"`
	}
	if err := json.Unmarshal(page, &obj); err != nil {
		return bad(fmt.Errorf("github json decode: %w", err))
	}
	switch {
	case obj.FullName != "":
		rec := base
		rec.Kind, rec.ID, rec.Body = "repo", obj.FullName, page
		return sendRecord(ctx, out, rec)
	case obj.Message == "Not Found":
		rec := base
		rec.Kind, rec.Body = "repo", page
		rec.FetchReason, rec.ParseError = githubReasonHTTP404, errors.New("github HTTP 404")
		return sendRecord(ctx, out, rec)
	default:
		return bad(errors.New("github payload is neither a repository, a release list nor Not Found"))
	}
}

func (s *GitHubSource) fetchOnline(ctx context.Context, job Job, out chan<- RawRecord) {
	if len(job.Repos) == 0 {
		return
	}
	if s.cfg.Token == "" {
		s.cfg.Logger.Warn("GITHUB_TOKEN is not set: unauthenticated GitHub API limit is 60 requests/hour")
	}
	for _, full := range job.Repos {
		full = strings.TrimSpace(full)
		if full == "" {
			continue
		}
		if ctx.Err() != nil {
			return
		}
		repoURL := s.cfg.BaseURL + "/repos/" + full
		body, status, err := s.getCached(ctx, repoURL)
		if err != nil {
			s.fatal(ctx, out, err)
			return
		}
		now, cursor := s.stamp()
		if status == http.StatusNotFound {
			rec := RawRecord{
				Source: githubName, Kind: "repo", ID: full, Body: body, Fetched: now, Cursor: cursor,
				FetchReason: githubReasonHTTP404, ParseError: fmt.Errorf("github HTTP 404 for %s", repoURL),
			}
			if sendRecord(ctx, out, rec) != nil {
				return
			}
			continue
		}
		if sendRecord(ctx, out, RawRecord{Source: githubName, Kind: "repo", ID: full, Body: body, Fetched: now, Cursor: cursor}) != nil {
			return
		}

		if !s.fetchReleases(ctx, out, repoURL, full, now, cursor) {
			return
		}
	}
}

// releasesPageURL keeps the first page URL as before pagination, so its cached body and ETag stay valid.
func releasesPageURL(repoURL string, page int) string {
	u := repoURL + "/releases?per_page=" + strconv.Itoa(githubReleasesPerPage)
	if page > 1 {
		u += "&page=" + strconv.Itoa(page)
	}
	return u
}

// fetchReleases walks the release pages of one repository (newest first) until a page is not full,
// up to githubMaxReleasePages. It returns false when the whole fetch must stop (fatal error sent or
// context done); a page that is not a JSON array becomes one DLQ record and ends this repository.
func (s *GitHubSource) fetchReleases(ctx context.Context, out chan<- RawRecord, repoURL, full string, now time.Time, cursor string) bool {
	for page := 1; page <= githubMaxReleasePages; page++ {
		relURL := releasesPageURL(repoURL, page)
		relBody, _, err := s.getCached(ctx, relURL)
		if err != nil {
			s.fatal(ctx, out, err)
			return false
		}
		var items []json.RawMessage
		if err := json.Unmarshal(relBody, &items); err != nil {
			rec := RawRecord{Source: githubName, Kind: "release", ID: full, Body: relBody, Fetched: now, Cursor: cursor,
				ParseError: fmt.Errorf("github releases json decode: %w", err)}
			return sendRecord(ctx, out, rec) == nil
		}
		for _, it := range items {
			if sendRecord(ctx, out, RawRecord{Source: githubName, Kind: "release", ID: full, Body: it, Fetched: now, Cursor: cursor}) != nil {
				return false
			}
		}
		if len(items) < githubReleasesPerPage {
			return true
		}
		if page == githubMaxReleasePages {
			s.cfg.Logger.Warn("github release pages capped", "repo", full, "pages", githubMaxReleasePages)
		}
	}
	return true
}

func (s *GitHubSource) fatal(ctx context.Context, out chan<- RawRecord, err error) {
	if ctx.Err() == nil {
		sendFatal(ctx, out, githubName, err)
	}
}

// getCached performs a conditional GET. It returns the body to emit and the HTTP status that
// decided it (200, 304 served from cache, or 404). Other outcomes are errors.
func (s *GitHubSource) getCached(ctx context.Context, reqURL string) ([]byte, int, error) {
	var cached []byte
	etag := ""
	if s.cfg.ETags != nil && s.cfg.Cache != nil {
		entry, ok, err := s.cfg.ETags.GetETag(ctx, reqURL)
		if err != nil {
			return nil, 0, fmt.Errorf("github read etag: %w", err)
		}
		if ok && entry.ETag != "" {
			if body, hit, err := s.cfg.Cache.Get(githubName, reqURL); err == nil && hit {
				etag, cached = entry.ETag, body
			}
		}
	}

	if s.cfg.Budget != nil {
		if _, _, err := s.cfg.Budget.Check(ctx, githubName); err != nil {
			return nil, 0, fmt.Errorf("github daily budget: %w", err)
		}
	}

	body, hdr, code, err := s.doWithRetry(ctx, reqURL, etag)
	if err != nil {
		return nil, 0, err
	}
	now := s.cfg.Now().UTC()

	switch {
	case code == http.StatusNotModified:
		if cached == nil {
			return nil, 0, fmt.Errorf("github HTTP 304 without a cached body for %s", reqURL)
		}
		s.saveETag(ctx, reqURL, etag, code, now)
		return cached, code, nil
	case code == http.StatusOK:
		s.consume(ctx)
		if s.cfg.Cache != nil {
			if err := s.cfg.Cache.Put(githubName, reqURL, body); err != nil {
				// No body in the cache: do not remember the ETag, or the next 304 has nothing to serve.
				s.cfg.Logger.Warn("github cache put failed", "error", err)
				return body, code, nil
			}
		}
		s.saveETag(ctx, reqURL, hdr.Get("ETag"), code, now)
		return body, code, nil
	case code == http.StatusNotFound:
		s.consume(ctx)
		return body, code, nil
	default:
		return nil, 0, fmt.Errorf("github HTTP %d for %s", code, reqURL)
	}
}

func (s *GitHubSource) consume(ctx context.Context) {
	if s.cfg.Budget == nil {
		return
	}
	if _, _, err := s.cfg.Budget.Consume(ctx, githubName, 1, s.cfg.DailyBudget); err != nil && !errors.Is(err, ratelimit.ErrBudgetExhausted) {
		s.cfg.Logger.Warn("github budget consume failed", "error", err)
	}
}

func (s *GitHubSource) saveETag(ctx context.Context, reqURL, etag string, code int, now time.Time) {
	if s.cfg.ETags == nil || etag == "" {
		return
	}
	if err := s.cfg.ETags.SaveETag(ctx, state.ETagEntry{URL: reqURL, ETag: etag, LastStatus: int16(code), FetchedAt: now}); err != nil {
		s.cfg.Logger.Warn("github save etag failed", "error", err)
	}
}

// doWithRetry sends one GET. 429, 503 and 403 with Retry-After are retried up to githubMaxRetries
// times; every response is counted in the metrics. The status is returned for any final response.
func (s *GitHubSource) doWithRetry(ctx context.Context, reqURL, etag string) ([]byte, http.Header, int, error) {
	for attempt := 0; ; attempt++ {
		if s.cfg.Limiter != nil {
			if err := s.cfg.Limiter.Wait(ctx); err != nil {
				return nil, nil, 0, err
			}
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
		if err != nil {
			return nil, nil, 0, fmt.Errorf("github build request: %w", err)
		}
		req.Header.Set("Accept", "application/vnd.github+json")
		req.Header.Set("X-GitHub-Api-Version", "2022-11-28")
		req.Header.Set("User-Agent", "scipulse-harvester")
		if s.cfg.Token != "" {
			req.Header.Set("Authorization", "Bearer "+s.cfg.Token)
		}
		if etag != "" {
			req.Header.Set("If-None-Match", etag)
		}
		resp, err := s.cfg.HTTPClient.Do(req)
		if err != nil {
			return nil, nil, 0, fmt.Errorf("github request: %w", err)
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, githubMaxBody+1))
		_ = resp.Body.Close()
		code := resp.StatusCode
		s.cfg.Metrics.IncHTTPRequest(githubName, code)
		if rem, err := strconv.Atoi(resp.Header.Get("X-RateLimit-Remaining")); err == nil {
			s.cfg.Metrics.SetBudgetRemaining(githubName, rem)
		}
		if readErr != nil {
			return nil, nil, 0, fmt.Errorf("github read body: %w", readErr)
		}
		if len(body) > githubMaxBody {
			return nil, nil, 0, fmt.Errorf("github response too large (over %d bytes) for %s", githubMaxBody, reqURL)
		}

		retryable := code == http.StatusTooManyRequests || code == http.StatusServiceUnavailable ||
			(code == http.StatusForbidden && resp.Header.Get("Retry-After") != "")
		if !retryable {
			return body, resp.Header, code, nil
		}
		if attempt >= githubMaxRetries {
			return nil, nil, 0, fmt.Errorf("github HTTP %d after %d retries for %s", code, githubMaxRetries, reqURL)
		}
		wait := parseRetryAfter(resp.Header.Get("Retry-After"))
		s.cfg.Logger.Warn("github rate limited or unavailable, respecting Retry-After",
			"status", code, "wait", wait, "attempt", attempt+1)
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, nil, 0, ctx.Err()
		case <-timer.C:
		}
	}
}
