package source

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/scipulse/scipulse/services/harvester-go/internal/cache"
	"github.com/scipulse/scipulse/services/harvester-go/internal/metrics"
	"github.com/scipulse/scipulse/services/harvester-go/internal/ratelimit"
)

const (
	defaultZenodoBaseURL  = "https://zenodo.org/api"
	defaultZenodoPageSize = 25
	// maxZenodoPageSize: anonymous Zenodo requests reject size > 25 with HTTP 400
	// ("Page size cannot be greater than 25"); the harvester sends no Zenodo token.
	maxZenodoPageSize    = 25
	minZenodoPoliteDelay = time.Second
	zenodoMaxRetries     = 5
	zenodoName           = "zenodo"
)

// ZenodoConfig configures the Zenodo records source.
type ZenodoConfig struct {
	BaseURL  string // default https://zenodo.org/api; requests go to {BaseURL}/records
	PageSize int    // default 25, never above 25 (anonymous API limit)
	// PoliteDelay is the pause between requests. It is never below 1 s.
	PoliteDelay time.Duration
	Offline     bool
	HTTPClient  *http.Client
	Cache       cache.Store
	Metrics     *metrics.Metrics
	Logger      *slog.Logger
	Now         func() time.Time
}

// ZenodoSource fetches Zenodo records that reference a GitHub repository.
type ZenodoSource struct {
	cfg     ZenodoConfig
	limiter *ratelimit.TokenBucket
}

// NewZenodoSource creates a ZenodoSource (requests at least 1 s apart).
func NewZenodoSource(cfg ZenodoConfig) *ZenodoSource {
	if cfg.BaseURL == "" {
		cfg.BaseURL = defaultZenodoBaseURL
	}
	cfg.BaseURL = strings.TrimRight(cfg.BaseURL, "/")
	if cfg.PageSize <= 0 {
		cfg.PageSize = defaultZenodoPageSize
	}
	if cfg.PageSize > maxZenodoPageSize {
		cfg.PageSize = maxZenodoPageSize
	}
	if cfg.PoliteDelay < minZenodoPoliteDelay {
		cfg.PoliteDelay = minZenodoPoliteDelay
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 45 * time.Second}
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &ZenodoSource{cfg: cfg, limiter: ratelimit.NewIntervalLimiter(cfg.PoliteDelay, 1)}
}

// Name returns "zenodo".
func (s *ZenodoSource) Name() string { return zenodoName }

// OrderedCursor reports false: the cursor moves after the whole job.
func (s *ZenodoSource) OrderedCursor() bool { return false }

type zenodoResponse struct {
	Hits struct {
		Hits []json.RawMessage `json:"hits"`
	} `json:"hits"`
	Links struct {
		Next string `json:"next"`
	} `json:"links"`
}

type zenodoHitMeta struct {
	DOI     string `json:"doi"`
	Updated string `json:"updated"`
}

// Fetch streams Zenodo hits as RawRecords.
func (s *ZenodoSource) Fetch(ctx context.Context, job Job) (<-chan RawRecord, error) {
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

func (s *ZenodoSource) fetchOffline(ctx context.Context, out chan<- RawRecord) {
	if s.cfg.Cache == nil {
		s.cfg.Logger.Warn("offline mode enabled without cache store", "source", zenodoName)
		return
	}
	pages, err := s.cfg.Cache.List(zenodoName)
	if err != nil {
		s.cfg.Logger.Error("zenodo offline cache list failed", "error", err)
		return
	}
	now := s.cfg.Now().UTC()
	for _, page := range pages {
		if ctx.Err() != nil {
			return
		}
		s.cfg.Metrics.IncCacheHit(zenodoName)
		if _, err := s.emitPage(ctx, page, now, out); err != nil && ctx.Err() == nil {
			s.cfg.Logger.Warn("zenodo offline page error", "error", err)
		}
	}
}

func (s *ZenodoSource) fetchOnline(ctx context.Context, job Job, out chan<- RawRecord) {
	for _, full := range job.Repos {
		full = strings.TrimSpace(full)
		if full == "" {
			continue
		}
		reqURL := s.buildURL(queryForRepo(full, job.Since))
		for reqURL != "" {
			if ctx.Err() != nil {
				return
			}
			body, err := s.getWithRetry(ctx, reqURL)
			if err != nil {
				if ctx.Err() == nil {
					sendFatal(ctx, out, zenodoName, err)
				}
				return
			}
			if s.cfg.Cache != nil {
				if err := s.cfg.Cache.Put(zenodoName, reqURL, body); err != nil {
					s.cfg.Logger.Warn("zenodo cache put failed", "error", err)
				}
			}
			next, err := s.emitPage(ctx, body, s.cfg.Now().UTC(), out)
			if err != nil {
				if ctx.Err() == nil {
					sendFatal(ctx, out, zenodoName, err)
				}
				return
			}
			if next == reqURL {
				sendFatal(ctx, out, zenodoName, fmt.Errorf("zenodo links.next did not advance: %s", next))
				return
			}
			reqURL = next
		}
	}
}

// queryForRepo is the Zenodo search query for records that reference the repository.
func queryForRepo(full, since string) string {
	q := `related.identifier:"https://github.com/` + full + `"`
	if since = strings.TrimSpace(since); since != "" {
		q += " AND updated:[" + since + " TO *]"
	}
	return q
}

func (s *ZenodoSource) buildURL(query string) string {
	u, _ := url.Parse(s.cfg.BaseURL + "/records")
	q := u.Query()
	q.Set("q", query)
	q.Set("size", strconv.Itoa(s.cfg.PageSize))
	q.Set("sort", "mostrecent")
	u.RawQuery = q.Encode()
	return u.String()
}

// getWithRetry performs one API request. 429 and 503 are retried after Retry-After, at most
// zenodoMaxRetries times; any other non-200 status is an error.
func (s *ZenodoSource) getWithRetry(ctx context.Context, reqURL string) ([]byte, error) {
	for attempt := 0; ; attempt++ {
		if err := s.limiter.Wait(ctx); err != nil {
			return nil, err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
		if err != nil {
			return nil, fmt.Errorf("zenodo build request: %w", err)
		}
		req.Header.Set("User-Agent", "scipulse-harvester")
		req.Header.Set("Accept", "application/json")

		resp, err := s.cfg.HTTPClient.Do(req)
		if err != nil {
			return nil, fmt.Errorf("zenodo request: %w", err)
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
		_ = resp.Body.Close()
		s.cfg.Metrics.IncHTTPRequest(zenodoName, resp.StatusCode)
		if readErr != nil {
			return nil, fmt.Errorf("zenodo read body: %w", readErr)
		}
		if resp.StatusCode == http.StatusOK {
			return body, nil
		}
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable {
			if attempt >= zenodoMaxRetries {
				return nil, fmt.Errorf("zenodo HTTP %d after %d retries for %s", resp.StatusCode, zenodoMaxRetries, reqURL)
			}
			wait := parseRetryAfter(resp.Header.Get("Retry-After"))
			s.cfg.Logger.Warn("zenodo rate limited or unavailable, respecting Retry-After",
				"status", resp.StatusCode, "wait", wait, "attempt", attempt+1)
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil, ctx.Err()
			case <-timer.C:
			}
			continue
		}
		return nil, fmt.Errorf("zenodo HTTP %d for %s", resp.StatusCode, reqURL)
	}
}

// emitPage sends the hits of one page and returns links.next. An undecodable page is sent as one
// ParseError record (its bytes reach the DLQ) and the returned error ends the pass.
func (s *ZenodoSource) emitPage(ctx context.Context, page []byte, fetchedAt time.Time, out chan<- RawRecord) (string, error) {
	var resp zenodoResponse
	if decErr := json.Unmarshal(page, &resp); decErr != nil {
		err := fmt.Errorf("zenodo json decode: %w", decErr)
		_ = sendRecord(ctx, out, RawRecord{Source: zenodoName, Kind: "record", Body: page, Fetched: fetchedAt, ParseError: err})
		return "", err
	}
	for _, rawHit := range resp.Hits.Hits {
		rec := RawRecord{Source: zenodoName, Kind: "record", Body: rawHit, Fetched: fetchedAt}
		var meta zenodoHitMeta
		if decErr := json.Unmarshal(rawHit, &meta); decErr != nil {
			rec.ParseError = fmt.Errorf("zenodo hit json decode: %w", decErr)
		} else {
			rec.ID = strings.TrimSpace(meta.DOI)
			rec.Cursor = strings.TrimSpace(meta.Updated)
		}
		if err := sendRecord(ctx, out, rec); err != nil {
			return "", err
		}
	}
	return strings.TrimSpace(resp.Links.Next), nil
}
