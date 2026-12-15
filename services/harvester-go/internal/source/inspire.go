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
	defaultInspireBaseURL = "https://inspirehep.net/api"
	defaultInspireQuery   = "primarch hep-ex"
	// 25, not 100: a page of 100 hits with full author lists (collaboration papers, thousands of authors
	// with affiliations) reached 32 MB and the harvester (mem_limit 128m) was OOM-killed (H3 live, 2026-12-15).
	defaultInspirePageSize = 25
	defaultInspireLookback = 168 * time.Hour
	minInspirePoliteDelay  = time.Second
	inspireMaxRetries      = 5
	inspireMaxTotal        = 10000 // INSPIRE does not paginate deeper than this
	inspireDateLayout      = "2006-01-02"
	inspireFields          = "control_number,titles,abstracts,dois,arxiv_eprints,authors.full_name,authors.ids,authors.affiliations,inspire_categories,earliest_date,citation_count,publication_info,public_notes,urls"
)

// InspireConfig configures the INSPIRE literature source.
type InspireConfig struct {
	BaseURL string // default https://inspirehep.net/api; requests go to {BaseURL}/literature
	// Query is the general query for jobs without keywords (default "primarch hep-ex").
	Query    string
	PageSize int // default 25 (see defaultInspirePageSize)
	// PoliteDelay is the pause between requests. It is never below 1 s: 0 or a smaller value means 1 s.
	PoliteDelay time.Duration
	// InitialLookback bounds the first run without a cursor: du >= now - InitialLookback (default 168 h).
	InitialLookback time.Duration
	Offline         bool
	HTTPClient      *http.Client
	Cache           cache.Store
	Metrics         *metrics.Metrics
	Logger          *slog.Logger
	// Now is the clock for the first-run lookback date (tests inject it).
	Now func() time.Time
}

// InspireSource fetches literature records from the INSPIRE REST API.
type InspireSource struct {
	cfg     InspireConfig
	limiter *ratelimit.TokenBucket
}

// NewInspireSource creates an InspireSource with polite defaults (requests at least 1 s apart).
func NewInspireSource(cfg InspireConfig) *InspireSource {
	if cfg.BaseURL == "" {
		cfg.BaseURL = defaultInspireBaseURL
	}
	cfg.BaseURL = strings.TrimRight(cfg.BaseURL, "/")
	if strings.TrimSpace(cfg.Query) == "" {
		cfg.Query = defaultInspireQuery
	}
	if cfg.PageSize <= 0 {
		cfg.PageSize = defaultInspirePageSize
	}
	if cfg.PoliteDelay < minInspirePoliteDelay {
		cfg.PoliteDelay = minInspirePoliteDelay
	}
	if cfg.InitialLookback <= 0 {
		cfg.InitialLookback = defaultInspireLookback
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
	return &InspireSource{
		cfg:     cfg,
		limiter: ratelimit.NewIntervalLimiter(cfg.PoliteDelay, 1),
	}
}

// Name returns "inspire".
func (s *InspireSource) Name() string {
	return "inspire"
}

// OrderedCursor reports false: hits are not guaranteed to arrive in hit.updated order, so the
// cursor moves only after the whole job has been acknowledged.
func (s *InspireSource) OrderedCursor() bool {
	return false
}

type inspireResponse struct {
	Hits struct {
		Hits  []json.RawMessage `json:"hits"`
		Total int               `json:"total"`
	} `json:"hits"`
	Links struct {
		Next string `json:"next"`
	} `json:"links"`
}

type inspireHitMeta struct {
	Updated  string `json:"updated"`
	Metadata struct {
		ControlNumber int `json:"control_number"`
	} `json:"metadata"`
}

// Fetch streams INSPIRE literature hits as RawRecords.
func (s *InspireSource) Fetch(ctx context.Context, job Job) (<-chan RawRecord, error) {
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

func (s *InspireSource) fetchOffline(ctx context.Context, out chan<- RawRecord) {
	if s.cfg.Cache == nil {
		s.cfg.Logger.Warn("offline mode enabled without cache store", "source", "inspire")
		return
	}
	pages, err := s.cfg.Cache.List("inspire")
	if err != nil {
		s.cfg.Logger.Error("inspire offline cache list failed", "error", err)
		return
	}
	now := s.cfg.Now().UTC()
	for idx, page := range pages {
		if ctx.Err() != nil {
			return
		}
		s.cfg.Metrics.IncCacheHit("inspire")
		// A broken cached page is emitted as a ParseError record (DLQ); offline runs continue.
		if _, err := s.emitPage(ctx, page, now, fmt.Sprintf("offline-%d", idx), out, false); err != nil && ctx.Err() == nil {
			s.cfg.Logger.Warn("inspire offline page framing error", "page", idx, "error", err)
		}
	}
}

func (s *InspireSource) fetchOnline(ctx context.Context, job Job, out chan<- RawRecord) {
	reqURL := s.buildURL(s.queryFor(job))
	for reqURL != "" {
		if ctx.Err() != nil {
			return
		}
		body, err := s.getWithRetry(ctx, reqURL)
		if err != nil {
			if ctx.Err() == nil {
				sendFatal(ctx, out, "inspire", err)
			}
			return
		}

		if s.cfg.Cache != nil {
			if err := s.cfg.Cache.Put("inspire", reqURL, body); err != nil {
				s.cfg.Logger.Warn("inspire cache put failed", "error", err)
			}
		}

		next, err := s.emitPage(ctx, body, s.cfg.Now().UTC(), reqURL, out, true)
		if err != nil {
			if ctx.Err() == nil {
				sendFatal(ctx, out, "inspire", err)
			}
			return
		}
		if next == reqURL {
			sendFatal(ctx, out, "inspire", fmt.Errorf("inspire links.next did not advance: %s", next))
			return
		}
		reqURL = next
	}
}

// getWithRetry performs one API request. 429 and 503 are retried after Retry-After, at most
// inspireMaxRetries times; any other non-200 status is an error and is not retried.
func (s *InspireSource) getWithRetry(ctx context.Context, reqURL string) ([]byte, error) {
	for attempt := 0; ; attempt++ {
		if err := s.limiter.Wait(ctx); err != nil {
			return nil, err
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
		if err != nil {
			return nil, fmt.Errorf("inspire build request: %w", err)
		}
		req.Header.Set("User-Agent", "SciPulse-Harvester/1.0")
		req.Header.Set("Accept", "application/json")

		resp, err := s.cfg.HTTPClient.Do(req)
		if err != nil {
			return nil, fmt.Errorf("inspire request: %w", err)
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
		_ = resp.Body.Close()
		s.cfg.Metrics.IncHTTPRequest("inspire", resp.StatusCode)

		if readErr != nil {
			return nil, fmt.Errorf("inspire read body: %w", readErr)
		}
		if resp.StatusCode == http.StatusOK {
			return body, nil
		}
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable {
			if attempt >= inspireMaxRetries {
				return nil, fmt.Errorf("inspire HTTP %d after %d retries for %s", resp.StatusCode, inspireMaxRetries, reqURL)
			}
			wait := parseRetryAfter(resp.Header.Get("Retry-After"))
			s.cfg.Logger.Warn("inspire rate limited or unavailable, respecting Retry-After",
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
		return nil, fmt.Errorf("inspire HTTP %d for %s", resp.StatusCode, reqURL)
	}
}

// emitPage sends the hits of one response page and returns links.next ("" when the pass is done).
// online enables the hits.total pagination limit. A page that cannot be decoded is also sent as a
// ParseError record, so its raw bytes reach the DLQ; the returned error then ends the pass.
func (s *InspireSource) emitPage(ctx context.Context, page []byte, fetchedAt time.Time, fallbackID string, out chan<- RawRecord, online bool) (string, error) {
	var resp inspireResponse
	if decErr := json.Unmarshal(page, &resp); decErr != nil {
		err := fmt.Errorf("inspire json decode: %w", decErr)
		_ = sendRecord(ctx, out, RawRecord{
			Source:     "inspire",
			ID:         fallbackID,
			Body:       page,
			Fetched:    fetchedAt,
			ParseError: err,
		})
		return "", err
	}

	// Checked before any hit is sent: the pages beyond the limit are not reachable, so the pass is incomplete.
	if online && resp.Hits.Total > inspireMaxTotal {
		return "", fmt.Errorf("inspire hits.total %d exceeds the %d-result pagination limit; narrow the query", resp.Hits.Total, inspireMaxTotal)
	}

	for idx, rawHit := range resp.Hits.Hits {
		var meta inspireHitMeta
		if decErr := json.Unmarshal(rawHit, &meta); decErr != nil {
			// A single malformed hit goes to the DLQ; the rest of the page is still usable.
			if sendErr := sendRecord(ctx, out, RawRecord{
				Source:     "inspire",
				ID:         fmt.Sprintf("%s#%d", fallbackID, idx),
				Body:       rawHit,
				Fetched:    fetchedAt,
				ParseError: fmt.Errorf("inspire hit json decode: %w", decErr),
			}); sendErr != nil {
				return "", sendErr
			}
			continue
		}

		recID := fmt.Sprintf("%s#%d", fallbackID, idx)
		if cn := meta.Metadata.ControlNumber; cn > 0 {
			recID = strconv.Itoa(cn)
		}
		if sendErr := sendRecord(ctx, out, RawRecord{
			Source:  "inspire",
			ID:      recID,
			Body:    rawHit,
			Fetched: fetchedAt,
			Cursor:  strings.TrimSpace(meta.Updated),
		}); sendErr != nil {
			return "", sendErr
		}
	}

	return strings.TrimSpace(resp.Links.Next), nil
}

// queryFor builds the q parameter: an OR of the job's keywords, or the general query when the job
// has none, plus the lower bound on the date of the last acknowledged hit. Topics are not searched:
// as full-text phrases ("hep-ex", "HEP") they matched ~6000 records a week per project (H3 2026-12-15).
func (s *InspireSource) queryFor(job Job) string {
	var terms []string
	for _, t := range job.Keywords {
		t = strings.TrimSpace(t)
		if t == "" {
			continue
		}
		terms = append(terms, `"`+strings.ReplaceAll(t, `"`, `\"`)+`"`)
	}
	q := "(" + s.cfg.Query + ")"
	if len(terms) > 0 {
		q = "(" + strings.Join(terms, " or ") + ")"
	}
	return q + " and du >= " + s.sinceDate(job.Since)
}

// sinceDate returns the YYYY-MM-DD lower bound: the date part of the cursor (hit.updated), or
// now minus InitialLookback when there is no usable cursor.
func (s *InspireSource) sinceDate(since string) string {
	since = strings.TrimSpace(since)
	if len(since) >= 10 {
		if _, err := time.Parse(inspireDateLayout, since[:10]); err == nil {
			return since[:10]
		}
	}
	return s.cfg.Now().UTC().Add(-s.cfg.InitialLookback).Format(inspireDateLayout)
}

func (s *InspireSource) buildURL(query string) string {
	u, _ := url.Parse(s.cfg.BaseURL + "/literature")
	q := u.Query()
	q.Set("q", query)
	q.Set("size", strconv.Itoa(s.cfg.PageSize))
	q.Set("fields", inspireFields)
	u.RawQuery = q.Encode()
	return u.String()
}
