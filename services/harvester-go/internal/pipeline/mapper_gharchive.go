package pipeline

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/scipulse/scipulse/services/harvester-go/internal/source"
)

// GH Archive record kinds. An event record has Kind "event:<source_hour>"; the marker closes one hour
// file and only carries the cursor.
const (
	GHArchiveKindEventPrefix = "event:"
	GHArchiveKindHourEnd     = "hour_end"
)

// ghArchiveTypes maps a GH Archive event type to the CodeEventType symbol of code_event.v1.
var ghArchiveTypes = map[string]string{
	"PushEvent":        "Push",
	"ReleaseEvent":     "Release",
	"WatchEvent":       "Watch",
	"IssuesEvent":      "Issues",
	"PullRequestEvent": "PullRequest",
	"ForkEvent":        "Fork",
}

type ghArchiveEventBody struct {
	ID        string `json:"id"`
	Type      string `json:"type"`
	CreatedAt string `json:"created_at"`
	Actor     *struct {
		Login string `json:"login"`
	} `json:"actor"`
	Repo *struct {
		Name string `json:"name"`
	} `json:"repo"`
}

// processGHArchive routes one GH Archive record. The hour-end marker produces nothing: its result has
// no paper, record or DLQ envelope, so the sink skips it and only its cursor reaches the runner.
func processGHArchive(raw source.RawRecord, now time.Time) RouteResult {
	if raw.Kind == GHArchiveKindHourEnd && raw.ParseError == nil {
		return RouteResult{Source: raw.Source}
	}
	return processCode(raw, now)
}

// mapGHArchiveEvent maps one GH Archive event line to a CodeEvent.
func mapGHArchiveEvent(raw source.RawRecord) (codeMapped, *codeError) {
	hour, ok := strings.CutPrefix(raw.Kind, GHArchiveKindEventPrefix)
	if !ok || hour == "" {
		return codeMapped{}, newCodeError(ReasonParseError, fmt.Errorf("gharchive: unknown record kind %q", raw.Kind))
	}
	var b ghArchiveEventBody
	if err := json.Unmarshal(raw.Body, &b); err != nil {
		return codeMapped{}, newCodeError(ReasonParseError, fmt.Errorf("gharchive event json decode: %w", err))
	}
	id := strings.TrimSpace(b.ID)
	if id == "" {
		return codeMapped{}, newCodeError(ReasonMissingSourceID, errors.New("gharchive event: id is empty"))
	}
	typ, ok := ghArchiveTypes[b.Type]
	if !ok {
		return codeMapped{}, newCodeError(ReasonParseError, fmt.Errorf("gharchive event %s: unsupported type %q", id, b.Type))
	}
	if b.Repo == nil || strings.TrimSpace(b.Repo.Name) == "" {
		return codeMapped{}, newCodeError(ReasonParseError, fmt.Errorf("gharchive event %s: repo.name is empty", id))
	}
	created, ok := parseFlexibleTime(b.CreatedAt)
	if !ok {
		return codeMapped{}, newCodeError(ReasonParseError, fmt.Errorf("gharchive event %s: bad created_at %q", id, b.CreatedAt))
	}
	var actor *string
	if b.Actor != nil {
		if login := strings.TrimSpace(b.Actor.Login); login != "" {
			actor = &login
		}
	}
	rec := &CodeEvent{
		EventID:      id,
		Type:         typ,
		RepoFullName: strings.TrimSpace(b.Repo.Name),
		ActorLogin:   actor,
		CreatedAt:    created,
		ReplayedAt:   raw.Fetched.UTC(),
		SourceHour:   hour,
	}
	return codeMapped{record: rec, name: RecordCodeEvent, key: id}, nil
}
