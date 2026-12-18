package pipeline

import (
	"errors"
	"testing"
	"time"

	"github.com/scipulse/scipulse/services/harvester-go/internal/source"
)

func ghRaw(kind, body string) source.RawRecord {
	return source.RawRecord{
		Source:  "gharchive",
		ID:      "42",
		Kind:    kind,
		Body:    []byte(body),
		Fetched: time.Date(2026, 12, 15, 1, 2, 3, 0, time.UTC),
	}
}

func TestProcessGHArchiveEvent(t *testing.T) {
	raw := ghRaw("event:2026-12-14-9", `{"id":"42","type":"PullRequestEvent","actor":{"login":"alice"},"repo":{"name":"root-project/root"},"created_at":"2026-12-14T09:15:00Z"}`)
	res := Process(raw, time.Time{})
	if res.Record == nil || res.DLQ != nil {
		t.Fatalf("result = %+v, want a record", res)
	}
	ev := res.Record.(*CodeEvent)
	if res.Topic != "raw.code.events" || res.Key != "42" || res.RecordName != RecordCodeEvent {
		t.Fatalf("routing = %s %s %s", res.Topic, res.Key, res.RecordName)
	}
	if ev.EventID != "42" || ev.Type != "PullRequest" || ev.RepoFullName != "root-project/root" ||
		ev.ActorLogin == nil || *ev.ActorLogin != "alice" || ev.SourceHour != "2026-12-14-9" ||
		!ev.CreatedAt.Equal(time.Date(2026, 12, 14, 9, 15, 0, 0, time.UTC)) || !ev.ReplayedAt.Equal(raw.Fetched) {
		t.Fatalf("event = %+v", ev)
	}
}

func TestProcessGHArchiveErrorsGoToDLQCode(t *testing.T) {
	cases := []struct {
		name   string
		raw    source.RawRecord
		reason string
	}{
		{"parse error from the source", func() source.RawRecord {
			r := ghRaw("event:2026-12-14-9", `{broken`)
			r.ID = ""
			r.ParseError = errors.New("json decode")
			return r
		}(), ReasonParseError},
		{"no id", ghRaw("event:2026-12-14-9", `{"id":"","type":"PushEvent","repo":{"name":"a/b"},"created_at":"2026-12-14T09:15:00Z"}`), ReasonMissingSourceID},
		{"unsupported type", ghRaw("event:2026-12-14-9", `{"id":"1","type":"CreateEvent","repo":{"name":"a/b"},"created_at":"2026-12-14T09:15:00Z"}`), ReasonParseError},
		{"bad created_at", ghRaw("event:2026-12-14-9", `{"id":"1","type":"PushEvent","repo":{"name":"a/b"},"created_at":"yesterday"}`), ReasonParseError},
	}
	for _, tc := range cases {
		res := Process(tc.raw, time.Time{})
		if res.DLQ == nil || res.Topic != DLQTopicCode || res.DLQ.Reason != tc.reason || res.DLQ.OriginalTopic != "raw.code.events" {
			t.Errorf("%s: result = %+v", tc.name, res)
		}
	}
}

func TestProcessGHArchiveHourEndProducesNothing(t *testing.T) {
	res := Process(source.RawRecord{Source: "gharchive", Kind: GHArchiveKindHourEnd, Cursor: "2026-12-14-09"}, time.Time{})
	if res.Record != nil || res.DLQ != nil || res.Paper != nil {
		t.Fatalf("marker produced %+v", res)
	}
}
