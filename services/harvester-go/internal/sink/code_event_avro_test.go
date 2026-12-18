package sink

import (
	"testing"
	"time"

	"github.com/scipulse/scipulse/services/common-go/avro"
	"github.com/scipulse/scipulse/services/harvester-go/internal/pipeline"
)

// pipeline.CodeEvent must encode against code_event.v1 and decode back unchanged: the enum symbol as a
// string, the nullable actor as a *string union, time.Time as timestamp-millis.
func TestCodeEventAvroRoundTrip(t *testing.T) {
	schema, err := avro.Parse(CodeEventSchemaV1)
	if err != nil {
		t.Fatalf("parse schema: %v", err)
	}
	codec := avro.NewCodec(nil)
	login := "alice"
	created := time.Date(2026, 12, 14, 9, 15, 30, 123_000_000, time.UTC)
	replayed := time.Date(2026, 12, 15, 1, 2, 3, 456_000_000, time.UTC)

	for _, typ := range []string{"Push", "Release", "Watch", "Issues", "PullRequest", "Fork"} {
		for _, actor := range []*string{&login, nil} {
			in := pipeline.CodeEvent{
				EventID: "5009001", Type: typ, RepoFullName: "root-project/root", ActorLogin: actor,
				CreatedAt: created, ReplayedAt: replayed, SourceHour: "2026-12-14-9",
			}
			wire, err := codec.EncodeWithSchema(7, schema, &in)
			if err != nil {
				t.Fatalf("%s: encode: %v", typ, err)
			}
			var out pipeline.CodeEvent
			if id, err := codec.DecodeWithSchema(schema, wire, &out); err != nil || id != 7 {
				t.Fatalf("%s: decode id=%d err=%v", typ, id, err)
			}
			if out.EventID != in.EventID || out.Type != typ || out.RepoFullName != in.RepoFullName ||
				out.SourceHour != in.SourceHour || !out.CreatedAt.Equal(created) || !out.ReplayedAt.Equal(replayed) {
				t.Fatalf("%s: round trip = %+v, want %+v", typ, out, in)
			}
			if (actor == nil) != (out.ActorLogin == nil) || (actor != nil && *out.ActorLogin != *actor) {
				t.Fatalf("%s: actor_login = %v, want %v", typ, out.ActorLogin, actor)
			}
		}
	}

	// A type outside the enum is a serialization error (the sink routes it to dlq.code).
	bad := pipeline.CodeEvent{EventID: "1", Type: "Create", RepoFullName: "a/b", CreatedAt: created, ReplayedAt: replayed, SourceHour: "h"}
	if _, err := codec.EncodeWithSchema(7, schema, &bad); err == nil {
		t.Fatal("type outside the enum was encoded")
	}
}
