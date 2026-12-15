package registry

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"github.com/scipulse/scipulse/services/common-go/avro"
)

// Schemas mirror what Debezium registers for the unwrapped registry rows (nullable arrays and
// the __deleted field added by ExtractNewRecordState).
const (
	keySchema = `{"type":"record","name":"Key","fields":[{"name":"id","type":"long"}]}`

	projectSchema = `{"type":"record","name":"Project","fields":[
	  {"name":"id","type":"long"},
	  {"name":"slug","type":"string"},
	  {"name":"name","type":"string"},
	  {"name":"keywords","type":["null",{"type":"array","items":"string"}],"default":null},
	  {"name":"topics","type":["null",{"type":"array","items":"string"}],"default":null},
	  {"name":"priority","type":"int"},
	  {"name":"status","type":{"type":"enum","name":"project_status","symbols":["active","paused"]}},
	  {"name":"__deleted","type":["null","string"],"default":null}
	]}`

	repoSchema = `{"type":"record","name":"Repo","fields":[
	  {"name":"id","type":"long"},
	  {"name":"project_id","type":"long"},
	  {"name":"github_full_name","type":"string"},
	  {"name":"is_primary","type":"boolean"},
	  {"name":"__deleted","type":["null","string"],"default":null}
	]}`
)

// wireFixture encodes CDC messages with real Avro and decodes them back, selecting the writer schema
// by the id in the Confluent header, as the Schema Registry client would.
type wireFixture struct {
	t       *testing.T
	schemas map[int]avro.Schema
	ids     map[string]int
}

func newWireFixture(t *testing.T) *wireFixture {
	t.Helper()
	f := &wireFixture{t: t, schemas: map[int]avro.Schema{}, ids: map[string]int{}}
	for i, def := range []struct{ name, json string }{
		{"key", keySchema}, {"project", projectSchema}, {"repo", repoSchema},
	} {
		s, err := avro.Parse(def.json)
		if err != nil {
			t.Fatalf("parse %s schema: %v", def.name, err)
		}
		f.schemas[i+1] = s
		f.ids[def.name] = i + 1
	}
	return f
}

func (f *wireFixture) encode(name string, v any) []byte {
	f.t.Helper()
	wire, err := avro.NewCodec(nil).EncodeWithSchema(f.ids[name], f.schemas[f.ids[name]], v)
	if err != nil {
		f.t.Fatalf("encode %s: %v", name, err)
	}
	return wire
}

func (f *wireFixture) key(id int64) []byte {
	return f.encode("key", map[string]any{"id": id})
}

func (f *wireFixture) decoder() Decoder {
	return func(_ context.Context, wire []byte, target any) error {
		id, _, err := avro.Unframe(wire)
		if err != nil {
			return err
		}
		schema, ok := f.schemas[id]
		if !ok {
			return errUnknownSchema(id)
		}
		_, err = avro.NewCodec(nil).DecodeWithSchema(schema, wire, target)
		return err
	}
}

type errUnknownSchema int

func (e errUnknownSchema) Error() string { return "unknown schema id" }

func project(id int64, slug, status string, priority int32, keywords []string) map[string]any {
	row := map[string]any{
		"id":       id,
		"slug":     slug,
		"name":     strings.ToUpper(slug),
		"priority": priority,
		"status":   status,
	}
	if keywords != nil {
		row["keywords"] = keywords
	}
	return row
}

func repo(id, projectID int64, fullName string, primary bool) map[string]any {
	return map[string]any{"id": id, "project_id": projectID, "github_full_name": fullName, "is_primary": primary}
}

func ptr(s string) *string { return &s }

// applyWire encodes value with the schema of name and applies it under key; nil value is a tombstone.
func applyWire(t *testing.T, f *wireFixture, st *Store, topic string, key int64, name string, value map[string]any) {
	t.Helper()
	var wire []byte
	if value != nil {
		wire = f.encode(name, value)
	}
	if err := st.Apply(context.Background(), topic, f.key(key), wire, f.decoder()); err != nil {
		t.Fatalf("Apply %s key %d: %v", topic, key, err)
	}
}

func TestApplyRoundTripAndLastVersionWins(t *testing.T) {
	f := newWireFixture(t)
	st := NewStore()

	applyWire(t, f, st, TopicProjects, 1, "project", project(1, "alpha", "active", 2, []string{"neutrino", "detector"}))
	applyWire(t, f, st, TopicProjects, 1, "project", project(1, "alpha", "active", 1, []string{"neutrino"}))
	applyWire(t, f, st, TopicRepos, 11, "repo", repo(11, 1, "org/alpha-tools", false))
	applyWire(t, f, st, TopicRepos, 10, "repo", repo(10, 1, "org/alpha", true))

	snap := st.Snapshot()
	if len(snap.Projects) != 1 {
		t.Fatalf("want 1 project, got %d", len(snap.Projects))
	}
	p := snap.Projects[0]
	if p.Slug != "alpha" || p.Priority != 1 || p.Status != "active" {
		t.Fatalf("last version must win, got %+v", p)
	}
	if !reflect.DeepEqual(p.Keywords, []string{"neutrino"}) {
		t.Fatalf("keywords: %v", p.Keywords)
	}
	if len(p.Repos) != 2 || p.Repos[0].FullName != "org/alpha" || !p.Repos[0].IsPrimary {
		t.Fatalf("primary repo must come first: %+v", p.Repos)
	}
}

func TestTombstoneAndDeletedFlagRemoveRecords(t *testing.T) {
	f := newWireFixture(t)
	st := NewStore()
	applyWire(t, f, st, TopicProjects, 1, "project", project(1, "alpha", "active", 3, nil))
	applyWire(t, f, st, TopicProjects, 2, "project", project(2, "beta", "active", 3, nil))
	applyWire(t, f, st, TopicRepos, 10, "repo", repo(10, 1, "org/alpha", true))
	applyWire(t, f, st, TopicRepos, 11, "repo", repo(11, 2, "org/beta", true))
	applyWire(t, f, st, TopicRepos, 12, "repo", repo(12, 1, "org/alpha-old", false))

	// Repo 10 goes away through a rewritten delete event (__deleted="true").
	deleted := repo(10, 1, "org/alpha", true)
	deleted["__deleted"] = "true"
	applyWire(t, f, st, TopicRepos, 10, "repo", deleted)
	// Repo 12 goes away through a Kafka tombstone.
	applyWire(t, f, st, TopicRepos, 12, "", nil)
	// Project beta goes away through a tombstone; its repo 11 is orphaned and must not show up.
	applyWire(t, f, st, TopicProjects, 2, "", nil)

	snap := st.Snapshot()
	if len(snap.Projects) != 1 || snap.Projects[0].Slug != "alpha" {
		t.Fatalf("only alpha must remain, got %+v", snap.Projects)
	}
	if len(snap.Projects[0].Repos) != 0 {
		t.Fatalf("deleted repos must be gone, got %+v", snap.Projects[0].Repos)
	}
}

func TestDeletedFlagOnProjectRow(t *testing.T) {
	f := newWireFixture(t)
	st := NewStore()
	applyWire(t, f, st, TopicProjects, 5, "project", project(5, "gamma", "active", 3, nil))
	gone := project(5, "gamma", "active", 3, nil)
	gone["__deleted"] = "true"
	applyWire(t, f, st, TopicProjects, 5, "project", gone)
	if n := len(st.Snapshot().Projects); n != 0 {
		t.Fatalf("__deleted=true must delete the project, %d left", n)
	}
}

func TestPausedProjectsStayInSnapshot(t *testing.T) {
	f := newWireFixture(t)
	st := NewStore()
	applyWire(t, f, st, TopicProjects, 3, "project", project(3, "delta", "paused", 2, nil))
	snap := st.Snapshot()
	if len(snap.Projects) != 1 || snap.Projects[0].Status != "paused" {
		t.Fatalf("paused projects stay in the snapshot (the scheduler skips them): %+v", snap.Projects)
	}
}

func TestApplyRejectsBadMessagesWithoutChangingState(t *testing.T) {
	ctx := context.Background()
	f := newWireFixture(t)
	st := NewStore()
	applyWire(t, f, st, TopicProjects, 1, "project", project(1, "alpha", "active", 3, nil))

	cases := []struct {
		name  string
		topic string
		key   []byte
		value []byte
	}{
		{"unknown topic", "cdc.registry.public.institutions", f.key(2), f.encode("project", project(2, "beta", "active", 3, nil))},
		{"empty slug", TopicProjects, f.key(1), f.encode("project", project(1, "", "active", 9, nil))},
		{"missing key", TopicProjects, nil, f.encode("project", project(1, "alpha", "active", 9, nil))},
		{"garbage value", TopicProjects, f.key(1), []byte{1, 2, 3}},
	}
	for _, tc := range cases {
		if err := st.Apply(ctx, tc.topic, tc.key, tc.value, f.decoder()); err == nil {
			t.Errorf("%s: expected an error", tc.name)
		}
	}
	snap := st.Snapshot()
	if len(snap.Projects) != 1 || snap.Projects[0].Slug != "alpha" || snap.Projects[0].Priority != 3 {
		t.Fatalf("rejected messages must not change the snapshot: %+v", snap.Projects)
	}
}

// TestUnionBranchesAreUnwrapped feeds the helpers values in both shapes a decoder may return:
// bare values, and values wrapped in their union branch name.
func TestUnionBranchesAreUnwrapped(t *testing.T) {
	st := NewStore()
	value := map[string]any{
		"id":        int64(7),
		"slug":      "eta",
		"name":      "Eta",
		"keywords":  map[string]any{"array": []any{"x", map[string]any{"string": "y"}}},
		"topics":    map[string]any{"null": nil},
		"priority":  map[string]any{"int": int32(4)},
		"status":    "active",
		"__deleted": map[string]any{"string": "false"},
	}
	dec := func(_ context.Context, wire []byte, target any) error {
		m, ok := map[string]map[string]any{"key": {"id": int64(7)}, "value": value}[string(wire)]
		if !ok {
			return errUnknownSchema(0)
		}
		*(target.(*map[string]any)) = m
		return nil
	}
	if err := st.Apply(context.Background(), TopicProjects, []byte("key"), []byte("value"), dec); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	snap := st.Snapshot()
	if len(snap.Projects) != 1 {
		t.Fatalf("want 1 project, got %d", len(snap.Projects))
	}
	p := snap.Projects[0]
	if p.Priority != 4 || !reflect.DeepEqual(p.Keywords, []string{"x", "y"}) || len(p.Topics) != 0 {
		t.Fatalf("union values not unwrapped: %+v", p)
	}
}

// The enum in the database admits only active and paused; the row mapping still refuses anything else.
func TestProjectFromRowRejectsUnknownStatus(t *testing.T) {
	if _, err := projectFromRow(1, map[string]any{"slug": "alpha", "status": "archived"}); err == nil {
		t.Fatal("unknown status must be rejected")
	}
	row, err := projectFromRow(1, map[string]any{"slug": "alpha", "status": "paused"})
	if err != nil || row.status != "paused" || row.priority != 3 {
		t.Fatalf("paused row: %+v err=%v (priority defaults to 3)", row, err)
	}
}

func TestRepoFromRowRequiresProject(t *testing.T) {
	if _, err := repoFromRow(9, map[string]any{"github_full_name": "org/x"}); err == nil {
		t.Fatal("a repo without project_id must be rejected")
	}
	row, err := repoFromRow(9, map[string]any{"project_id": int64(2), "github_full_name": "org/x", "is_primary": map[string]any{"boolean": true}})
	if err != nil || row.projectID != 2 || row.fullName != "org/x" || !row.isPrimary {
		t.Fatalf("repo row: %+v err=%v", row, err)
	}
}
