package replay

// Tests written before the code (card sprint/C2.md, contract docs/plans/wave2-plan.md §2 "Replay").
//
// Assumed API of package replay (only Rules/Rule are fixed by the plan; the rest is the tester's guess):
//
//	type Rule func(*pipeline.Paper) (applied string, err error)
//	var Rules map[string]Rule                          // Rules["bad_doi"] -> "drop_bad_doi"
//	type Codec interface {                              // Avro/Schema Registry in prod, fake here
//	    DecodeEnvelope(ctx context.Context, value []byte) (pipeline.DLQEnvelope, error)
//	    EncodeEnvelope(ctx context.Context, env pipeline.DLQEnvelope) ([]byte, error)
//	    EncodePaper(ctx context.Context, topic string, p pipeline.Paper) ([]byte, error)
//	}
//	type Config struct {
//	    Brokers []string; Group string
//	    Reason string; Since time.Time; DryRun bool; Max int
//	    Now func() time.Time
//	}
//	func Run(ctx context.Context, cfg Config, codec Codec) (Stats, error)
//
// Run reads dlq.papers up to the end offsets seen at start, replays the envelopes whose reason equals
// cfg.Reason and failed_at >= cfg.Since, and commits group offsets only after the produce is acked.

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/scipulse/scipulse/services/harvester-go/internal/pipeline"
)

const rawTopic = "raw.papers.openalex"

var (
	fixedNow = time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	since    = time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
)

// jsonCodec is a test codec: envelopes and papers travel as plain JSON.
type jsonCodec struct{}

func (jsonCodec) DecodeEnvelope(_ context.Context, v []byte) (pipeline.DLQEnvelope, error) {
	var e pipeline.DLQEnvelope
	err := json.Unmarshal(v, &e)
	return e, err
}

func (jsonCodec) EncodeEnvelope(_ context.Context, e pipeline.DLQEnvelope) ([]byte, error) {
	return json.Marshal(e)
}

func (jsonCodec) EncodePaper(_ context.Context, _ string, p pipeline.Paper) ([]byte, error) {
	return json.Marshal(p)
}

func ptr(s string) *string { return &s }

// openAlexBody returns a raw OpenAlex work; withAuthor=false makes it fail validation with no_authors.
func openAlexBody(id, doi string, withAuthor bool) []byte {
	w := map[string]any{
		"id":               "https://openalex.org/" + id,
		"doi":              doi,
		"title":            "Replay me " + id,
		"publication_date": "2026-10-15",
		"updated_date":     "2026-11-10T08:30:00Z",
	}
	if withAuthor {
		w["authorships"] = []any{map[string]any{"author": map[string]any{"display_name": "Alice"}}}
	}
	b, _ := json.Marshal(w)
	return b
}

func envelope(id, reason string, failedAt time.Time, attempt int, withAuthor bool) pipeline.DLQEnvelope {
	return pipeline.DLQEnvelope{
		Reason:        reason,
		Stage:         pipeline.StageValidate,
		Source:        "openalex",
		OriginalTopic: rawTopic,
		OriginalKey:   ptr("openalex:" + id),
		Payload:       openAlexBody(id, "not-a-doi", withAuthor),
		Error:         "invalid DOI",
		FailedAt:      failedAt,
		Attempt:       attempt,
	}
}

func newCluster(t *testing.T) []string {
	t.Helper()
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, pipeline.DLQTopicPapers, rawTopic))
	if err != nil {
		t.Fatalf("kfake cluster: %v", err)
	}
	t.Cleanup(c.Close)
	return c.ListenAddrs()
}

func produceDLQ(t *testing.T, brokers []string, envs ...pipeline.DLQEnvelope) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	defer cl.Close()
	var recs []*kgo.Record
	for _, e := range envs {
		v, _ := jsonCodec{}.EncodeEnvelope(context.Background(), e)
		recs = append(recs, &kgo.Record{Topic: pipeline.DLQTopicPapers, Key: []byte(*e.OriginalKey), Value: v})
	}
	if err := cl.ProduceSync(context.Background(), recs...).FirstErr(); err != nil {
		t.Fatalf("produce: %v", err)
	}
}

// endOffset returns the high watermark of partition 0 of topic.
func endOffset(t *testing.T, brokers []string, topic string) int64 {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	defer cl.Close()
	req := kmsg.NewPtrListOffsetsRequest()
	rt := kmsg.NewListOffsetsRequestTopic()
	rt.Topic = topic
	rp := kmsg.NewListOffsetsRequestTopicPartition()
	rp.Partition = 0
	rp.Timestamp = -1 // latest
	rt.Partitions = append(rt.Partitions, rp)
	req.Topics = append(req.Topics, rt)
	resp, err := req.RequestWith(context.Background(), cl)
	if err != nil {
		t.Fatalf("list offsets: %v", err)
	}
	return resp.Topics[0].Partitions[0].Offset
}

// readAll reads every record of partition 0 of topic.
func readAll(t *testing.T, brokers []string, topic string) []*kgo.Record {
	t.Helper()
	want := endOffset(t, brokers, topic)
	if want == 0 {
		return nil
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var out []*kgo.Record
	for int64(len(out)) < want {
		fs := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("read %s: got %d of %d records", topic, len(out), want)
		}
		out = append(out, fs.Records()...)
	}
	return out
}

// committedOffset returns the group's committed offset for partition 0 of topic, -1 if none.
func committedOffset(t *testing.T, brokers []string, group, topic string) int64 {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	defer cl.Close()
	req := kmsg.NewPtrOffsetFetchRequest()
	req.Group = group
	rt := kmsg.NewOffsetFetchRequestTopic()
	rt.Topic = topic
	rt.Partitions = []int32{0}
	req.Topics = append(req.Topics, rt)
	resp, err := req.RequestWith(context.Background(), cl)
	if err != nil {
		t.Fatalf("offset fetch: %v", err)
	}
	for _, rtp := range resp.Topics {
		for _, p := range rtp.Partitions {
			if p.Partition == 0 {
				return p.Offset
			}
		}
	}
	return -1
}

func baseConfig(brokers []string, group string) Config {
	return Config{
		Brokers: brokers,
		Group:   group,
		Reason:  pipeline.ReasonBadDOI,
		Since:   since,
		Now:     func() time.Time { return fixedNow },
	}
}

func runReplay(t *testing.T, cfg Config) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, err := Run(ctx, cfg, jsonCodec{})
	return err
}

func TestBadDOIRuleDropsDOI(t *testing.T) {
	rule, ok := Rules[pipeline.ReasonBadDOI]
	if !ok || rule == nil {
		t.Fatalf("Rules has no rule for %q", pipeline.ReasonBadDOI)
	}
	p := &pipeline.Paper{
		Source: "openalex", SourceID: "W1", DOI: ptr("not-a-doi"), Title: "T",
		PublishedAt: fixedNow.Add(-48 * time.Hour), Authors: []pipeline.Author{{Name: "A"}},
	}
	applied, err := rule(p)
	if err != nil {
		t.Fatalf("rule error: %v", err)
	}
	if applied != "drop_bad_doi" {
		t.Fatalf("applied = %q, want drop_bad_doi", applied)
	}
	if p.DOI != nil && *p.DOI != "" {
		t.Fatalf("DOI = %q, want dropped", *p.DOI)
	}
	if reason, err := pipeline.ValidatePaper(*p, fixedNow); err != nil {
		t.Fatalf("paper still invalid after rule: %s %v", reason, err)
	}
}

func TestValidRecordGoesToOriginalTopicWithOriginalKey(t *testing.T) {
	brokers := newCluster(t)
	produceDLQ(t, brokers, envelope("W1", pipeline.ReasonBadDOI, since.Add(time.Hour), 0, true))

	if err := runReplay(t, baseConfig(brokers, "replay-valid")); err != nil {
		t.Fatalf("Run: %v", err)
	}
	recs := readAll(t, brokers, rawTopic)
	if len(recs) != 1 {
		t.Fatalf("%s has %d records, want 1", rawTopic, len(recs))
	}
	if string(recs[0].Key) != "openalex:W1" {
		t.Fatalf("key = %q, want original_key openalex:W1", recs[0].Key)
	}
	var p pipeline.Paper
	if err := json.Unmarshal(recs[0].Value, &p); err != nil {
		t.Fatalf("decode paper: %v", err)
	}
	if p.SourceID != "W1" || (p.DOI != nil && *p.DOI != "") {
		t.Fatalf("paper = source_id %q doi %v, want W1 without DOI", p.SourceID, p.DOI)
	}
	if n := endOffset(t, brokers, pipeline.DLQTopicPapers); n != 1 {
		t.Fatalf("dlq.papers has %d records, want 1 (nothing requeued)", n)
	}
	if off := committedOffset(t, brokers, "replay-valid", pipeline.DLQTopicPapers); off != 1 {
		t.Fatalf("committed offset = %d, want 1", off)
	}
}

func TestInvalidRecordGoesBackToDLQWithAttemptPlusOne(t *testing.T) {
	brokers := newCluster(t)
	produceDLQ(t, brokers, envelope("W2", pipeline.ReasonBadDOI, since.Add(time.Hour), 2, false))

	if err := runReplay(t, baseConfig(brokers, "replay-invalid")); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if n := endOffset(t, brokers, rawTopic); n != 0 {
		t.Fatalf("%s has %d records, want 0", rawTopic, n)
	}
	recs := readAll(t, brokers, pipeline.DLQTopicPapers)
	if len(recs) != 2 {
		t.Fatalf("dlq.papers has %d records, want 2 (original + requeued)", len(recs))
	}
	env, err := jsonCodec{}.DecodeEnvelope(context.Background(), recs[1].Value)
	if err != nil {
		t.Fatalf("decode envelope: %v", err)
	}
	if env.Attempt != 3 {
		t.Fatalf("attempt = %d, want 3", env.Attempt)
	}
	if env.RuleApplied == nil || *env.RuleApplied != "drop_bad_doi" {
		t.Fatalf("rule_applied = %v, want drop_bad_doi", env.RuleApplied)
	}
	if env.OriginalTopic != rawTopic || env.OriginalKey == nil || *env.OriginalKey != "openalex:W2" {
		t.Fatalf("original_topic/key = %q/%v, want kept", env.OriginalTopic, env.OriginalKey)
	}
	if env.Reason != pipeline.ReasonNoAuthors {
		t.Fatalf("reason = %q, want %q", env.Reason, pipeline.ReasonNoAuthors)
	}
}

func TestDryRunPublishesAndCommitsNothing(t *testing.T) {
	brokers := newCluster(t)
	produceDLQ(t, brokers,
		envelope("W1", pipeline.ReasonBadDOI, since.Add(time.Hour), 0, true),
		envelope("W2", pipeline.ReasonBadDOI, since.Add(time.Hour), 0, false))

	cfg := baseConfig(brokers, "replay-dry")
	cfg.DryRun = true
	if err := runReplay(t, cfg); err != nil {
		t.Fatalf("Run dry-run: %v", err)
	}
	if n := endOffset(t, brokers, rawTopic); n != 0 {
		t.Fatalf("dry-run published %d records to %s", n, rawTopic)
	}
	if n := endOffset(t, brokers, pipeline.DLQTopicPapers); n != 2 {
		t.Fatalf("dry-run changed dlq.papers: %d records, want 2", n)
	}
	if off := committedOffset(t, brokers, "replay-dry", pipeline.DLQTopicPapers); off >= 0 {
		t.Fatalf("dry-run committed offset %d", off)
	}

	// The records are still there for a real run with the same group.
	cfg.DryRun = false
	if err := runReplay(t, cfg); err != nil {
		t.Fatalf("Run after dry-run: %v", err)
	}
	if n := endOffset(t, brokers, rawTopic); n != 1 {
		t.Fatalf("%s has %d records after real run, want 1", rawTopic, n)
	}
}

func TestSecondRunPublishesNothing(t *testing.T) {
	brokers := newCluster(t)
	produceDLQ(t, brokers,
		envelope("W1", pipeline.ReasonBadDOI, since.Add(time.Hour), 0, true),
		envelope("W3", pipeline.ReasonBadDOI, since.Add(2*time.Hour), 0, true))

	cfg := baseConfig(brokers, "replay-twice")
	if err := runReplay(t, cfg); err != nil {
		t.Fatalf("first Run: %v", err)
	}
	raw1, dlq1 := endOffset(t, brokers, rawTopic), endOffset(t, brokers, pipeline.DLQTopicPapers)
	if raw1 != 2 {
		t.Fatalf("first run published %d, want 2", raw1)
	}
	if err := runReplay(t, cfg); err != nil {
		t.Fatalf("second Run: %v", err)
	}
	if raw2, dlq2 := endOffset(t, brokers, rawTopic), endOffset(t, brokers, pipeline.DLQTopicPapers); raw2 != raw1 || dlq2 != dlq1 {
		t.Fatalf("second run published: raw %d->%d, dlq %d->%d", raw1, raw2, dlq1, dlq2)
	}
}

func TestReasonAndSinceFilter(t *testing.T) {
	brokers := newCluster(t)
	produceDLQ(t, brokers,
		envelope("Wold", pipeline.ReasonBadDOI, since.Add(-time.Hour), 0, true),
		envelope("Wother", pipeline.ReasonMissingTitle, since.Add(time.Hour), 0, true),
		envelope("Wok", pipeline.ReasonBadDOI, since.Add(time.Hour), 0, true))

	if err := runReplay(t, baseConfig(brokers, "replay-filter")); err != nil {
		t.Fatalf("Run: %v", err)
	}
	recs := readAll(t, brokers, rawTopic)
	if len(recs) != 1 || string(recs[0].Key) != "openalex:Wok" {
		keys := []string{}
		for _, r := range recs {
			keys = append(keys, string(r.Key))
		}
		t.Fatalf("replayed keys = %v, want [openalex:Wok]", keys)
	}
}

func TestOffsetNotCommittedWithoutAck(t *testing.T) {
	// The original topic does not exist on the cluster, so the produce is never acked.
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, pipeline.DLQTopicPapers))
	if err != nil {
		t.Fatalf("kfake cluster: %v", err)
	}
	t.Cleanup(c.Close)
	brokers := c.ListenAddrs()
	produceDLQ(t, brokers, envelope("W1", pipeline.ReasonBadDOI, since.Add(time.Hour), 0, true))

	if err := runReplay(t, baseConfig(brokers, "replay-noack")); err == nil {
		t.Fatal("Run succeeded although the produce was not acked")
	}
	if off := committedOffset(t, brokers, "replay-noack", pipeline.DLQTopicPapers); off >= 1 {
		t.Fatalf("offset %d committed without ack", off)
	}
}

// ---- Round 2 (sprint/C2.md, owner's decision on --since) ----
//
// Assumed API added in round 2:
//
//	func GroupID(reason string, since time.Time) string
//
// The cmd layer passes GroupID(--reason, --since) as Config.Group, so a run with another --since gets its
// own consumer group and reads dlq.papers from the start; the same --since reuses the group.

func keysOf(recs []*kgo.Record) []string {
	out := make([]string, 0, len(recs))
	for _, r := range recs {
		out = append(out, string(r.Key))
	}
	return out
}

func countKey(recs []*kgo.Record, key string) int {
	n := 0
	for _, r := range recs {
		if string(r.Key) == key {
			n++
		}
	}
	return n
}

func TestGroupIDDependsOnReasonAndSince(t *testing.T) {
	later := since.Add(24 * time.Hour)
	g1 := GroupID(pipeline.ReasonBadDOI, since)
	if g1 == "" {
		t.Fatal("GroupID returned an empty group")
	}
	if g1 != GroupID(pipeline.ReasonBadDOI, since) {
		t.Fatal("GroupID is not deterministic for the same reason and since")
	}
	if !strings.Contains(g1, pipeline.ReasonBadDOI) {
		t.Fatalf("GroupID %q does not contain the reason %q", g1, pipeline.ReasonBadDOI)
	}
	if g1 == GroupID(pipeline.ReasonBadDOI, later) {
		t.Fatalf("GroupID %q is the same for different --since", g1)
	}
	if g1 == GroupID(pipeline.ReasonMissingTitle, since) {
		t.Fatalf("GroupID %q is the same for different --reason", g1)
	}
}

func TestEarlierSinceRereadsRecordsSkippedByLaterRun(t *testing.T) {
	brokers := newCluster(t)
	later := since.Add(24 * time.Hour)
	produceDLQ(t, brokers,
		envelope("Wold", pipeline.ReasonBadDOI, since.Add(time.Hour), 0, true), // before later, after since
		envelope("Wnew", pipeline.ReasonBadDOI, later.Add(time.Hour), 0, true))

	cfg := baseConfig(brokers, GroupID(pipeline.ReasonBadDOI, later))
	cfg.Since = later
	if err := runReplay(t, cfg); err != nil {
		t.Fatalf("Run with later since: %v", err)
	}
	if recs := readAll(t, brokers, rawTopic); countKey(recs, "openalex:Wold") != 0 {
		t.Fatalf("run with later since replayed Wold: %v", keysOf(recs))
	}

	cfg = baseConfig(brokers, GroupID(pipeline.ReasonBadDOI, since))
	if err := runReplay(t, cfg); err != nil {
		t.Fatalf("Run with earlier since: %v", err)
	}
	recs := readAll(t, brokers, rawTopic)
	if countKey(recs, "openalex:Wold") != 1 {
		t.Fatalf("run with earlier since did not replay the skipped Wold: %v", keysOf(recs))
	}

	// The same --since again reuses its group and publishes nothing.
	raw1, dlq1 := endOffset(t, brokers, rawTopic), endOffset(t, brokers, pipeline.DLQTopicPapers)
	if err := runReplay(t, cfg); err != nil {
		t.Fatalf("Run with the same since again: %v", err)
	}
	if raw2, dlq2 := endOffset(t, brokers, rawTopic), endOffset(t, brokers, pipeline.DLQTopicPapers); raw2 != raw1 || dlq2 != dlq1 {
		t.Fatalf("same --since published again: raw %d->%d, dlq %d->%d", raw1, raw2, dlq1, dlq2)
	}
}

func TestCommitFailureAfterPublishGivesDuplicateNotLoss(t *testing.T) {
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, pipeline.DLQTopicPapers, rawTopic))
	if err != nil {
		t.Fatalf("kfake cluster: %v", err)
	}
	t.Cleanup(c.Close)
	brokers := c.ListenAddrs()
	produceDLQ(t, brokers, envelope("W1", pipeline.ReasonBadDOI, since.Add(time.Hour), 0, true))

	// The broker fails every offset commit while failCommit is set: the process "dies" after the
	// publish was acked and before its offset was committed.
	var failCommit atomic.Bool
	failCommit.Store(true)
	c.ControlKey(int16(kmsg.OffsetCommit), func(r kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		if !failCommit.Load() {
			return nil, nil, false
		}
		req := r.(*kmsg.OffsetCommitRequest)
		resp := req.ResponseKind().(*kmsg.OffsetCommitResponse)
		resp.Version = req.Version
		for _, rt := range req.Topics {
			st := kmsg.NewOffsetCommitResponseTopic()
			st.Topic, st.TopicID = rt.Topic, rt.TopicID
			for _, rp := range rt.Partitions {
				sp := kmsg.NewOffsetCommitResponseTopicPartition()
				sp.Partition = rp.Partition
				sp.ErrorCode = kerr.GroupAuthorizationFailed.Code
				st.Partitions = append(st.Partitions, sp)
			}
			resp.Topics = append(resp.Topics, st)
		}
		return resp, nil, true
	})

	cfg := baseConfig(brokers, "replay-crash")
	if err := runReplay(t, cfg); err == nil {
		t.Fatal("Run succeeded although the offset commit failed")
	}
	if n := endOffset(t, brokers, rawTopic); n != 1 {
		t.Fatalf("%s has %d records after the failed run, want 1 (published before the commit)", rawTopic, n)
	}
	if off := committedOffset(t, brokers, "replay-crash", pipeline.DLQTopicPapers); off >= 1 {
		t.Fatalf("offset %d committed although the commit failed", off)
	}

	failCommit.Store(false)
	if err := runReplay(t, cfg); err != nil {
		t.Fatalf("Run after recovery: %v", err)
	}
	recs := readAll(t, brokers, rawTopic)
	if countKey(recs, "openalex:W1") != 2 {
		t.Fatalf("want W1 twice (at-least-once duplicate), got %v", keysOf(recs))
	}
	if off := committedOffset(t, brokers, "replay-crash", pipeline.DLQTopicPapers); off != 1 {
		t.Fatalf("committed offset = %d after recovery, want 1", off)
	}
}

func TestMaxLimitsMatchedAndNextRunContinues(t *testing.T) {
	brokers := newCluster(t)
	produceDLQ(t, brokers,
		envelope("W1", pipeline.ReasonBadDOI, since.Add(time.Hour), 0, true),
		envelope("W2", pipeline.ReasonBadDOI, since.Add(2*time.Hour), 0, true),
		envelope("W3", pipeline.ReasonBadDOI, since.Add(3*time.Hour), 0, true))

	cfg := baseConfig(brokers, "replay-max")
	cfg.Max = 2
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	st, err := Run(ctx, cfg, jsonCodec{})
	if err != nil {
		t.Fatalf("Run with Max=2: %v", err)
	}
	if st.Matched != 2 || st.Published != 2 {
		t.Fatalf("stats = %+v, want Matched=2 Published=2", st)
	}
	if n := endOffset(t, brokers, rawTopic); n != 2 {
		t.Fatalf("%s has %d records, want 2", rawTopic, n)
	}
	if off := committedOffset(t, brokers, "replay-max", pipeline.DLQTopicPapers); off != 2 {
		t.Fatalf("committed offset = %d, want 2", off)
	}

	cfg.Max = 0
	if err := runReplay(t, cfg); err != nil {
		t.Fatalf("Run without Max: %v", err)
	}
	recs := readAll(t, brokers, rawTopic)
	if len(recs) != 3 || countKey(recs, "openalex:W3") != 1 {
		t.Fatalf("after the second run raw = %v, want W1 W2 W3 once each", keysOf(recs))
	}
}

func TestMaxNegativeIsRejected(t *testing.T) {
	brokers := newCluster(t)
	cfg := baseConfig(brokers, "replay-max-neg")
	cfg.Max = -1
	if err := runReplay(t, cfg); err == nil {
		t.Fatal("Run accepted Max=-1")
	}
}

func TestRepeatedRequeueGrowsAttempt(t *testing.T) {
	// A rule that can never repair keeps the reason, so the requeued envelope matches the next run.
	const reason = "test_never_fixable"
	Rules[reason] = func(*pipeline.Paper) (string, error) { return "test_rule", errors.New("cannot repair") }
	t.Cleanup(func() { delete(Rules, reason) })

	brokers := newCluster(t)
	env := envelope("W9", reason, since.Add(time.Hour), 0, true)
	produceDLQ(t, brokers, env)

	cfg := baseConfig(brokers, "replay-attempt")
	cfg.Reason = reason
	for run := 1; run <= 2; run++ {
		if err := runReplay(t, cfg); err != nil {
			t.Fatalf("Run %d: %v", run, err)
		}
	}
	if n := endOffset(t, brokers, rawTopic); n != 0 {
		t.Fatalf("%s has %d records, want 0", rawTopic, n)
	}
	recs := readAll(t, brokers, pipeline.DLQTopicPapers)
	if len(recs) != 3 {
		t.Fatalf("dlq.papers has %d records, want 3 (original + 2 requeues)", len(recs))
	}
	for i, want := range []int{0, 1, 2} {
		e, err := jsonCodec{}.DecodeEnvelope(context.Background(), recs[i].Value)
		if err != nil {
			t.Fatalf("decode %d: %v", i, err)
		}
		if e.Attempt != want {
			t.Fatalf("record %d attempt = %d, want %d", i, e.Attempt, want)
		}
		if i > 0 && (e.Reason != reason || e.RuleApplied == nil || *e.RuleApplied != "test_rule") {
			t.Fatalf("record %d reason/rule_applied = %q/%v, want %q/test_rule", i, e.Reason, e.RuleApplied, reason)
		}
	}
}

// C2-I1: with the broker unreachable for fetches franz-go retries forever and PollFetches only times out.
// The run must fail with "no progress" after IdleTimeout instead of spinning until the context ends.
func TestRunFailsWithoutProgressWhenFetchesHang(t *testing.T) {
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, pipeline.DLQTopicPapers, rawTopic))
	if err != nil {
		t.Fatalf("kfake cluster: %v", err)
	}
	t.Cleanup(c.Close)
	brokers := c.ListenAddrs()
	produceDLQ(t, brokers, envelope("W1", pipeline.ReasonBadDOI, since.Add(time.Hour), 0, true))

	// Every Fetch fails at the connection level: the client keeps retrying and never gets a record.
	c.ControlKey(int16(kmsg.Fetch), func(kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		return nil, errors.New("broker down"), true
	})

	cfg := baseConfig(brokers, "replay-idle")
	cfg.IdleTimeout = 2 * time.Second
	start := time.Now()
	err = runReplay(t, cfg) // the context of runReplay allows 30 s
	if err == nil || !strings.Contains(err.Error(), "no progress") {
		t.Fatalf("err = %v, want a no-progress error", err)
	}
	if d := time.Since(start); d > 15*time.Second {
		t.Fatalf("run took %s, the idle deadline did not fire", d)
	}
	if off := committedOffset(t, brokers, "replay-idle", pipeline.DLQTopicPapers); off >= 1 {
		t.Fatalf("offset %d committed although nothing was replayed", off)
	}
}
