// Package replay re-processes dead-letter envelopes from dlq.papers (docs/plans/wave2-plan.md §2, "Replay").
//
// A valid repaired paper goes back to the envelope's original_topic with its original_key. An envelope
// that is still invalid goes back to dlq.papers with attempt+1 and rule_applied filled in. Group offsets
// are committed only after the produce is acked, and a dry run neither publishes nor commits.
//
// Delivery is at-least-once. If the process stops after a produce is acked but before the offset commit,
// the next run reads that envelope again and publishes or requeues it a second time. Consumers of
// original_topic and dlq.papers must tolerate such duplicates.
package replay

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/scipulse/scipulse/services/harvester-go/internal/pipeline"
	"github.com/scipulse/scipulse/services/harvester-go/internal/source"
)

// pollTimeout bounds one PollFetches call so the loop re-checks its stop conditions regularly.
const pollTimeout = 5 * time.Second

// defaultIdleTimeout is Config.IdleTimeout when it is zero.
const defaultIdleTimeout = 60 * time.Second

// GroupID returns the consumer group for replaying reason from since. Offsets are positional, so a run
// with another since needs its own group to read dlq.papers from the start; the same reason and since
// reuse the group.
func GroupID(reason string, since time.Time) string {
	return "harvester-replay-dlq-" + reason + "-" + since.UTC().Format("20060102150405")
}

// Rule repairs a paper that failed validation. It returns the name of the rule it applied ("" when it
// changed nothing) and an error when the paper cannot be repaired at all.
type Rule func(*pipeline.Paper) (applied string, err error)

// Rules maps a DLQ reason code to the rule that repairs papers with that reason.
var Rules = map[string]Rule{
	pipeline.ReasonBadDOI: dropBadDOI,
}

// dropBadDOI removes the DOI. Validation then accepts the paper without one.
func dropBadDOI(p *pipeline.Paper) (string, error) {
	if p.DOI == nil || *p.DOI == "" {
		return "", nil
	}
	p.DOI = nil
	return "drop_bad_doi", nil
}

// Codec converts DLQ envelopes and papers to and from their wire format (Avro in production).
type Codec interface {
	DecodeEnvelope(ctx context.Context, value []byte) (pipeline.DLQEnvelope, error)
	EncodeEnvelope(ctx context.Context, env pipeline.DLQEnvelope) ([]byte, error)
	EncodePaper(ctx context.Context, topic string, p pipeline.Paper) ([]byte, error)
}

// Config selects the envelopes to replay and how to run.
type Config struct {
	Brokers []string
	// Group holds the committed position in dlq.papers. Use GroupID(Reason, Since) so that each
	// reason and since pair has its own position.
	Group  string
	Reason string
	// Since replays only envelopes with failed_at at or after this time.
	Since  time.Time
	DryRun bool
	// Max stops the run after this many matched envelopes. Zero means no limit.
	Max int
	// Now returns the current time. Nil means time.Now.
	Now func() time.Time
	// IdleTimeout fails the run when no record arrives for this long while records are still pending.
	// With the broker down franz-go retries forever and PollFetches only times out, so without it the
	// run would spin for ever (C2-I1). Zero means 60 s.
	IdleTimeout time.Duration
}

// Stats counts what the run read and did. In a dry run Published and Requeued count what would happen.
type Stats struct {
	Scanned   int // envelopes read from dlq.papers
	Matched   int // envelopes with the requested reason and failed_at >= Since
	Published int // valid papers sent to original_topic
	Requeued  int // still-invalid envelopes sent back to dlq.papers with attempt+1
}

// Run reads dlq.papers up to the end offsets seen at start and replays the matching envelopes.
func Run(ctx context.Context, cfg Config, codec Codec) (Stats, error) {
	var st Stats
	rule, ok := Rules[cfg.Reason]
	if !ok {
		return st, fmt.Errorf("no replay rule for reason %q", cfg.Reason)
	}
	if len(cfg.Brokers) == 0 {
		return st, errors.New("replay: no brokers")
	}
	if cfg.Group == "" {
		return st, errors.New("replay: consumer group is required")
	}
	if codec == nil {
		return st, errors.New("replay: codec is required")
	}
	if cfg.Max < 0 {
		return st, errors.New("replay: max must not be negative")
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(pipeline.DLQTopicPapers),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
	)
	if err != nil {
		return st, fmt.Errorf("kafka client: %w", err)
	}
	defer cl.Close()

	ends, err := partitionOffsets(ctx, cl, pipeline.DLQTopicPapers, -1)
	if err != nil {
		return st, fmt.Errorf("end offsets: %w", err)
	}
	committed, err := committedOffsets(ctx, cl, cfg.Group, pipeline.DLQTopicPapers, ends)
	if err != nil {
		return st, fmt.Errorf("committed offsets: %w", err)
	}
	pending := make(map[int32]bool)
	for p, end := range ends {
		if end > committed[p] && end > 0 {
			pending[p] = true
		}
	}

	idle := cfg.IdleTimeout
	if idle <= 0 {
		idle = defaultIdleTimeout
	}
	lastProgress := time.Now()

	r := &replayer{cl: cl, codec: codec, rule: rule, cfg: cfg, now: now, ends: ends, st: &st}
	for len(pending) > 0 {
		if cfg.Max > 0 && st.Matched >= cfg.Max {
			break
		}
		wait := pollTimeout
		if left := idle - time.Since(lastProgress); left < wait {
			wait = left
		}
		if wait <= 0 {
			return st, fmt.Errorf("replay: no progress reading %s for %s, %d partition(s) pending (broker unavailable?)",
				pipeline.DLQTopicPapers, idle, len(pending))
		}
		pctx, cancel := context.WithTimeout(ctx, wait)
		fs := cl.PollFetches(pctx)
		cancel()
		if err := ctx.Err(); err != nil {
			return st, err
		}
		for _, fe := range fs.Errors() {
			// The poll timeout injects DeadlineExceeded; it is not a fetch failure.
			if errors.Is(fe.Err, context.DeadlineExceeded) {
				continue
			}
			return st, fmt.Errorf("fetch %s: %w", pipeline.DLQTopicPapers, fe.Err)
		}
		recs := fs.Records()
		if len(recs) > 0 {
			lastProgress = time.Now()
		}
		for _, rec := range recs {
			end, known := ends[rec.Partition]
			if !known || rec.Offset >= end {
				continue // written after the run started; not ours to replay
			}
			if cfg.Max > 0 && st.Matched >= cfg.Max {
				break
			}
			if err := r.handle(ctx, rec); err != nil {
				return st, err
			}
			if rec.Offset+1 >= end {
				delete(pending, rec.Partition)
			}
		}
	}
	return st, nil
}

// replayer holds the state shared by the records of one run.
type replayer struct {
	cl    *kgo.Client
	codec Codec
	rule  Rule
	cfg   Config
	now   func() time.Time
	ends  map[int32]int64
	st    *Stats
}

// handle replays one record. Records that do not match are only committed past.
func (r *replayer) handle(ctx context.Context, rec *kgo.Record) error {
	env, err := r.codec.DecodeEnvelope(ctx, rec.Value)
	if err != nil {
		return fmt.Errorf("decode envelope at %s/%d offset %d: %w", rec.Topic, rec.Partition, rec.Offset, err)
	}
	r.st.Scanned++
	if env.Reason == r.cfg.Reason && !env.FailedAt.Before(r.cfg.Since) {
		r.st.Matched++
		if err := r.replayOne(ctx, env); err != nil {
			return fmt.Errorf("replay offset %d: %w", rec.Offset, err)
		}
	}
	if r.cfg.DryRun {
		return nil
	}
	if err := r.cl.CommitRecords(ctx, rec); err != nil {
		return fmt.Errorf("commit offset %d: %w", rec.Offset, err)
	}
	return nil
}

// replayOne maps the payload, applies the rule, validates and then publishes the result.
// Nothing is published in a dry run.
func (r *replayer) replayOne(ctx context.Context, env pipeline.DLQEnvelope) error {
	raw := source.RawRecord{Source: env.Source, Body: env.Payload}
	if env.OriginalKey != nil {
		raw.ID = strings.TrimPrefix(*env.OriginalKey, env.Source+":")
	}
	now := r.now()

	paper, stage, reason, err := pipeline.MapRecord(raw, now)
	if err != nil {
		return r.requeue(ctx, env, reason, stage, err, "", now)
	}
	applied, err := r.rule(&paper)
	if err != nil {
		return r.requeue(ctx, env, env.Reason, pipeline.StageValidate, err, applied, now)
	}
	if reason, verr := pipeline.ValidatePaper(paper, now); verr != nil {
		return r.requeue(ctx, env, reason, pipeline.StageValidate, verr, applied, now)
	}

	r.st.Published++
	if r.cfg.DryRun {
		return nil
	}
	val, err := r.codec.EncodePaper(ctx, env.OriginalTopic, paper)
	if err != nil {
		return fmt.Errorf("encode paper: %w", err)
	}
	key := paper.RecordKey()
	if env.OriginalKey != nil {
		key = *env.OriginalKey
	}
	rec := &kgo.Record{Topic: env.OriginalTopic, Key: []byte(key), Value: val}
	if err := r.cl.ProduceSync(ctx, rec).FirstErr(); err != nil {
		return fmt.Errorf("produce to %s: %w", env.OriginalTopic, err)
	}
	return nil
}

// requeue sends a still-invalid envelope back to dlq.papers with attempt+1.
func (r *replayer) requeue(ctx context.Context, env pipeline.DLQEnvelope, reason, stage string, cause error, applied string, now time.Time) error {
	r.st.Requeued++
	out := env
	out.Reason = reason
	out.Stage = stage
	out.Error = cause.Error()
	out.FailedAt = now.UTC()
	out.Attempt = env.Attempt + 1
	out.RuleApplied = nil
	if applied != "" {
		a := applied
		out.RuleApplied = &a
	}
	if r.cfg.DryRun {
		return nil
	}
	val, err := r.codec.EncodeEnvelope(ctx, out)
	if err != nil {
		return fmt.Errorf("encode envelope: %w", err)
	}
	rec := &kgo.Record{Topic: pipeline.DLQTopicPapers, Value: val}
	if env.OriginalKey != nil {
		rec.Key = []byte(*env.OriginalKey)
	}
	if err := r.cl.ProduceSync(ctx, rec).FirstErr(); err != nil {
		return fmt.Errorf("requeue to %s: %w", pipeline.DLQTopicPapers, err)
	}
	return nil
}

// partitionOffsets returns the offset for each partition of topic. timestamp -1 asks for the end.
func partitionOffsets(ctx context.Context, cl *kgo.Client, topic string, timestamp int64) (map[int32]int64, error) {
	mreq := kmsg.NewPtrMetadataRequest()
	mt := kmsg.NewMetadataRequestTopic()
	name := topic
	mt.Topic = &name
	mreq.Topics = append(mreq.Topics, mt)
	mresp, err := mreq.RequestWith(ctx, cl)
	if err != nil {
		return nil, err
	}
	var parts []int32
	for _, t := range mresp.Topics {
		if t.Topic == nil || *t.Topic != topic {
			continue
		}
		if t.ErrorCode != 0 {
			return nil, fmt.Errorf("metadata for %s: error code %d", topic, t.ErrorCode)
		}
		for _, p := range t.Partitions {
			parts = append(parts, p.Partition)
		}
	}

	lreq := kmsg.NewPtrListOffsetsRequest()
	lt := kmsg.NewListOffsetsRequestTopic()
	lt.Topic = topic
	for _, p := range parts {
		lp := kmsg.NewListOffsetsRequestTopicPartition()
		lp.Partition = p
		lp.Timestamp = timestamp
		lt.Partitions = append(lt.Partitions, lp)
	}
	lreq.Topics = append(lreq.Topics, lt)
	lresp, err := lreq.RequestWith(ctx, cl)
	if err != nil {
		return nil, err
	}
	out := make(map[int32]int64, len(parts))
	for _, t := range lresp.Topics {
		for _, p := range t.Partitions {
			if p.ErrorCode != 0 {
				return nil, fmt.Errorf("list offsets %s/%d: error code %d", topic, p.Partition, p.ErrorCode)
			}
			out[p.Partition] = p.Offset
		}
	}
	return out, nil
}

// committedOffsets returns the group's committed offset for each partition in parts. A partition with
// no commit is absent from the map, which reads as -1 at the call site.
func committedOffsets(ctx context.Context, cl *kgo.Client, group, topic string, parts map[int32]int64) (map[int32]int64, error) {
	req := kmsg.NewPtrOffsetFetchRequest()
	req.Group = group
	rt := kmsg.NewOffsetFetchRequestTopic()
	rt.Topic = topic
	for p := range parts {
		rt.Partitions = append(rt.Partitions, p)
	}
	req.Topics = append(req.Topics, rt)
	resp, err := req.RequestWith(ctx, cl)
	if err != nil {
		return nil, err
	}
	out := make(map[int32]int64)
	for _, t := range resp.Topics {
		if t.Topic != topic {
			continue
		}
		for _, p := range t.Partitions {
			if p.ErrorCode != 0 {
				return nil, fmt.Errorf("offset fetch %s/%d: error code %d", topic, p.Partition, p.ErrorCode)
			}
			out[p.Partition] = p.Offset
		}
	}
	return out, nil
}

// KnownReasons returns the reason codes that have a replay rule, sorted.
func KnownReasons() []string {
	out := make([]string, 0, len(Rules))
	for code := range Rules {
		out = append(out, code)
	}
	sort.Strings(out)
	return out
}
