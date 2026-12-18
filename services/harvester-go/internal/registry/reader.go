package registry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// ClientID is the Kafka client id of the registry reader.
const ClientID = "harvester-registry"

// ListOffsets timestamps: -2 is the earliest offset, -1 the log end offset (the next offset to be written).
const (
	listOffsetsEarliest int64 = -2
	listOffsetsLatest   int64 = -1
)

// metadataRetryPause is the wait between attempts to read partition offsets after a transient error.
const metadataRetryPause = 500 * time.Millisecond

// registryTopics are the topics CatchUp must read; both must exist.
var registryTopics = []string{TopicProjects, TopicRepos}

// Reader feeds a Store from the registry CDC topics.
//
// It reads both topics from the beginning on every start and never commits offsets. It does not
// join a consumer group: two readers in one group (the daemon and a --once pass) would split the
// partitions between them and each would hold an incomplete snapshot.
type Reader struct {
	client *kgo.Client
	store  *Store
	decode Decoder
	logger *slog.Logger
}

// NewReader connects a direct (group-less) consumer to brokers.
func NewReader(brokers []string, store *Store, decode Decoder, logger *slog.Logger) (*Reader, error) {
	if len(brokers) == 0 {
		return nil, errors.New("registry: at least one broker is required")
	}
	if store == nil || decode == nil {
		return nil, errors.New("registry: store and decoder are required")
	}
	if logger == nil {
		logger = slog.Default()
	}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ClientID(ClientID),
		kgo.ConsumeTopics(TopicProjects, TopicRepos),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		// A transaction marker occupies an offset below the high watermark but is not data. With it
		// delivered, the position reaches the end offset and CatchUp does not wait for the limit.
		kgo.KeepControlRecords(),
		// Records of aborted transactions must not reach the snapshot.
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
	)
	if err != nil {
		return nil, fmt.Errorf("registry: create kafka client: %w", err)
	}
	return &Reader{client: client, store: store, decode: decode, logger: logger}, nil
}

// Close releases the Kafka client.
func (r *Reader) Close() {
	r.client.Close()
}

// Run follows the topics until ctx is cancelled, applying every change to the store.
func (r *Reader) Run(ctx context.Context) error {
	for {
		if ctx.Err() != nil {
			return nil
		}
		fetches := r.client.PollFetches(ctx)
		if fetches.IsClientClosed() {
			if ctx.Err() != nil {
				return nil
			}
			return errors.New("registry: kafka client closed")
		}
		r.consume(ctx, fetches, nil)
	}
}

// CatchUp reads the topics from the beginning until every partition has reached the end offset that
// the broker reported before the first poll. It gives up with an error after limit, or at once when
// the broker does not confirm the topics (unreachable broker, missing topic, no leader). It is used
// by --once and by the daemon before its first pass, which need a complete snapshot before they plan jobs.
func (r *Reader) CatchUp(ctx context.Context, idle, limit time.Duration) error {
	deadline := time.Now().Add(limit)
	ends, err := r.partitionOffsets(ctx, deadline)
	if err != nil {
		return err
	}
	track := make(map[string]*partitionPos)
	applied := 0
	var lastFetchErr error
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if time.Now().After(deadline) {
			return catchUpTimeout(limit, track, ends, lastFetchErr)
		}
		pctx, cancel := context.WithTimeout(ctx, idle)
		fetches := r.client.PollFetches(pctx)
		cancel()
		if err := ctx.Err(); err != nil {
			return err
		}
		if fetches.IsClientClosed() {
			return errors.New("registry: kafka client closed")
		}
		n, fetchErrs := r.consume(ctx, fetches, track)
		applied += n
		if err := firstRealFetchError(fetchErrs); err != nil {
			lastFetchErr = err
		}
		if catchUpDone(fetchErrs, track, ends) {
			break
		}
	}
	r.logger.Info("registry snapshot loaded", "changes", applied)
	if applied == 0 {
		r.logger.Warn("registry topics returned no changes; the snapshot is empty", "topics", registryTopics)
	}
	return nil
}

func catchUpTimeout(limit time.Duration, track map[string]*partitionPos, ends map[string]offsetRange, fetchErr error) error {
	detail := firstLagging(track, ends)
	if detail == "" && fetchErr != nil {
		detail = "last fetch error: " + fetchErr.Error()
	}
	return fmt.Errorf("registry: catch-up not finished within %s (%s)", limit, detail)
}

// catchUpDone reports whether CatchUp may stop: no real fetch error in the last poll, and every
// partition with data has been read up to its end offset.
func catchUpDone(fetchErrs []kgo.FetchError, track map[string]*partitionPos, ends map[string]offsetRange) bool {
	return realFetchErrors(fetchErrs) == 0 && firstLagging(track, ends) == ""
}

// firstLagging describes the first partition (in key order) that still has records to read, or
// returns "" when all partitions are read. A partition with end <= start is empty and never lags.
func firstLagging(track map[string]*partitionPos, ends map[string]offsetRange) string {
	keys := make([]string, 0, len(ends))
	for k := range ends {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		rng := ends[k]
		if rng.end <= rng.start {
			continue
		}
		var next int64
		if pos, ok := track[k]; ok {
			next = pos.next
		}
		if next < rng.end {
			return fmt.Sprintf("%s: next offset %d, end offset %d", k, next, rng.end)
		}
	}
	return ""
}

// realFetchErrors counts the fetch errors that are not the expiry of the idle window or of the
// caller's context. The Kafka client reports those as context.DeadlineExceeded or context.Canceled
// on an empty poll.
func realFetchErrors(fetchErrs []kgo.FetchError) int {
	n := 0
	for _, fe := range fetchErrs {
		if isIdleOrCancel(fe.Err) {
			continue
		}
		n++
	}
	return n
}

func firstRealFetchError(fetchErrs []kgo.FetchError) error {
	for _, fe := range fetchErrs {
		if !isIdleOrCancel(fe.Err) {
			return fmt.Errorf("%s/%d: %w", fe.Topic, fe.Partition, fe.Err)
		}
	}
	return nil
}

func isIdleOrCancel(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)
}

// topicPartition names one partition of a registry topic.
type topicPartition struct {
	topic     string
	partition int32
}

// offsetRange holds the first offset still in a partition and its log end offset.
type offsetRange struct {
	start int64
	end   int64
}

// partitionOffsets reads the partitions of both registry topics and their offset ranges from the
// broker. It retries transient errors until deadline. A missing topic or a non-retriable Kafka error
// fails at once; a retriable one (no leader yet) is retried until deadline.
func (r *Reader) partitionOffsets(ctx context.Context, deadline time.Time) (map[string]offsetRange, error) {
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	var lastWarn time.Time
	for {
		ends, err := r.fetchOffsets(ctx)
		if err == nil {
			return ends, nil
		}
		if ctx.Err() != nil {
			return nil, fmt.Errorf("registry: topic offsets not read within deadline: %w", err)
		}
		if !retriable(err) {
			return nil, fmt.Errorf("registry: topic offsets: %w", err)
		}
		// An unreachable broker retries every metadataRetryPause for up to the deadline; warn on the
		// first failure and then at most every 15 s instead of hundreds of identical lines.
		if lastWarn.IsZero() || time.Since(lastWarn) >= 15*time.Second {
			r.logger.Warn("registry offsets not available yet, retrying", "error", err)
			lastWarn = time.Now()
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("registry: topic offsets not read within deadline: %w", err)
		case <-time.After(metadataRetryPause):
		}
	}
}

// retriable reports whether an offset read may succeed on a later attempt. Unknown topic is final:
// the topic does not exist, and waiting will not create it.
func retriable(err error) bool {
	if errors.Is(err, kerr.UnknownTopicOrPartition) {
		return false
	}
	var ke *kerr.Error
	if errors.As(err, &ke) {
		return ke.Retriable
	}
	return true // transport errors: the broker may come back
}

func (r *Reader) fetchOffsets(ctx context.Context) (map[string]offsetRange, error) {
	parts, err := r.partitionList(ctx)
	if err != nil {
		return nil, err
	}
	starts, err := r.listOffsets(ctx, parts, listOffsetsEarliest)
	if err != nil {
		return nil, err
	}
	ends, err := r.listOffsets(ctx, parts, listOffsetsLatest)
	if err != nil {
		return nil, err
	}
	out := make(map[string]offsetRange, len(parts))
	for _, p := range parts {
		k := partitionKey(p.topic, p.partition)
		out[k] = offsetRange{start: starts[k], end: ends[k]}
	}
	return out, nil
}

// partitionList asks the broker for the partitions of both registry topics. Auto-creation is off, so
// a missing topic is reported as an error instead of being created empty.
func (r *Reader) partitionList(ctx context.Context) ([]topicPartition, error) {
	req := kmsg.NewPtrMetadataRequest()
	req.AllowAutoTopicCreation = false
	for _, name := range registryTopics {
		t := kmsg.NewMetadataRequestTopic()
		t.Topic = kmsg.StringPtr(name)
		req.Topics = append(req.Topics, t)
	}
	resp, err := r.client.Request(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("metadata request: %w", err)
	}
	md, ok := resp.(*kmsg.MetadataResponse)
	if !ok {
		return nil, fmt.Errorf("metadata request: unexpected response %T", resp)
	}
	seen := make(map[string]bool, len(registryTopics))
	var parts []topicPartition
	for _, t := range md.Topics {
		if t.Topic == nil {
			continue
		}
		name := *t.Topic
		if t.ErrorCode != 0 {
			return nil, fmt.Errorf("topic %s: %w", name, kerr.ErrorForCode(t.ErrorCode))
		}
		seen[name] = true
		if len(t.Partitions) == 0 {
			return nil, fmt.Errorf("topic %s: no partitions in metadata", name)
		}
		for _, p := range t.Partitions {
			if p.ErrorCode != 0 {
				return nil, fmt.Errorf("%s/%d: %w", name, p.Partition, kerr.ErrorForCode(p.ErrorCode))
			}
			parts = append(parts, topicPartition{topic: name, partition: p.Partition})
		}
	}
	for _, name := range registryTopics {
		if !seen[name] {
			return nil, fmt.Errorf("topic %s: not in metadata response", name)
		}
	}
	return parts, nil
}

// listOffsets returns the offset for timestamp ts (listOffsetsEarliest or listOffsetsLatest) of every
// partition in parts, keyed by partitionKey. A partition without an answer is an error.
func (r *Reader) listOffsets(ctx context.Context, parts []topicPartition, ts int64) (map[string]int64, error) {
	req := kmsg.NewPtrListOffsetsRequest()
	req.ReplicaID = -1
	req.IsolationLevel = 1 // read committed: the end offset is the last stable offset, not an open transaction's tail
	topicIdx := make(map[string]int)
	for _, p := range parts {
		i, ok := topicIdx[p.topic]
		if !ok {
			i = len(req.Topics)
			topicIdx[p.topic] = i
			req.Topics = append(req.Topics, kmsg.NewListOffsetsRequestTopic())
			req.Topics[i].Topic = p.topic
		}
		rp := kmsg.NewListOffsetsRequestTopicPartition()
		rp.Partition = p.partition
		rp.Timestamp = ts
		req.Topics[i].Partitions = append(req.Topics[i].Partitions, rp)
	}
	resp, err := r.client.Request(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("list offsets request: %w", err)
	}
	lo, ok := resp.(*kmsg.ListOffsetsResponse)
	if !ok {
		return nil, fmt.Errorf("list offsets request: unexpected response %T", resp)
	}
	out := make(map[string]int64, len(parts))
	for _, t := range lo.Topics {
		for _, p := range t.Partitions {
			if p.ErrorCode != 0 {
				return nil, fmt.Errorf("%s/%d: list offsets: %w", t.Topic, p.Partition, kerr.ErrorForCode(p.ErrorCode))
			}
			out[partitionKey(t.Topic, p.Partition)] = p.Offset
		}
	}
	for _, p := range parts {
		if _, ok := out[partitionKey(p.topic, p.partition)]; !ok {
			return nil, fmt.Errorf("%s/%d: no offset in list offsets response", p.topic, p.partition)
		}
	}
	return out, nil
}

type partitionPos struct {
	next int64 // offset after the last received record, control records included
}

func partitionKey(topic string, partition int32) string {
	return fmt.Sprintf("%s/%d", topic, partition)
}

// consume applies one poll result to the store. It returns the number of records applied and the
// fetch errors of the poll. track, when not nil, records the progress of each partition for CatchUp.
// Idle-window expiry is not logged; other fetch errors are logged as warnings.
func (r *Reader) consume(ctx context.Context, fetches kgo.Fetches, track map[string]*partitionPos) (int, []kgo.FetchError) {
	fetchErrs := fetches.Errors()
	for _, fe := range fetchErrs {
		if isIdleOrCancel(fe.Err) {
			continue
		}
		r.logger.Warn("registry fetch error", "topic", fe.Topic, "partition", fe.Partition, "error", fe.Err)
	}
	applied := 0
	fetches.EachRecord(func(rec *kgo.Record) {
		if track != nil {
			pos := trackOf(track, rec.Topic, rec.Partition)
			if rec.Offset+1 > pos.next {
				pos.next = rec.Offset + 1
			}
		}
		if rec.Attrs.IsControl() {
			return // a transaction marker only moves the position; it carries no registry change
		}
		if err := r.store.Apply(ctx, rec.Topic, rec.Key, rec.Value, r.decode); err != nil {
			// One bad message must not stop the snapshot: the next change for the same id repairs it.
			r.logger.Error("registry message skipped", "topic", rec.Topic, "partition", rec.Partition, "offset", rec.Offset, "error", err)
			return
		}
		applied++
	})
	return applied, fetchErrs
}

func trackOf(track map[string]*partitionPos, topic string, partition int32) *partitionPos {
	k := partitionKey(topic, partition)
	pos, ok := track[k]
	if !ok {
		pos = &partitionPos{}
		track[k] = pos
	}
	return pos
}
