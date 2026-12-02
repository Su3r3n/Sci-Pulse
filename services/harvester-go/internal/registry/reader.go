package registry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// ClientID is the Kafka client id of the registry reader.
const ClientID = "harvester-registry"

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

// CatchUp reads the topics from the beginning until the topics are drained: a poll that ends by the
// idle window with no real error, and every partition seen has reached its high watermark.
// It gives up with an error after limit. It is used by --once and by the daemon before its first
// pass, which need a complete snapshot before they plan jobs.
func (r *Reader) CatchUp(ctx context.Context, idle, limit time.Duration) error {
	deadline := time.Now().Add(limit)
	track := make(map[string]*partitionPos)
	applied := 0
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("registry: catch-up not finished within %s", limit)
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
		if catchUpDone(fetchErrs, track) {
			break
		}
	}
	r.logger.Info("registry snapshot loaded", "changes", applied)
	if applied == 0 {
		r.logger.Warn("registry topics returned no changes; the snapshot is empty", "topics", []string{TopicProjects, TopicRepos})
	}
	return nil
}

// catchUpDone reports whether CatchUp may stop. Idle-window expiry is not a failure, so it does not
// block completion; any other fetch error does. Every partition seen must have reached its high
// watermark; with no partition seen yet, an idle poll completes the catch-up (empty topics).
func catchUpDone(fetchErrs []kgo.FetchError, track map[string]*partitionPos) bool {
	return realFetchErrors(fetchErrs) == 0 && caughtUp(track)
}

// realFetchErrors counts the fetch errors that are not the expiry of the idle window or of the
// caller's context. The Kafka client reports those as context.DeadlineExceeded or context.Canceled
// on an empty poll.
func realFetchErrors(fetchErrs []kgo.FetchError) int {
	n := 0
	for _, fe := range fetchErrs {
		if errors.Is(fe.Err, context.DeadlineExceeded) || errors.Is(fe.Err, context.Canceled) {
			continue
		}
		n++
	}
	return n
}

type partitionPos struct {
	next int64 // offset after the last applied record
	hw   int64 // high watermark reported by the broker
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
		if errors.Is(fe.Err, context.DeadlineExceeded) || errors.Is(fe.Err, context.Canceled) {
			continue
		}
		r.logger.Warn("registry fetch error", "topic", fe.Topic, "partition", fe.Partition, "error", fe.Err)
	}
	if track != nil {
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			pos := trackOf(track, p.Topic, p.Partition)
			pos.hw = p.HighWatermark
		})
	}
	applied := 0
	fetches.EachRecord(func(rec *kgo.Record) {
		if track != nil {
			pos := trackOf(track, rec.Topic, rec.Partition)
			if rec.Offset+1 > pos.next {
				pos.next = rec.Offset + 1
			}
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

func caughtUp(track map[string]*partitionPos) bool {
	for _, pos := range track {
		if pos.next < pos.hw {
			return false
		}
	}
	return true
}
