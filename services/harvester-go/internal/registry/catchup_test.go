package registry

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// produceRegistry writes project and repo rows to the kfake cluster through a real producer.
func produceRegistry(t *testing.T, f *wireFixture, brokers []string, projects, repos int) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatalf("producer: %v", err)
	}
	defer cl.Close()
	var recs []*kgo.Record
	for i := 1; i <= projects; i++ {
		recs = append(recs, &kgo.Record{
			Topic: TopicProjects,
			Key:   f.key(int64(i)),
			Value: f.encode("project", project(int64(i), "p"+strings.Repeat("x", i%5), "active", int32(i), nil)),
		})
	}
	for i := 1; i <= repos; i++ {
		recs = append(recs, &kgo.Record{
			Topic: TopicRepos,
			Key:   f.key(int64(i)),
			Value: f.encode("repo", repo(int64(i), 1, "org/repo"+strings.Repeat("x", i%5), true)),
		})
	}
	if err := cl.ProduceSync(context.Background(), recs...).FirstErr(); err != nil {
		t.Fatalf("produce: %v", err)
	}
}

func newTestReader(t *testing.T, brokers []string) (*Reader, *Store) {
	t.Helper()
	st := NewStore()
	f := newWireFixture(t)
	r, err := NewReader(brokers, st, f.decoder(), nil)
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	t.Cleanup(r.Close)
	return r, st
}

func TestCatchUpLoadsFullSnapshotFromThreeBrokers(t *testing.T) {
	cluster, err := kfake.NewCluster(
		kfake.NumBrokers(3),
		kfake.SeedTopics(3, TopicProjects, TopicRepos),
	)
	if err != nil {
		t.Fatalf("kfake cluster: %v", err)
	}
	defer cluster.Close()
	brokers := cluster.ListenAddrs()
	produceRegistry(t, newWireFixture(t), brokers, 60, 6)

	r, st := newTestReader(t, brokers)
	if err := r.CatchUp(context.Background(), 300*time.Millisecond, 30*time.Second); err != nil {
		t.Fatalf("CatchUp: %v", err)
	}
	if p, rp := st.Len(); p != 60 || rp != 6 {
		t.Fatalf("snapshot = %d projects, %d repos; want 60, 6", p, rp)
	}
}

func TestCatchUpWaitsForSlowListOffsets(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(2, TopicProjects, TopicRepos))
	if err != nil {
		t.Fatalf("kfake cluster: %v", err)
	}
	defer cluster.Close()
	brokers := cluster.ListenAddrs()
	produceRegistry(t, newWireFixture(t), brokers, 20, 2)

	// Only the first ListOffsets is delayed; it is then served normally.
	var once sync.Once
	cluster.ControlKey(kmsg.NewPtrListOffsetsRequest().Key(), func(kmsg.Request) (kmsg.Response, error, bool) {
		once.Do(func() { time.Sleep(1500 * time.Millisecond) })
		return nil, nil, false
	})

	r, st := newTestReader(t, brokers)
	if err := r.CatchUp(context.Background(), 200*time.Millisecond, 30*time.Second); err != nil {
		t.Fatalf("CatchUp: %v", err)
	}
	if p, rp := st.Len(); p != 20 || rp != 2 {
		t.Fatalf("snapshot = %d projects, %d repos; want 20, 2", p, rp)
	}
}

func TestCatchUpEmptyTopicsSucceedOnConfirmedMetadata(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, TopicProjects, TopicRepos))
	if err != nil {
		t.Fatalf("kfake cluster: %v", err)
	}
	defer cluster.Close()

	r, st := newTestReader(t, cluster.ListenAddrs())
	if err := r.CatchUp(context.Background(), 200*time.Millisecond, 30*time.Second); err != nil {
		t.Fatalf("CatchUp on empty topics: %v", err)
	}
	if p, rp := st.Len(); p != 0 || rp != 0 {
		t.Fatalf("snapshot = %d projects, %d repos; want empty", p, rp)
	}
}

func TestCatchUpFailsWhenMissingTopicFast(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, TopicProjects))
	if err != nil {
		t.Fatalf("kfake cluster: %v", err)
	}
	defer cluster.Close()

	r, _ := newTestReader(t, cluster.ListenAddrs())
	start := time.Now()
	err = r.CatchUp(context.Background(), 200*time.Millisecond, 30*time.Second)
	if err == nil {
		t.Fatal("CatchUp with a missing topic returned nil; want an error")
	}
	if !strings.Contains(err.Error(), TopicRepos) {
		t.Fatalf("error %q does not name the missing topic %s", err, TopicRepos)
	}
	if elapsed := time.Since(start); elapsed > 10*time.Second {
		t.Fatalf("missing topic took %s to fail; it should fail at once", elapsed)
	}
}

func TestCatchUpFailsWhenBrokerUnreachable(t *testing.T) {
	r, _ := newTestReader(t, []string{"127.0.0.1:1"})
	err := r.CatchUp(context.Background(), 100*time.Millisecond, 2*time.Second)
	if err == nil {
		t.Fatal("CatchUp with an unreachable broker returned nil; want an error")
	}
}

// A committed transaction leaves a control marker at the log tail: the high watermark lies one past the
// last data record (here a tombstone). CatchUp must finish by position, not wait for its limit.
func TestCatchUpTailTransactionMarkerAndTombstone(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, TopicProjects, TopicRepos))
	if err != nil {
		t.Fatalf("kfake cluster: %v", err)
	}
	defer cluster.Close()
	brokers := cluster.ListenAddrs()
	f := newWireFixture(t)

	tx, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.TransactionalID("registry-test"))
	if err != nil {
		t.Fatalf("txn producer: %v", err)
	}
	defer tx.Close()
	ctx := context.Background()
	if err := tx.BeginTransaction(); err != nil {
		t.Fatalf("begin: %v", err)
	}
	var recs []*kgo.Record
	for i := 1; i <= 5; i++ {
		recs = append(recs, &kgo.Record{Topic: TopicProjects, Key: f.key(int64(i)),
			Value: f.encode("project", project(int64(i), "p"+strings.Repeat("x", i), "active", int32(i), nil))})
	}
	recs = append(recs, &kgo.Record{Topic: TopicProjects, Key: f.key(5), Value: nil}) // tombstone, the last data record
	if err := tx.ProduceSync(ctx, recs...).FirstErr(); err != nil {
		t.Fatalf("produce: %v", err)
	}
	if err := tx.EndTransaction(ctx, kgo.TryCommit); err != nil {
		t.Fatalf("commit: %v", err)
	}

	r, st := newTestReader(t, brokers)
	start := time.Now()
	if err := r.CatchUp(ctx, 300*time.Millisecond, 40*time.Second); err != nil {
		t.Fatalf("CatchUp: %v", err)
	}
	if d := time.Since(start); d > 20*time.Second {
		t.Fatalf("CatchUp took %s: it waited for the limit instead of finishing at the marker", d)
	}
	if p, rp := st.Len(); p != 4 || rp != 0 {
		t.Fatalf("snapshot = %d projects, %d repos; want 4, 0 (project 5 deleted by the tombstone)", p, rp)
	}
}

// Records of an aborted transaction are not part of the snapshot, and CatchUp still finishes by position.
func TestCatchUpSkipsAbortedTransaction(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, TopicProjects, TopicRepos))
	if err != nil {
		t.Fatalf("kfake cluster: %v", err)
	}
	defer cluster.Close()
	brokers := cluster.ListenAddrs()
	f := newWireFixture(t)
	ctx := context.Background()

	tx, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.TransactionalID("registry-abort"))
	if err != nil {
		t.Fatalf("txn producer: %v", err)
	}
	defer tx.Close()
	send := func(id int64, end kgo.TransactionEndTry) {
		if err := tx.BeginTransaction(); err != nil {
			t.Fatalf("begin: %v", err)
		}
		rec := &kgo.Record{Topic: TopicProjects, Key: f.key(id), Value: f.encode("project", project(id, "p", "active", int32(id), nil))}
		if err := tx.ProduceSync(ctx, rec).FirstErr(); err != nil {
			t.Fatalf("produce: %v", err)
		}
		if err := tx.EndTransaction(ctx, end); err != nil {
			t.Fatalf("end: %v", err)
		}
	}
	send(1, kgo.TryCommit)
	send(2, kgo.TryAbort)

	r, st := newTestReader(t, brokers)
	if err := r.CatchUp(ctx, 300*time.Millisecond, 40*time.Second); err != nil {
		t.Fatalf("CatchUp: %v", err)
	}
	if p, _ := st.Len(); p != 1 {
		t.Fatalf("snapshot has %d projects, want 1 (the aborted one is excluded)", p)
	}
}
