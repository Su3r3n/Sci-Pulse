package state

import (
	"context"
	"testing"
)

func TestMemoryLockerIsExclusivePerSource(t *testing.T) {
	ctx := context.Background()
	l := NewMemoryLocker()

	unlockA, ok, err := l.TryLock(ctx, "openalex")
	if err != nil || !ok {
		t.Fatalf("first TryLock: ok=%v err=%v", ok, err)
	}
	if _, ok, _ := l.TryLock(ctx, "openalex"); ok {
		t.Fatal("second holder of the same source must not get the lock")
	}
	unlockB, ok, err := l.TryLock(ctx, "arxiv")
	if err != nil || !ok {
		t.Fatalf("other sources are independent: ok=%v err=%v", ok, err)
	}
	unlockB()

	unlockA()
	unlockA() // a second call is harmless
	if _, ok, _ := l.TryLock(ctx, "openalex"); !ok {
		t.Fatal("lock must be free after unlock")
	}
}

func TestMemoryLockerRespectsCancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, ok, err := NewMemoryLocker().TryLock(ctx, "openalex"); err == nil || ok {
		t.Fatalf("cancelled context must fail the attempt: ok=%v err=%v", ok, err)
	}
}
