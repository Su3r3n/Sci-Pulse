package gen

import (
	"context"
	"errors"
	"math"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/scipulse/scipulse/services/common-go/avro"
)

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *fakeClock) Advance(d time.Duration) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
	return c.t
}

type fakeProducer struct {
	n       atomic.Int64
	failAll atomic.Bool
	flushed atomic.Int64
}

func (p *fakeProducer) Produce(_ []byte, cb func(error)) {
	p.n.Add(1)
	if p.failAll.Load() {
		cb(errors.New("broker down"))
		return
	}
	cb(nil)
}
func (p *fakeProducer) Flush(context.Context) error { p.flushed.Add(1); return nil }

type okEncoder struct{}

func (okEncoder) Encode(Event) ([]byte, error) { return []byte{0}, nil }

func drive(p *Pacer, total, step time.Duration) int64 {
	var got int64
	for el := step; el <= total; el += step {
		got += int64(p.Take(t0.Add(el)))
	}
	return got
}

func within(t *testing.T, got, want int64, tol float64) {
	t.Helper()
	if math.Abs(float64(got-want)) > tol*float64(want) {
		t.Fatalf("got %d events, want %d +-%.0f%%", got, want, tol*100)
	}
}

func TestPacerHoldsRateWithin2Percent(t *testing.T) {
	for _, rate := range []int{1000, 5000, 25000} {
		// 3 ms steps emulate coarse timer wake-ups.
		got := drive(NewPacer(Schedule{Rate: float64(rate), Profile: ProfileSteady}, t0), 10*time.Second, 3*time.Millisecond)
		within(t, got, int64(rate)*10, 0.02)
	}
}

func TestPacerBurstAveragesN(t *testing.T) {
	p := NewPacer(Schedule{Rate: 1000, Profile: ProfileBurst}, t0)
	var first5, second5 int64
	for el := time.Millisecond; el <= 10*time.Second; el += time.Millisecond {
		n := int64(p.Take(t0.Add(el)))
		if el <= 5*time.Second {
			first5 += n
		} else {
			second5 += n
		}
	}
	within(t, first5, 10000, 0.02) // 5 s at 2N
	if second5 != 0 {
		t.Fatalf("idle half of the burst cycle produced %d events", second5)
	}
	got := drive(NewPacer(Schedule{Rate: 1000, Profile: ProfileBurst}, t0), 60*time.Second, 2*time.Millisecond)
	within(t, got, 60000, 0.02)
}

func TestPacerDropsStaleBacklog(t *testing.T) {
	p := NewPacer(Schedule{Rate: 1000, Profile: ProfileSteady}, t0)
	if n := p.Take(t0.Add(10 * time.Second)); n > 250 {
		t.Fatalf("catch-up after a stall emitted %d events, cap is 250", n)
	}
}

func newEngine(rate int, prod Producer) (*Engine, *fakeClock) {
	clk := &fakeClock{t: t0}
	e := New(Config{BaseRate: rate, Workers: 4}, prod, okEncoder{}, clk, nil, nil)
	e.startWorkers()
	return e, clk
}

func runSteps(e *Engine, clk *fakeClock, total, step time.Duration) {
	for el := time.Duration(0); el < total; el += step {
		e.Step(clk.Advance(step))
	}
}

func TestEngineBackgroundAndRunRate(t *testing.T) {
	prod := &fakeProducer{}
	e, clk := newEngine(40, prod)
	runSteps(e, clk, 10*time.Second, 2*time.Millisecond)
	if err := e.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	within(t, prod.n.Load(), 400, 0.02)

	prod = &fakeProducer{}
	e, clk = newEngine(0, prod) // background disabled
	runSteps(e, clk, time.Second, 2*time.Millisecond)
	if _, err := e.StartRun(1000, 10*time.Second, ProfileSteady); err != nil {
		t.Fatal(err)
	}
	runSteps(e, clk, 10*time.Second, 2*time.Millisecond)
	_ = e.Shutdown(context.Background())
	within(t, prod.n.Load(), 10000, 0.02)
	st := e.Status()
	if st.Sent != prod.n.Load() || st.Errors != 0 {
		t.Fatalf("status counters sent=%d errors=%d, produced %d", st.Sent, st.Errors, prod.n.Load())
	}
}

func TestSecondRunIsBusyAndRunEndsInBackground(t *testing.T) {
	prod := &fakeProducer{}
	e, clk := newEngine(0, prod)
	if _, err := e.StartRun(100, 2*time.Second, ProfileSteady); err != nil {
		t.Fatal(err)
	}
	if _, err := e.StartRun(100, 2*time.Second, ProfileSteady); !errors.Is(err, ErrBusy) {
		t.Fatalf("second run: %v, want ErrBusy", err)
	}
	runSteps(e, clk, 3*time.Second, 5*time.Millisecond)
	if st := e.Status(); st.State != "idle" {
		t.Fatalf("state %q after duration elapsed, want idle", st.State)
	}
	if _, err := e.StartRun(100, time.Second, ProfileBurst); err != nil {
		t.Fatalf("run after finish: %v", err)
	}
	_ = e.Shutdown(context.Background())
}

func TestStopRunStopsGenerationAndFlushes(t *testing.T) {
	prod := &fakeProducer{}
	e, clk := newEngine(0, prod)
	if stopped, _ := e.StopRun(context.Background()); stopped {
		t.Fatal("stop without a run reported stopped=true")
	}
	_, _ = e.StartRun(1000, time.Minute, ProfileSteady)
	runSteps(e, clk, time.Second, 2*time.Millisecond)
	stopped, err := e.StopRun(context.Background())
	if err != nil || !stopped {
		t.Fatalf("stop: %v %v", stopped, err)
	}
	if prod.flushed.Load() != 1 {
		t.Fatal("producer buffer was not flushed on stop")
	}
	if e.Status().State != "idle" {
		t.Fatal("not idle after stop")
	}
	_ = e.Shutdown(context.Background())
	if prod.n.Load() == 0 {
		t.Fatal("nothing produced before stop")
	}
}

func TestProducerErrorsAreCounted(t *testing.T) {
	prod := &fakeProducer{}
	prod.failAll.Store(true)
	e, clk := newEngine(0, prod)
	_, _ = e.StartRun(1000, time.Minute, ProfileSteady)
	runSteps(e, clk, time.Second, 2*time.Millisecond)
	_ = e.Shutdown(context.Background())
	st := e.Status()
	if st.Errors < 900 || st.Sent != 0 {
		t.Fatalf("errors=%d sent=%d, want ~1000 errors and 0 sent", st.Errors, st.Sent)
	}
}

func TestStatusHasAllFieldsAndRates(t *testing.T) {
	prod := &fakeProducer{}
	e, clk := newEngine(0, prod)
	_, _ = e.StartRun(1000, time.Minute, ProfileSteady)
	runSteps(e, clk, time.Second, 2*time.Millisecond)
	_ = e.Shutdown(context.Background())
	e.Sample(clk.Now())
	st := e.Status()
	if st.State != "running" || st.RunID == "" || st.Rate != 1000 || st.Profile != ProfileSteady || st.StartedAt == nil {
		t.Fatalf("incomplete status: %+v", st)
	}
	within(t, int64(st.OfferedRate), 1000, 0.02)
	within(t, int64(st.AchievedRate), 1000, 0.02)
}

func TestEventEncodesWithContractSchema(t *testing.T) {
	contract, err := os.ReadFile("../../../../contracts/synthetic_event.v1.avsc")
	if err != nil {
		t.Fatal(err)
	}
	if string(contract) != SyntheticSchema {
		t.Fatal("embedded synthetic_event.v1.avsc differs from contracts/synthetic_event.v1.avsc")
	}
	schema, err := avro.Parse(SyntheticSchema)
	if err != nil {
		t.Fatal(err)
	}
	codec := avro.NewCodec(nil)
	now := t0.Add(123456 * time.Microsecond)
	ev := Event{EventType: "click", Country: "DE", LatencyMs: 42, Bytes: 1000, ProducedAt: now, Synthetic: true}
	wire, err := codec.EncodeWithSchema(7, schema, ev)
	if err != nil {
		t.Fatal(err)
	}
	var back Event
	if id, err := codec.DecodeWithSchema(schema, wire, &back); err != nil || id != 7 {
		t.Fatalf("decode: id=%d err=%v", id, err)
	}
	if !back.ProducedAt.Equal(now) || back.EventType != "click" || !back.Synthetic {
		t.Fatalf("round trip mismatch: %+v", back)
	}
}
