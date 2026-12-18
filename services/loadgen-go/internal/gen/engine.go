package gen

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	mrand "math/rand/v2"
	"sync"
	"sync/atomic"
	"time"
)

// ErrBusy is returned by Start while a stress test is running.
var ErrBusy = errors.New("a stress test is already running")

// Producer is the part of the Kafka producer the generator needs. Produce must not block longer
// than the producer's own back-pressure; cb is called exactly once, with nil once the broker
// acknowledged the record.
type Producer interface {
	Produce(value []byte, cb func(error))
	Flush(ctx context.Context) error
}

// Encoder turns an event into a Confluent-framed Avro message.
type Encoder interface {
	Encode(Event) ([]byte, error)
}

// Clock abstracts time so pacing can be tested deterministically.
type Clock interface{ Now() time.Time }

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

// Observer receives counter updates (backed by Prometheus in production).
type Observer interface {
	Sent()
	Error()
	Rates(offered, achieved float64)
}

type noopObserver struct{}

func (noopObserver) Sent()              {}
func (noopObserver) Error()             {}
func (noopObserver) Rates(_, _ float64) {}

// Status is the body of GET /api/v1/status. Counters belong to the current or, when idle, the
// last stress run; offered/achieved are the rates over the last sampled second (background
// traffic included).
type Status struct {
	State        string     `json:"state"` // "idle" | "running"
	RunID        string     `json:"run_id"`
	Rate         int        `json:"rate"`
	Profile      string     `json:"profile"`
	StartedAt    *time.Time `json:"started_at"`
	Sent         int64      `json:"sent"`
	Errors       int64      `json:"errors"`
	OfferedRate  float64    `json:"offered_rate"`
	AchievedRate float64    `json:"achieved_rate"`
}

// RunInfo describes a freshly started stress test (the 202 response).
type RunInfo struct {
	RunID    string `json:"run_id"`
	Rate     int    `json:"rate"`
	Duration string `json:"duration"`
	Profile  string `json:"profile"`
}

// Config configures the Engine.
type Config struct {
	BaseRate int // background events per second; 0 disables the background load
	Workers  int
}

type runStats struct {
	id        string
	rate      int
	profile   string
	started   time.Time
	duration  time.Duration
	sent      atomic.Int64
	errors    atomic.Int64
	cancelled atomic.Bool // set by Stop: queued batches are discarded
}

type batch struct {
	n     int
	stats *runStats // nil for background events
}

// Engine paces and produces synthetic events. Background load (BaseRate) runs whenever no stress
// test does. Not started goroutines are harmless: Step may be driven manually in tests.
type Engine struct {
	cfg    Config
	prod   Producer
	enc    Encoder
	clock  Clock
	obs    Observer
	logger *slog.Logger

	mu     sync.Mutex
	pacer  *Pacer    // current schedule (background or stress)
	active *runStats // running stress test, nil when idle
	last   *runStats // last stress test (running or finished)

	work chan batch
	wg   sync.WaitGroup // workers

	offeredTotal  atomic.Int64
	achievedTotal atomic.Int64
	pending       atomic.Int64 // produced but not yet acknowledged

	rateMu              sync.Mutex
	lastSample          time.Time
	prevOff, prevAch    int64
	offeredR, achievedR float64

	loopDone chan struct{}
	cancel   context.CancelFunc
	ctx      context.Context
}

// New builds an Engine; call Start to run it.
func New(cfg Config, prod Producer, enc Encoder, clock Clock, obs Observer, logger *slog.Logger) *Engine {
	if cfg.Workers <= 0 {
		cfg.Workers = 4
	}
	if clock == nil {
		clock = realClock{}
	}
	if obs == nil {
		obs = noopObserver{}
	}
	if logger == nil {
		logger = slog.Default()
	}
	ctx, cancel := context.WithCancel(context.Background())
	e := &Engine{
		cfg: cfg, prod: prod, enc: enc, clock: clock, obs: obs, logger: logger,
		work: make(chan batch, 256), ctx: ctx, cancel: cancel,
	}
	now := clock.Now()
	e.lastSample = now
	e.pacer = e.backgroundPacer(now)
	return e
}

func (e *Engine) backgroundPacer(now time.Time) *Pacer {
	return NewPacer(Schedule{Rate: float64(e.cfg.BaseRate), Profile: ProfileSteady}, now)
}

// Start launches the workers and the dispatch loop.
func (e *Engine) Start() {
	e.startWorkers()
	e.loopDone = make(chan struct{})
	go e.loop()
}

func (e *Engine) startWorkers() {
	for i := 0; i < e.cfg.Workers; i++ {
		e.wg.Add(1)
		go e.worker()
	}
}

func (e *Engine) loop() {
	defer close(e.loopDone)
	step := time.NewTicker(2 * time.Millisecond)
	defer step.Stop()
	sample := time.NewTicker(time.Second)
	defer sample.Stop()
	for {
		select {
		case <-e.ctx.Done():
			return
		case now := <-step.C:
			e.Step(now)
		case now := <-sample.C:
			e.Sample(now)
		}
	}
}

// Step performs one dispatch iteration at time now: it ends an expired stress test, takes the
// events due from the pacer and queues them for the workers (blocking while workers lag behind).
func (e *Engine) Step(now time.Time) {
	e.mu.Lock()
	if e.active != nil && now.Sub(e.active.started) >= e.active.duration {
		// The run is over: fall back to the background schedule from now on.
		e.logger.Info("stress test finished", "run_id", e.active.id,
			"sent", e.active.sent.Load(), "errors", e.active.errors.Load())
		e.active = nil
		e.pacer = e.backgroundPacer(now)
	}
	n := e.pacer.Take(now)
	stats := e.active
	e.mu.Unlock()
	if n <= 0 {
		return
	}
	e.offeredTotal.Add(int64(n))
	select {
	case e.work <- batch{n: n, stats: stats}:
	case <-e.ctx.Done():
	}
}

// Start begins a stress test (replacing the background load for its duration).
func (e *Engine) StartRun(rate int, duration time.Duration, profile string) (RunInfo, error) {
	if rate <= 0 || duration <= 0 || (profile != ProfileSteady && profile != ProfileBurst) {
		return RunInfo{}, fmt.Errorf("invalid run parameters rate=%d duration=%s profile=%q", rate, duration, profile)
	}
	var idb [6]byte
	if _, err := rand.Read(idb[:]); err != nil {
		return RunInfo{}, fmt.Errorf("generate run id: %w", err)
	}
	now := e.clock.Now()
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.active != nil {
		return RunInfo{}, ErrBusy
	}
	st := &runStats{id: hex.EncodeToString(idb[:]), rate: rate, profile: profile, started: now, duration: duration}
	e.active = st
	e.last = st
	e.pacer = NewPacer(Schedule{Rate: float64(rate), Profile: profile}, now)
	e.logger.Info("stress test started", "run_id", st.id, "rate", rate, "duration", duration, "profile", profile)
	return RunInfo{RunID: st.id, Rate: rate, Duration: duration.String(), Profile: profile}, nil
}

// StopRun stops the running stress test (if any), returns to the background load and flushes the
// producer buffer within ctx. It reports whether a run was actually stopped.
func (e *Engine) StopRun(ctx context.Context) (bool, error) {
	e.mu.Lock()
	st := e.active
	if st != nil {
		st.cancelled.Store(true)
		e.active = nil
		e.pacer = e.backgroundPacer(e.clock.Now())
	}
	e.mu.Unlock()
	if st == nil {
		return false, nil
	}
	e.logger.Info("stress test stopped", "run_id", st.id)
	return true, e.prod.Flush(ctx)
}

// Status returns a snapshot for GET /api/v1/status.
func (e *Engine) Status() Status {
	e.mu.Lock()
	active, last := e.active, e.last
	e.mu.Unlock()
	e.rateMu.Lock()
	off, ach := e.offeredR, e.achievedR
	e.rateMu.Unlock()
	s := Status{State: "idle", OfferedRate: off, AchievedRate: ach}
	if active != nil {
		s.State = "running"
	}
	if last != nil {
		started := last.started.UTC()
		s.RunID, s.Rate, s.Profile, s.StartedAt = last.id, last.rate, last.profile, &started
		s.Sent, s.Errors = last.sent.Load(), last.errors.Load()
	}
	return s
}

// Sample recomputes offered/achieved rates over the interval since the previous sample.
func (e *Engine) Sample(now time.Time) {
	e.rateMu.Lock()
	dt := now.Sub(e.lastSample).Seconds()
	if dt <= 0 {
		e.rateMu.Unlock()
		return
	}
	off, ach := e.offeredTotal.Load(), e.achievedTotal.Load()
	e.offeredR = float64(off-e.prevOff) / dt
	e.achievedR = float64(ach-e.prevAch) / dt
	e.prevOff, e.prevAch, e.lastSample = off, ach, now
	o, a := e.offeredR, e.achievedR
	e.rateMu.Unlock()
	e.obs.Rates(o, a)
}

// Shutdown stops generating, lets the workers drain queued batches, then flushes the producer
// within ctx. The caller closes the producer afterwards.
func (e *Engine) Shutdown(ctx context.Context) error {
	e.cancel()
	if e.loopDone != nil {
		<-e.loopDone
	}
	close(e.work)
	e.wg.Wait()
	return e.prod.Flush(ctx)
}

func (e *Engine) worker() {
	defer e.wg.Done()
	r := mrand.New(mrand.NewPCG(mrand.Uint64(), mrand.Uint64()))
	for b := range e.work {
		for i := 0; i < b.n; i++ {
			if b.stats != nil && b.stats.cancelled.Load() {
				break
			}
			e.produceOne(r, b.stats)
		}
	}
}

func (e *Engine) produceOne(r *mrand.Rand, st *runStats) {
	fail := func() {
		if st != nil {
			st.errors.Add(1)
		}
		e.obs.Error()
	}
	wire, err := e.enc.Encode(NewEvent(r, e.clock.Now()))
	if err != nil {
		fail()
		return
	}
	e.prod.Produce(wire, func(err error) {
		if err != nil {
			fail()
			return
		}
		if st != nil {
			st.sent.Add(1)
		}
		e.achievedTotal.Add(1)
		e.obs.Sent()
	})
}
