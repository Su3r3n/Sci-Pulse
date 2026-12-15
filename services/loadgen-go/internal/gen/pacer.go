package gen

import (
	"math"
	"time"
)

// Profiles accepted by the control API.
const (
	ProfileSteady = "steady"
	ProfileBurst  = "burst"
)

// burstPhase is the length of the high and of the idle half of one burst cycle.
const burstPhase = 5 * time.Second

// Schedule is a rate plan: the cumulative number of events due after a given elapsed time.
// steady offers N/s; burst alternates 5 s at 2N/s and 5 s at 0 (N/s on average).
type Schedule struct {
	Rate    float64 // N, events per second
	Profile string
}

// Cumulative returns the (fractional) number of events due after elapsed.
func (s Schedule) Cumulative(elapsed time.Duration) float64 {
	if elapsed <= 0 {
		return 0
	}
	if s.Profile != ProfileBurst {
		return s.Rate * elapsed.Seconds()
	}
	cycle := 2 * burstPhase
	full := elapsed / cycle
	rest := elapsed % cycle
	if rest > burstPhase {
		rest = burstPhase
	}
	return 2 * s.Rate * (float64(full)*burstPhase.Seconds() + rest.Seconds())
}

// PeakRate is the highest instantaneous rate of the schedule.
func (s Schedule) PeakRate() float64 {
	if s.Profile == ProfileBurst {
		return 2 * s.Rate
	}
	return s.Rate
}

// Pacer is a token bucket driven by a Schedule and an externally supplied clock reading. Tokens
// accrue as the exact integral of the schedule (no per-token sleeping), so the long-run rate does
// not depend on timer granularity. The bucket holds at most maxBacklog of peak-rate tokens: after a
// stall longer than that the excess is dropped rather than replayed as a thundering burst.
// Pacer is not safe for concurrent use.
type Pacer struct {
	sched  Schedule
	start  time.Time
	issued int64
	cap    int64
}

// maxBacklog bounds how far behind schedule the pacer may catch up.
const maxBacklog = 250 * time.Millisecond

// NewPacer starts a pacer at start.
func NewPacer(s Schedule, start time.Time) *Pacer {
	c := int64(math.Ceil(s.PeakRate() * maxBacklog.Seconds()))
	if c < 1 {
		c = 1
	}
	return &Pacer{sched: s, start: start, cap: c}
}

// Take returns the whole number of events due at now since the previous call.
func (p *Pacer) Take(now time.Time) int {
	due := int64(math.Floor(p.sched.Cumulative(now.Sub(p.start)))) - p.issued
	if due <= 0 {
		return 0
	}
	if due > p.cap {
		p.issued += due - p.cap // drop the stale part of the backlog
		due = p.cap
	}
	p.issued += due
	return int(due)
}

// Issued is the total number of events handed out so far (including dropped backlog).
func (p *Pacer) Issued() int64 { return p.issued }
