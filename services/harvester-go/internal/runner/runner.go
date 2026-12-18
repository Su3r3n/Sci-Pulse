package runner

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/scipulse/scipulse/services/harvester-go/internal/metrics"
	"github.com/scipulse/scipulse/services/harvester-go/internal/pipeline"
	"github.com/scipulse/scipulse/services/harvester-go/internal/sink"
	"github.com/scipulse/scipulse/services/harvester-go/internal/source"
	"github.com/scipulse/scipulse/services/harvester-go/internal/state"
)

const (
	defaultBatchSize = 100
	// defaultBatchMaxBytes bounds a batch by raw body size as well: one INSPIRE hit with a collaboration
	// author list is about 1 MB, so 100 of them held in memory OOM-killed the 128 MB harvester (S5 chaos C5).
	defaultBatchMaxBytes  = 8 << 20
	defaultBatchMaxWait   = time.Second
	defaultDrainTimeout   = 15 * time.Second
	defaultPollInterval   = 1 * time.Minute
	defaultReloadInterval = 30 * time.Second
	defaultLockRetry      = 5 * time.Second
)

// ErrLockTimeout is returned when a source lock is not acquired within Config.LockWait.
var ErrLockTimeout = errors.New("source lock not acquired")

// Config controls Runner execution and graceful drain behavior.
type Config struct {
	BatchSize int
	// BatchMaxBytes produces the batch early once its raw bodies reach this size (default 8 MiB).
	BatchMaxBytes int
	// BatchMaxWait produces an incomplete batch once its first record has waited this long (default 1s),
	// so a slow source (a paced replay) does not hold acknowledged-looking records in memory.
	BatchMaxWait time.Duration
	DrainTimeout time.Duration
	PollInterval time.Duration
	Now          func() time.Time
	// Offline replays cached fixtures. Their cursors (for example datestamp 2024-06-01) must never
	// reach the production harvest_cursors table, so no cursor is saved in this mode (R6).
	Offline bool

	// Jobs, when set, supplies the jobs of every source before each pass (the registry snapshot).
	// It replaces the static jobs given to New. A source without jobs runs its general job.
	Jobs func() map[string][]source.Job
	// ReloadInterval is how often the daemon re-reads Jobs and looks for due work (default 30s),
	// so a project added to the registry is collected within about this interval.
	ReloadInterval time.Duration
	// Locker serialises batches per source across processes (daemon, --once). Nil disables locking.
	Locker state.Locker
	// LockWait bounds how long a batch waits for its source lock; LockRetry is the pause between attempts.
	LockWait  time.Duration
	LockRetry time.Duration
	// Until, when non-zero, makes RunOnce skip a source whose every cursor scope has last_success_at >= Until.
	// Ignored in offline mode (R6).
	Until time.Time
}

// Runner orchestrates fetching from Sources, running the pipeline, producing to Sink,
// and advancing cursors in State only after Kafka confirms each batch.
type Runner struct {
	sources []source.Source
	jobs    map[string][]source.Job
	state   state.Store
	sink    sink.Sink
	metrics *metrics.Metrics
	logger  *slog.Logger
	cfg     Config
	valid   atomic.Int64 // valid records handed to the sink since New; printed as rows_out by an --once run
}

// New creates a Runner for the provided sources and default jobs.
func New(
	sources []source.Source,
	jobs map[string][]source.Job,
	st state.Store,
	sk sink.Sink,
	m *metrics.Metrics,
	logger *slog.Logger,
	cfg Config,
) *Runner {
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = defaultBatchSize
	}
	if cfg.BatchMaxBytes <= 0 {
		cfg.BatchMaxBytes = defaultBatchMaxBytes
	}
	if cfg.BatchMaxWait <= 0 {
		cfg.BatchMaxWait = defaultBatchMaxWait
	}
	if cfg.DrainTimeout <= 0 {
		cfg.DrainTimeout = defaultDrainTimeout
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = defaultPollInterval
	}
	if cfg.ReloadInterval <= 0 {
		cfg.ReloadInterval = defaultReloadInterval
	}
	if cfg.LockRetry <= 0 {
		cfg.LockRetry = defaultLockRetry
	}
	if cfg.Offline {
		cfg.Until = time.Time{}
	}
	if cfg.Now == nil {
		cfg.Now = func() time.Time { return time.Now().UTC() }
	}
	if logger == nil {
		logger = slog.Default()
	}
	if jobs == nil {
		jobs = make(map[string][]source.Job)
	}
	return &Runner{
		sources: sources,
		jobs:    jobs,
		state:   st,
		sink:    sk,
		metrics: m,
		logger:  logger,
		cfg:     cfg,
	}
}

// ValidCount is the number of valid records (papers and code records) that passed the pipeline since the
// Runner was created. An --once run prints it as the "rows_out=<n>" line that platform/etl/steps.sh reads.
func (r *Runner) ValidCount() int64 { return r.valid.Load() }

// RunOnce executes a single pass across all sources (one worker per source). Each source's batch
// runs under its source lock; with Config.Until set, a source already covered up to Until is skipped.
func (r *Runner) RunOnce(ctx context.Context) error {
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs []error
	)

	for _, src := range r.sources {
		src := src
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := r.runSourceOnce(ctx, src); err != nil {
				mu.Lock()
				errs = append(errs, fmt.Errorf("source %s: %w", src.Name(), err))
				mu.Unlock()
			}
		}()
	}

	wg.Wait()
	return errors.Join(errs...)
}

// RunDaemon runs periodic passes with one worker per source until ctx is cancelled,
// draining in-flight batches and flushing the sink cleanly on shutdown.
func (r *Runner) RunDaemon(ctx context.Context) error {
	var wg sync.WaitGroup
	for _, src := range r.sources {
		src := src
		wg.Add(1)
		go func() {
			defer wg.Done()
			r.sourceWorkerLoop(ctx, src)
		}()
	}

	<-ctx.Done()
	r.logger.Info("daemon stopping new fetches, draining in-flight batches")
	wg.Wait()

	flushCtx, cancel := context.WithTimeout(context.Background(), r.cfg.DrainTimeout)
	defer cancel()
	if err := r.sink.Flush(flushCtx); err != nil {
		return fmt.Errorf("flush sink on shutdown: %w", err)
	}
	return nil
}

func (r *Runner) sourceWorkerLoop(ctx context.Context, src source.Source) {
	// lastRun holds, per cursor scope, when this worker last finished the scope. A scope is due
	// again after PollInterval; a scope that appears in the registry is due at once.
	lastRun := make(map[string]time.Time)
	wait := r.cfg.PollInterval
	if r.cfg.ReloadInterval < wait {
		wait = r.cfg.ReloadInterval
	}
	for {
		if ctx.Err() != nil {
			return
		}
		r.runDueJobs(ctx, src, lastRun)
		if ctx.Err() != nil {
			return
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

// runDueJobs runs the jobs of src that are due, as one batch under the source lock.
func (r *Runner) runDueJobs(ctx context.Context, src source.Source, lastRun map[string]time.Time) {
	now := time.Now().UTC()
	var due []source.Job
	for _, job := range r.expandedJobs(src) {
		if last, seen := lastRun[job.Scope()]; seen && now.Sub(last) < r.cfg.PollInterval {
			continue
		}
		due = append(due, job)
	}
	if len(due) == 0 {
		return
	}

	unlock, err := r.acquireLock(ctx, src.Name())
	if err != nil {
		if ctx.Err() == nil {
			r.logger.Warn("source batch skipped", "source", src.Name(), "error", err)
		}
		return
	}
	defer unlock()

	for _, job := range due {
		if ctx.Err() != nil {
			return
		}
		err := r.runJob(ctx, src, job)
		lastRun[job.Scope()] = time.Now().UTC()
		if err != nil && !errors.Is(err, context.Canceled) {
			r.logger.Error("source pass failed", "source", src.Name(), "scope", job.Scope(), "error", err)
		}
	}
}

// runSourceOnce is one --once pass over src: lock, optional --until check, then every job.
func (r *Runner) runSourceOnce(ctx context.Context, src source.Source) error {
	jobs := r.expandedJobs(src)

	unlock, err := r.acquireLock(ctx, src.Name())
	if err != nil {
		return err
	}
	defer unlock()

	if r.untilCovered(ctx, src, jobs) {
		r.logger.Info("source skipped: already harvested until --until", "source", src.Name(), "until", r.cfg.Until)
		return nil
	}
	return r.runJobs(ctx, src, jobs)
}

// untilCovered reports whether every scope of jobs has last_success_at >= Until. Any missing or older
// scope, or a failed cursor read, means the source must run.
func (r *Runner) untilCovered(ctx context.Context, src source.Source, jobs []source.Job) bool {
	if r.cfg.Until.IsZero() || len(jobs) == 0 {
		return false
	}
	for _, job := range jobs {
		cur, ok, err := r.state.GetCursor(ctx, src.Name(), job.Scope())
		if err != nil {
			r.logger.Warn("cursor read failed, source will run", "source", src.Name(), "scope", job.Scope(), "error", err)
			return false
		}
		if !ok || cur.LastSuccessAt == nil || cur.LastSuccessAt.Before(r.cfg.Until) {
			return false
		}
	}
	return true
}

// acquireLock takes the batch lock of source, retrying every LockRetry until LockWait is spent.
// It returns the unlock function, or ErrLockTimeout. Without a Locker it returns a no-op unlock.
func (r *Runner) acquireLock(ctx context.Context, source string) (func(), error) {
	if r.cfg.Locker == nil {
		return func() {}, nil
	}
	deadline := time.Now().Add(r.cfg.LockWait)
	for {
		unlock, ok, err := r.cfg.Locker.TryLock(ctx, source)
		if err != nil {
			return nil, fmt.Errorf("lock %s: %w", source, err)
		}
		if ok {
			return unlock, nil
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return nil, fmt.Errorf("%w: %s within %s", ErrLockTimeout, source, r.cfg.LockWait)
		}
		wait := r.cfg.LockRetry
		if remaining < wait {
			wait = remaining
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}

// jobsFor returns the current jobs of a source: from Config.Jobs when set, else the static jobs.
func (r *Runner) jobsFor(name string) []source.Job {
	if r.cfg.Jobs != nil {
		return r.cfg.Jobs()[name]
	}
	return r.jobs[name]
}

// expandedJobs returns the current jobs of src with a general job when there are none and with
// sources that split one job into several scopes (arXiv) already split.
func (r *Runner) expandedJobs(src source.Source) []source.Job {
	jobs := r.jobsFor(src.Name())
	if len(jobs) == 0 {
		if req, ok := src.(source.JobRequirer); ok && req.RequiresJobs() {
			return nil // no project selects anything: do not run a general job, nor report a success for it
		}
		jobs = []source.Job{{}}
	}
	if splitter, ok := src.(source.JobSplitter); ok {
		var expanded []source.Job
		for _, job := range jobs {
			expanded = append(expanded, splitter.SplitJobs(job)...)
		}
		jobs = expanded
	}
	return jobs
}

// runJobs runs every job of src in order. A failing scope does not stop the others; every failure is
// reported so --once exits with 1.
func (r *Runner) runJobs(ctx context.Context, src source.Source, jobs []source.Job) error {
	var errs []error
	for _, job := range jobs {
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			break
		}
		if err := r.runJob(ctx, src, job); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// runJob harvests one scope. Cursor rules (§5.3):
//   - the cursor of a scope is read from state and moves only after Kafka acknowledged the records behind it;
//   - an ordered source (OpenAlex sorted by updated_date) commits after every acknowledged batch, with the
//     highest cursor among acknowledged records;
//   - an unordered source (arXiv) commits once, after the whole job is acknowledged;
//   - a terminal source error or an interrupted context never finalises an unordered cursor.
func (r *Runner) runJob(ctx context.Context, src source.Source, job source.Job) error {
	scope := job.Scope()
	cur, ok, err := r.state.GetCursor(ctx, src.Name(), scope)
	if err != nil {
		return fmt.Errorf("load cursor (%s/%s): %w", src.Name(), scope, err)
	}
	if ok && job.Since == "" {
		job.Since = cur.CursorValue
	}
	ordered := source.IsOrdered(src)

	// The fetch context is cancelled on return, so the source goroutine never blocks on an abandoned channel.
	fetchCtx, cancelFetch := context.WithCancel(ctx)
	ch, err := src.Fetch(fetchCtx, job)
	if err != nil {
		cancelFetch()
		_ = r.state.RecordError(context.Background(), src.Name(), scope, err.Error())
		return fmt.Errorf("fetch (%s/%s): %w", src.Name(), scope, err)
	}
	defer func() {
		cancelFetch()
		go func() {
			for range ch {
			}
		}()
	}()

	var (
		batch      []sink.BatchItem
		batchBytes int         // raw body bytes of the pending batch
		batchMax   string      // highest cursor among records of the pending batch
		acked      = job.Since // highest cursor such that all records up to it are acknowledged
	)

	waitTimer := time.NewTimer(time.Hour)
	waitTimer.Stop() // armed when a batch gets its first record (Go 1.23+ timers: no stale ticks after Stop)
	defer waitTimer.Stop()

	// ackBatch produces the pending batch, waits for Kafka acknowledgement and moves acked forward.
	ackBatch := func() error {
		if len(batch) == 0 {
			return nil
		}
		waitTimer.Stop()
		// Detach from cancellation so already-fetched records are produced and committed on SIGTERM.
		drainCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.cfg.DrainTimeout)
		defer cancel()

		if err := r.sink.ProduceBatch(drainCtx, batch); err != nil {
			_ = r.state.RecordError(drainCtx, src.Name(), scope, err.Error())
			return fmt.Errorf("produce batch (%s/%s): %w", src.Name(), scope, err)
		}
		if err := r.sink.Flush(drainCtx); err != nil {
			_ = r.state.RecordError(drainCtx, src.Name(), scope, err.Error())
			return fmt.Errorf("flush batch (%s/%s): %w", src.Name(), scope, err)
		}

		if batchMax > acked {
			acked = batchMax
		}
		clear(batch) // drop references to the bodies before reusing the backing array
		batch = batch[:0]
		batchBytes = 0
		batchMax = ""
		if ordered {
			return r.commitCursor(drainCtx, src.Name(), scope, acked)
		}
		return nil
	}

	// A batch also goes out when its first record has waited BatchMaxWait: a source that delivers slowly
	// (a paced replay) must not keep records unproduced until the batch fills.
	var fetchErr error
fetchLoop:
	for {
		var rec source.RawRecord
		select {
		case got, open := <-ch:
			if !open {
				break fetchLoop
			}
			rec = got
		case <-waitTimer.C:
			if err := ackBatch(); err != nil {
				return err
			}
			continue
		}
		if rec.Err != nil {
			fetchErr = rec.Err
			break
		}
		r.metrics.IncFetched(src.Name())
		now := r.cfg.Now()
		res := pipeline.Process(rec, now)
		if res.Paper != nil || res.Record != nil {
			r.metrics.IncValid(src.Name())
			r.valid.Add(1)
		} else if res.DLQ != nil {
			r.metrics.IncDLQ(src.Name(), res.DLQ.Reason)
		}

		if rec.Cursor > batchMax {
			batchMax = rec.Cursor
		}

		batch = append(batch, sink.BatchItem{
			Result:  res,
			RawBody: rec.Body,
		})
		batchBytes += len(rec.Body)
		if len(batch) == 1 {
			waitTimer.Reset(r.cfg.BatchMaxWait)
		}

		if len(batch) >= r.cfg.BatchSize || batchBytes >= r.cfg.BatchMaxBytes {
			if err := ackBatch(); err != nil {
				return err
			}
		}
	}

	// Records fetched before a failure or an interruption are still valid; produce them.
	if err := ackBatch(); err != nil {
		return err
	}
	if fetchErr != nil {
		_ = r.state.RecordError(context.Background(), src.Name(), scope, fetchErr.Error())
		return fmt.Errorf("fetch (%s/%s): %w", src.Name(), scope, fetchErr)
	}
	if err := ctx.Err(); err != nil {
		// The stream may have been cut short; the job is not complete, so an unordered cursor stays.
		return err
	}
	return r.finishJob(ctx, src.Name(), scope, acked)
}

// finishJob records a complete job. An unordered cursor becomes final here; an ordered one is saved again,
// so a pass without new records still counts as a success (last_success_at, the success gauge) and
// clears last_error left by an earlier failed pass. With no cursor at all (no records ever), only
// last_error is cleared and the gauge set. Offline mode changes nothing.
func (r *Runner) finishJob(ctx context.Context, sourceName, scope, acked string) error {
	if r.cfg.Offline {
		return nil
	}
	if acked != "" {
		return r.commitCursor(ctx, sourceName, scope, acked)
	}
	if err := r.state.ClearError(ctx, sourceName, scope); err != nil {
		return fmt.Errorf("clear error (%s/%s): %w", sourceName, scope, err)
	}
	r.metrics.SetLastSuccess(sourceName, scope, r.cfg.Now())
	return nil
}

// commitCursor persists value as the cursor of (source, scope). An empty value, and every call in
// offline mode (Config.Offline), is a no-op.
func (r *Runner) commitCursor(ctx context.Context, sourceName, scope, value string) error {
	if value == "" || r.cfg.Offline {
		return nil
	}
	now := r.cfg.Now()
	if err := r.state.SaveCursor(ctx, state.Cursor{
		Source:        sourceName,
		Scope:         scope,
		CursorValue:   value,
		LastSuccessAt: &now,
	}); err != nil {
		return fmt.Errorf("save cursor (%s/%s): %w", sourceName, scope, err)
	}
	r.metrics.SetLastSuccess(sourceName, scope, now)
	return nil
}
