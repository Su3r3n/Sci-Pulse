package state

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Locker takes an exclusive per-source lock for the duration of one batch of work.
// TryLock makes a single attempt: ok is false when another holder has the lock.
// The returned unlock must be called exactly once when ok is true.
type Locker interface {
	TryLock(ctx context.Context, source string) (unlock func(), ok bool, err error)
}

// PostgresLocker implements Locker with session-level advisory locks.
//
// The lock belongs to the connection it was taken on, not to the pool: the connection is held
// from TryLock until unlock, and unlock releases the lock on that same connection before returning it.
// A locker should therefore get its own pool (see NewLockPool), so that held locks cannot starve the
// pool that serves cursor and budget queries.
type PostgresLocker struct {
	pool *pgxpool.Pool
}

// NewPostgresLocker creates a PostgresLocker on pool.
func NewPostgresLocker(pool *pgxpool.Pool) *PostgresLocker {
	return &PostgresLocker{pool: pool}
}

// NewLockPool opens a pool dedicated to advisory locks. Each source holds at most one lock at a time,
// so maxConns must be at least the number of sources; otherwise a batch waits for a connection that
// another batch holds.
func NewLockPool(ctx context.Context, dsn string, maxConns int32) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("lock pool config: %w", err)
	}
	if maxConns < 1 {
		maxConns = 1
	}
	cfg.MaxConns = maxConns
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("lock pool: %w", err)
	}
	return pool, nil
}

const lockKeySQL = `hashtext('harvester:' || $1)`

// TryLock runs pg_try_advisory_lock(hashtext('harvester:'||source)) on a connection from the pool.
func (l *PostgresLocker) TryLock(ctx context.Context, source string) (func(), bool, error) {
	conn, err := l.pool.Acquire(ctx)
	if err != nil {
		return nil, false, fmt.Errorf("lock %s: acquire connection: %w", source, err)
	}

	var ok bool
	if err := conn.QueryRow(ctx, "SELECT pg_try_advisory_lock("+lockKeySQL+")", source).Scan(&ok); err != nil {
		conn.Release()
		return nil, false, fmt.Errorf("lock %s: pg_try_advisory_lock: %w", source, err)
	}
	if !ok {
		conn.Release()
		return nil, false, nil
	}

	var once sync.Once
	unlock := func() {
		once.Do(func() {
			// Detached from the caller's context: the lock must be released even when the run is cancelled.
			uctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			var released bool
			err := conn.QueryRow(uctx, "SELECT pg_advisory_unlock("+lockKeySQL+")", source).Scan(&released)
			if err != nil || !released {
				// The lock state of this session is unknown (broken connection, or the lock was not ours):
				// close it so the server drops the session and any lock it holds.
				_ = conn.Conn().Close(uctx)
			}
			conn.Release()
		})
	}
	return unlock, true, nil
}

// MemoryLocker is an in-process Locker. It is used by offline runs without a state database and by tests.
type MemoryLocker struct {
	mu   sync.Mutex
	held map[string]bool
}

// NewMemoryLocker creates an empty MemoryLocker.
func NewMemoryLocker() *MemoryLocker {
	return &MemoryLocker{held: make(map[string]bool)}
}

// TryLock takes the in-process lock for source if it is free.
func (m *MemoryLocker) TryLock(ctx context.Context, source string) (func(), bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.held[source] {
		return nil, false, nil
	}
	m.held[source] = true
	var once sync.Once
	return func() {
		once.Do(func() {
			m.mu.Lock()
			defer m.mu.Unlock()
			delete(m.held, source)
		})
	}, true, nil
}
