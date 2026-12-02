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
type PostgresLocker struct {
	pool *pgxpool.Pool
}

// NewPostgresLocker creates a PostgresLocker on pool.
func NewPostgresLocker(pool *pgxpool.Pool) *PostgresLocker {
	return &PostgresLocker{pool: pool}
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

	unlock := func() {
		// Detached from the caller's context: the lock must be released even when the run is cancelled.
		uctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := conn.Exec(uctx, "SELECT pg_advisory_unlock("+lockKeySQL+")", source); err != nil {
			// The lock state of a broken connection is unknown: close it so the server drops the session lock.
			_ = conn.Conn().Close(uctx)
		}
		conn.Release()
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
