package postgres

import (
	"context"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

// PoolStat is a point-in-time snapshot of one connection pool's usage, keyed
// by the name it was registered under. Packet "independent pools + resource
// tracker" (2026-11-11, Money 12): the 01:59 UTC outage showed one stuck
// transaction can exhaust indexd's entire (single, 4-connection) pool and
// starve every other subsystem. This is the minimal reporting half of the
// fix -- see Store.pool/fundingPool for the isolation half.
type PoolStat struct {
	Name     string `json:"name"`
	Owner    string `json:"owner"`
	MaxConns int32  `json:"maxConns"`
	Acquired int32  `json:"acquired"`
	Idle     int32  `json:"idle"`
}

type namedPool struct {
	name, owner string
	pool        *pgxpool.Pool
}

// poolRegistry is a minimal, read-only-from-the-outside registry of every
// Postgres connection pool indexd owns, so an operator can tell which pools
// are actually using their slots (and, after a few days of data, which ones
// are over-provisioned at MaxConns=4 and can be trimmed to 1-2). It does not
// own any pool's lifecycle -- callers still create and Close their own
// pools; the registry only reads pgxpool's own built-in Stat().
type poolRegistry struct {
	mu    sync.Mutex
	pools []namedPool
}

// register adds a pool to the registry under name/owner. Safe to call
// concurrently. Re-registering the same name replaces the earlier entry
// (e.g. tests that build a fresh Store repeatedly).
func (r *poolRegistry) register(name, owner string, pool *pgxpool.Pool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := range r.pools {
		if r.pools[i].name == name {
			r.pools[i] = namedPool{name, owner, pool}
			return
		}
	}
	r.pools = append(r.pools, namedPool{name, owner, pool})
}

// stats returns a snapshot of every registered pool, in registration order.
func (r *poolRegistry) stats() []PoolStat {
	r.mu.Lock()
	pools := make([]namedPool, len(r.pools))
	copy(pools, r.pools)
	r.mu.Unlock()

	out := make([]PoolStat, 0, len(pools))
	for _, np := range pools {
		st := np.pool.Stat()
		out = append(out, PoolStat{
			Name:     np.name,
			Owner:    np.owner,
			MaxConns: st.MaxConns(),
			Acquired: st.AcquiredConns(),
			Idle:     st.IdleConns(),
		})
	}
	return out
}

// logEach emits one log line per registered pool. Called periodically by
// startLogging and on demand (e.g. by an admin handler).
func (r *poolRegistry) logEach(log *zap.Logger) {
	for _, s := range r.stats() {
		log.Info("pool stats",
			zap.String("pool", s.Name),
			zap.String("owner", s.Owner),
			zap.Int32("maxConns", s.MaxConns),
			zap.Int32("acquired", s.Acquired),
			zap.Int32("idle", s.Idle),
		)
	}
}

// startLogging logs every registered pool's stats once immediately, then
// every interval, until ctx is cancelled or the returned stop func is
// called (whichever first). Starting it twice runs two independent tickers.
func (r *poolRegistry) startLogging(ctx context.Context, interval time.Duration, log *zap.Logger) (stop func()) {
	ctx, cancel := context.WithCancel(ctx)
	go func() {
		r.logEach(log)
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				r.logEach(log)
			}
		}
	}()
	return cancel
}
