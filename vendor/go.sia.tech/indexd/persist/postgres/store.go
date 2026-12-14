package postgres

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.sia.tech/indexd/contracts"
	"go.sia.tech/indexd/hosts"
	"go.uber.org/zap"
	"lukechampine.com/frand"
)

const (
	factor           = 1.8              // factor ^ retryAttempts = backoff time in milliseconds
	maxBackoff       = 15 * time.Second // max backoff time
	maxRetryAttempts = 30               // max number of retry attempts

	// deadlessTxnCeiling bounds a deadline-less funding transaction
	// (AddAccountFundingSpend/AddPoolFundingSpend/RecordAccountDeposits) when
	// the caller's own context carries no deadline of its own. Packet
	// "funding-ctx-deadline" (2026-11-11) added this for the funding pool.
	// (The pin pool's own copy of this mechanism, added by "pin-path
	// deadline" and "independent pools + resource tracker", 2026-11-11, was
	// reverted by packet "pin-pool-revert", 2026-11-13: PinSlabs/UnpinSlab
	// are back on the shared pool via the ordinary transaction() helper, with
	// no dedicated ceiling -- the client-side 45s pin timeout shipped in
	// tessera-cli v1.17.1 is the protection against silent hangs now.)
	deadlessTxnCeiling = 45 * time.Second
)

type (
	// ConnectionInfo contains the information needed to connect to a PostgreSQL
	// database.
	ConnectionInfo struct {
		Host        string `json:"host" yaml:"host"`
		Port        int    `json:"port" yaml:"port"`
		User        string `json:"user" yaml:"user"`
		Password    string `json:"password" yaml:"password"`
		Database    string `json:"database" yaml:"database"`
		SSLMode     string `json:"sslmode" yaml:"sslmode"`
		SSLRootCert string `json:"sslrootcert" yaml:"sslrootcert"`
	}

	// A Store is a persistent store that uses a SQL database as its backend.
	Store struct {
		// Packet "independent pools + resource tracker" (2026-11-11, Money
		// 12): the 01:59 UTC outage showed one stuck transaction on indexd's
		// single, 4-connection pool starves every subsystem at once (apps
		// auth included, since it shares the same pool). pool/fundingPool/
		// repairPinPool are three separate pools against the SAME database:
		// a hung transaction on one can no longer take down the others.
		// pool is used by every method that isn't explicitly routed
		// elsewhere (transaction()'s default) -- most of Store's surface is
		// general account/host/contract bookkeeping, not funding or
		// repair/pin, so this keeps the change reviewable without touching
		// every query's call site.
		//
		// Packet "pin-pool-revert" (2026-11-13) had put PinSlabs/UnpinSlab
		// back on the shared api pool after an earlier dedicated pin pool +
		// ctx-deadline ceiling proved too complex; tessera-cli v1.17.1's
		// client-side 45s pin timeout was the protection in the meantime.
		// Packet "configurable pools + separate repair/pin pool"
		// (2026-11-20) re-separates PinSlabs/UnpinSlab plus the repair/
		// migration write path onto repairPinPool -- a plain extra pool via
		// repairPinTransaction(), with NO new ctx-deadline ceiling (that
		// was the part that made the earlier attempt complex to revert),
		// so pin/repair traffic stops contending with general API traffic
		// for the same 4 connections without reintroducing that complexity.
		pool          *pgxpool.Pool // the "api" pool: HTTP-handler bookkeeping (auth, host list, account lookups, etc.) -- everything not explicitly routed to fundingPool or repairPinPool
		fundingPool   *pgxpool.Pool // funding accounting + Fund* paths only (persist/postgres/funding.go, AddAccountFundingSpend, AddPoolFundingSpend, RecordAccountDeposits)
		repairPinPool *pgxpool.Pool // PinSlabs, UnpinSlab, and the repair/migration write path only: MarkSlabRepaired, RecordSlabMigrated, MigrateSector, RefreshFundableSetCeilingFlagForSlab, UnhealthySlabs
		// advisoryLockPool: TryAdvisoryLockContract only. A session-level
		// advisory lock holds its connection for as long as the lock is
		// held -- which, for form.go/renew.go/pinning.go/pruning.go, spans
		// that whole function's other store calls, not just the lock
		// moment. If it shared the api/funding/repairPin pools, holding
		// one of their already-small conn counts for that whole duration
		// would starve that same function's own other queries against the
		// same pool (confirmed: deadlocked TestContractPruning in
		// development before this pool was split out). Dedicated and
		// small -- these are infrequent, serialized-by-nature operations
		// (one lock per contract at a time), not a high-throughput path.
		advisoryLockPool *pgxpool.Pool
		pools            *poolRegistry
		log              *zap.Logger

		scUSDRateMu       sync.RWMutex
		scUSDRateProvider func() (float64, bool)
	}
)

// String returns a connection string for the given ConnectionInfo.
func (ci ConnectionInfo) String() string {
	params := []string{
		fmt.Sprintf("host='%s'", ci.Host),
		fmt.Sprintf("port='%d'", ci.Port),
		fmt.Sprintf("user='%s'", ci.User),
		fmt.Sprintf("password='%s'", ci.Password),
		fmt.Sprintf("dbname='%s'", ci.Database),
		fmt.Sprintf("sslmode='%s'", ci.SSLMode),
	}
	if ci.SSLRootCert != "" {
		params = append(params, fmt.Sprintf("sslrootcert='%s'", ci.SSLRootCert))
	}
	return strings.Join(params, " ")
}

// transaction executes a function within a database transaction on the api
// pool. If the function returns an error, the transaction is rolled back.
// Otherwise, the transaction is committed. If the transaction fails due to a
// serialization or deadlock error, it is retried up to maxRetryAttempts
// times before returning.
func (s *Store) transaction(fn func(context.Context, *txn) error) error {
	return s.transactionOn(context.Background(), s.pool, "api", fn)
}

// fundingTransaction is transaction, but on the dedicated funding pool, and
// -- unlike transaction -- honors the caller's own context (packet
// "funding-ctx-deadline", 2026-11-11: AddAccountFundingSpend/
// AddPoolFundingSpend/RecordAccountDeposits already accepted a ctx but
// shadowed it with context.Background() here, so caller cancellation/
// deadlines never reached the funding transaction). If ctx has no deadline
// of its own, deadlessTxnCeiling (45s) is applied so the transaction is
// never truly unbounded. Packet "independent pools + resource tracker"
// (2026-11-11): only funding accounting and Fund* paths may call this --
// see the Store struct's pool field comments for exactly which methods
// that is.
func (s *Store) fundingTransaction(ctx context.Context, fn func(context.Context, *txn) error) error {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, deadlessTxnCeiling)
		defer cancel()
	}
	return s.transactionOn(ctx, s.fundingPool, "funding", fn)
}

// repairPinTransaction is transaction, but on the dedicated repair/pin pool.
// Packet "configurable pools + separate repair/pin pool" (2026-11-20): only
// PinSlabs, UnpinSlab, and the repair/migration write path (MarkSlabRepaired,
// RecordSlabMigrated, MigrateSector, RefreshFundableSetCeilingFlagForSlab,
// UnhealthySlabs) may call this -- see the Store struct's repairPinPool
// field comment for exactly which methods that is. Deliberately does NOT
// honor the caller's context the way fundingTransaction does (no
// deadlessTxnCeiling here, matching the ordinary transaction() helper):
// packet "pin-pool-revert" (2026-11-13) reverted an earlier version of this
// pool specifically because its ctx-deadline ceiling made the change hard
// to revert. This pass is pool isolation only, same behavior as the
// previous shared-api-pool code path otherwise, protected the same way
// (tessera-cli v1.17.1's client-side 45s pin timeout for the pin side).
func (s *Store) repairPinTransaction(fn func(context.Context, *txn) error) error {
	return s.transactionOn(context.Background(), s.repairPinPool, "repair-pin", fn)
}

func (s *Store) transactionOn(ctx context.Context, pool *pgxpool.Pool, poolName string, fn func(context.Context, *txn) error) error {
	var err error
	txnID := hex.EncodeToString(frand.Bytes(4))
	log := s.log.Named("transaction").With(zap.String("id", txnID), zap.String("pool", poolName))
	start := time.Now()
	attempt := 1
	for ; attempt <= maxRetryAttempts; attempt++ {
		attemptStart := time.Now()
		log := log.With(zap.Int("attempt", attempt))
		err = s.doTransaction(ctx, pool, log, fn)
		if err == nil {
			// no error, break out of the loop
			return nil
		}

		// return immediately if ctx is already done -- retrying a
		// cancelled/expired context can never succeed and would just burn
		// the remaining retry budget on guaranteed failures.
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}

		// return immediately if the error is not retryable
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) {
			if !(pgErr.Code == "40001" || // serialization_failure
				pgErr.Code == "40P01" || // deadlock_detected
				pgErr.Code == "55P03") { // lock_not_available
				return err
			}
		} else {
			return err // we never want to retry non-pg errors, as they may be context cancellations or other unexpected errors
		}

		// exponential backoff
		sleep := min(time.Duration(math.Pow(factor, float64(attempt)))*time.Millisecond, maxBackoff)
		log.Debug("retryable database error", zap.Duration("elapsed", time.Since(attemptStart)), zap.Duration("totalElapsed", time.Since(start)), zap.Duration("retry", sleep), zap.Error(err))
		time.Sleep(sleep + time.Duration(rand.Int63n(int64(sleep/2))))
	}
	return fmt.Errorf("transaction failed (attempt %d): %w", attempt, err)
}

// doTransaction is a helper function to execute a function within a transaction.
// If fn returns an error, the transaction is rolled back. Otherwise, the
// transaction is committed.
func (s *Store) doTransaction(ctx context.Context, pool *pgxpool.Pool, log *zap.Logger, fn func(context.Context, *txn) error) error {
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}

	failed := true
	start := time.Now()
	defer func() {
		rollbackErr := tx.Rollback(ctx)
		if rollbackErr != nil && !errors.Is(rollbackErr, pgx.ErrTxClosed) {
			log.Error("failed to rollback transaction", zap.Error(rollbackErr))
		}
		if time.Since(start) > longTxnDuration {
			log.Debug("long transaction", zap.Duration("elapsed", time.Since(start)), zap.Stack("stack"), zap.Bool("failed", failed))
		}
	}()

	if err := fn(ctx, &txn{tx, log}); err != nil {
		return err
	} else if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("failed to commit transaction: %w", err)
	}

	failed = false
	return nil
}

// Close closes the underlying database connections.
func (s *Store) Close() error {
	s.pool.Close()
	s.fundingPool.Close()
	s.repairPinPool.Close()
	s.advisoryLockPool.Close()
	return nil
}

// SetSCUSDRateProvider configures the SC->USD rate provider used to convert
// hastings into USD for funding-budget accounting. A nil provider (or one
// reporting ok=false) means no fresh rate is available.
func (s *Store) SetSCUSDRateProvider(fn func() (float64, bool)) {
	s.scUSDRateMu.Lock()
	defer s.scUSDRateMu.Unlock()
	s.scUSDRateProvider = fn
}

// scUSDRate returns the current SC->USD rate and whether a fresh rate is
// available. It is safe to call concurrently with SetSCUSDRateProvider.
func (s *Store) scUSDRate() (float64, bool) {
	s.scUSDRateMu.RLock()
	defer s.scUSDRateMu.RUnlock()
	if s.scUSDRateProvider == nil {
		return 0, false
	}
	return s.scUSDRateProvider()
}

// NewStore creates a new Store instance, initializing the database if
// necessary.  The passed in context determines the lifecycle of necessary
// migrations. If the context is cancelled, the running migration will be
// interupted and an error returned.
//
// Packet "independent pools + resource tracker" (2026-11-11, Money 12):
// two separate pools are opened against the same database -- api and
// funding -- each capped at MaxConns=4 (pgx's prior default for a single
// pool on this box; unchanged total ceiling per subsystem, just no longer
// shared). See the Store struct's field comments for exactly which methods
// use which pool. (Packet "pin-pool-revert", 2026-11-13: the pin path's own
// third pool was reverted; PinSlabs/UnpinSlab are back on the api pool.)
func NewStore(ctx context.Context, ci ConnectionInfo, defaultMaintenanceSettings contracts.MaintenanceSettings, defaultUsabilitySettings hosts.UsabilitySettings, log *zap.Logger) (*Store, error) {
	if err := ensureDatabase(ctx, ci); err != nil {
		return nil, fmt.Errorf("failed to ensure database %q exists: %w", ci.Database, err)
	}

	apiMaxConns := poolMaxConnsFromEnv("TESSERA_INDEXD_API_POOL_MAX_CONNS", log)
	fundingMaxConns := poolMaxConnsFromEnv("TESSERA_INDEXD_FUNDING_POOL_MAX_CONNS", log)
	repairPinMaxConns := poolMaxConnsFromEnv("TESSERA_INDEXD_REPAIR_PIN_POOL_MAX_CONNS", log)
	advisoryLockMaxConns := poolMaxConnsFromEnv("TESSERA_INDEXD_ADVISORY_LOCK_POOL_MAX_CONNS", log)

	apiPool, err := newBoundedPool(ctx, ci, apiMaxConns)
	if err != nil {
		return nil, fmt.Errorf("failed to create api pool: %w", err)
	}
	fundingPool, err := newBoundedPool(ctx, ci, fundingMaxConns)
	if err != nil {
		apiPool.Close()
		return nil, fmt.Errorf("failed to create funding pool: %w", err)
	}
	repairPinPool, err := newBoundedPool(ctx, ci, repairPinMaxConns)
	if err != nil {
		apiPool.Close()
		fundingPool.Close()
		return nil, fmt.Errorf("failed to create repair/pin pool: %w", err)
	}
	advisoryLockPool, err := newBoundedPool(ctx, ci, advisoryLockMaxConns)
	if err != nil {
		apiPool.Close()
		fundingPool.Close()
		repairPinPool.Close()
		return nil, fmt.Errorf("failed to create advisory lock pool: %w", err)
	}
	log.Info("connected", zap.String("database", ci.Database), zap.String("host", ci.Host), zap.Int("port", ci.Port))
	log.Info("pool sizes configured",
		zap.Int32("apiMaxConns", apiMaxConns),
		zap.Int32("fundingMaxConns", fundingMaxConns),
		zap.Int32("repairPinMaxConns", repairPinMaxConns),
		zap.Int32("advisoryLockMaxConns", advisoryLockMaxConns))

	pools := &poolRegistry{}
	pools.register("api", "HTTP handlers (auth check, host list, account lookups, etc.)", apiPool)
	pools.register("funding", "funding accounting + Fund* paths", fundingPool)
	pools.register("repair-pin", "PinSlabs/UnpinSlab + repair/migration writes (MarkSlabRepaired, RecordSlabMigrated, MigrateSector, RefreshFundableSetCeilingFlagForSlab, UnhealthySlabs)", repairPinPool)
	pools.register("advisory-lock", "TryAdvisoryLockContract -- cross-process contract lock fence (form/renew/pin/prune vs fundingd)", advisoryLockPool)

	s := &Store{
		pool:             apiPool,
		fundingPool:      fundingPool,
		repairPinPool:    repairPinPool,
		advisoryLockPool: advisoryLockPool,
		pools:            pools,
		log:              log,
	}

	target := int64(len(migrations) + 1) // init.sql is the initial schema
	version := getDBVersion(ctx, apiPool)
	switch {
	case version == 0:
		if err := s.initNewDatabase(target, defaultMaintenanceSettings, defaultUsabilitySettings); err != nil {
			return nil, fmt.Errorf("failed to initialize database: %w", err)
		}
	case version < target:
		s.log.Info("database version is out of date;", zap.Int64("version", version), zap.Int64("target", target))
		if err := s.upgradeDatabase(version, target); err != nil {
			return nil, fmt.Errorf("failed to upgrade database: %w", err)
		}
	case version > target:
		return nil, fmt.Errorf("database version %v is newer than expected %v. database downgrades are not supported", version, target)
	}
	if err := assertRecordedMigrations(ctx, apiPool); err != nil {
		s.Close()
		return nil, err
	}

	return s, nil
}

// poolMaxConns is the default per-pool connection cap, used when a pool's
// env override (see poolMaxConnsFromEnv) is unset or invalid. Packet
// "independent pools + resource tracker" (2026-11-11): previously indexd had
// exactly one pool and never set this, so it silently took pgx's library
// default (max(4, runtime.NumCPU())), which happened to also be 4 on this
// box. Packet "configurable pools + separate repair/pin pool" (2026-11-20)
// made each pool's size independently overridable via environment variable
// (prefer env, for the upcoming Hetzner move) while keeping this as the
// fallback so existing deployments keep today's behavior until explicitly
// raised. Trim per-pool via the env var once Store.PoolStats()/the pool
// tracker log shows which ones do not need 4.
const poolMaxConns = 4

// poolMaxConnsFromEnv reads a pool's MaxConns from the named environment
// variable, falling back to poolMaxConns (and logging the fallback) when the
// variable is unset, empty, not a valid integer, or <= 0. Packet
// "configurable pools + separate repair/pin pool" (2026-11-20).
func poolMaxConnsFromEnv(envVar string, log *zap.Logger) int32 {
	raw := strings.TrimSpace(os.Getenv(envVar))
	if raw == "" {
		return poolMaxConns
	}
	n, err := strconv.ParseInt(raw, 10, 32)
	if err != nil || n <= 0 {
		log.Warn("invalid pool max conns env value, falling back to default",
			zap.String("env", envVar), zap.String("value", raw), zap.Int32("default", poolMaxConns))
		return poolMaxConns
	}
	return int32(n)
}

// newBoundedPool opens a pgxpool.Pool against ci with an explicit MaxConns,
// instead of pgx's library default.
func newBoundedPool(ctx context.Context, ci ConnectionInfo, maxConns int32) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(ci.String())
	if err != nil {
		return nil, fmt.Errorf("failed to parse pool config: %w", err)
	}
	cfg.MaxConns = maxConns
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("failed to create pool: %w", err)
	} else if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("failed to connect to database: %w", err)
	}
	return pool, nil
}

// PoolStats returns a snapshot of every pool Store knows about (its own
// api/funding pools, plus any registered via RegisterPool), so an
// operator can tell which pools are actually using their slots.
func (s *Store) PoolStats() []PoolStat {
	return s.pools.stats()
}

// RegisterPool adds an externally-owned pool (e.g. one of cmd/indexd/run.go's
// fleet-DB pools) to the same tracker Store's own pools report through, so
// PoolStats/StartPoolStatsLogger give one unified view. Store does not take
// ownership of pool's lifecycle -- the caller still creates and Closes it.
func (s *Store) RegisterPool(name, owner string, pool *pgxpool.Pool) {
	s.pools.register(name, owner, pool)
}

// StartPoolStatsLogger logs every known pool's stats (see PoolStats) once
// immediately and then every interval, until ctx is cancelled or the
// returned stop func is called.
func (s *Store) StartPoolStatsLogger(ctx context.Context, interval time.Duration) (stop func()) {
	return s.pools.startLogging(ctx, interval, s.log)
}

func ensureDatabase(ctx context.Context, ci ConnectionInfo) error {
	// return early if we're connecting to the default database
	if ci.Database == "postgres" {
		return nil
	}
	db := ci.Database
	ci.Database = "postgres"

	// connect to the postgres database
	pool, err := pgxpool.New(ctx, ci.String())
	if err != nil {
		return fmt.Errorf("failed to connect to postgres database: %w", err)
	}
	defer pool.Close()

	// check if the database exists
	var exists bool
	if err = pool.QueryRow(ctx, "SELECT EXISTS(SELECT FROM pg_database WHERE datname = $1)", db).Scan(&exists); err != nil {
		return fmt.Errorf("failed to check if database exists: %w", err)
	} else if exists {
		return nil
	}

	// create the database if it does not exist
	query := "CREATE DATABASE " + pgx.Identifier{db}.Sanitize()
	_, err = pool.Exec(ctx, query)
	return err
}
