package accounts

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	proto "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/coreutils/threadgroup"
	"go.sia.tech/indexd/hosts"
	"go.uber.org/zap"
)

const (
	// AccountFundBatch is the number of host accounts we will fund in one
	// batch. It is equivalent to the max batch size used in replenish RPC.
	AccountFundBatch = proto.MaxAccountBatchSize
	// ReadyHostThreshold is the number of successfully funded host accounts
	// required before an account is considered ready for use.
	ReadyHostThreshold = 30
	// AccountFundInterval is how often we will fund host accounts.
	AccountFundInterval = 5 * time.Minute
	// AccountActivityThreshold is the threshold for determining whether an
	// account has been active recently for the purposes of contract funding.
	// An account is considered active if it has been used within the threshold
	// period. We multiply the funding per contract by the number of active
	// accounts.
	//
	// KNOWN RECURRING TRAP -- WRVM (TesseraStorage's own internal canary/census
	// walker, cmd/wrvm, currently indexd account 248 -- previously account 3,
	// same bug) writes/reads sectors directly over RHP4 and deliberately never
	// calls indexd's app API ("no picker, no GET /hosts" per cmd/wrvm's own doc
	// comment). last_used is bumped only by HasAccount() on a signed-URL
	// request (persist/postgres/accounts.go), so WRVM's last_used goes stale
	// every ~7 days no matter how much real storage activity it generates, and
	// this threshold then silently excludes it from the funding query. Hit and
	// manually fixed twice (REPORT-wrvm-expand-account-hosts-2026-10-28.md,
	// REPORT-wrvm-account-248-funding-stall-2026-11-25.txt) with the same
	// root cause both times; no durable code fix has landed yet. If you are
	// building fundingd's eligibility query, it will inherit this exact gate --
	// check WRVM's account is still being refreshed by SOME mechanism before
	// assuming "stale last_used" means "really inactive."
	AccountActivityThreshold = 24 * 7 * time.Hour
	// PoolFundInterval is how often we will fund host pools.
	PoolFundInterval = 5 * time.Minute
)

type (
	// Store defines an interface to fetch accounts that need to be funded and
	// update them after funding.
	Store interface {
		HostAccountsForFunding(hk types.PublicKey, quotaName string, threshold time.Time, limit int, excludeKeys []types.PublicKey) ([]HostAccount, error)
		HostPoolsForFunding(hk types.PublicKey, quotaName string, threshold time.Time, limit int) ([]HostPool, error)
		InsertPoolAttachments(hk types.PublicKey, attachments []PendingAttachment) error
		PendingPoolAttachments(hk types.PublicKey, limit int) ([]PendingAttachment, error)
		SharingPoolAttachments(hk types.PublicKey, limit int) ([]PendingAttachment, error)
		MarkSharingPoolsAttached(hk types.PublicKey, attachments []PendingAttachment) error
		PoolFundingInfo(threshold time.Time) ([]QuotaFundInfo, error)
		UpdateHostAccounts(accounts []HostAccount) error
		UpdateHostPools(pools []HostPool) error

		ValidAppConnectKey(string) error
		AppAuthorization(connectKey string, appID types.Hash256) (userSecret types.Hash256, reconnecting bool, err error)
		RegisterAppKey(string, types.PublicKey, AppMeta) error
		AddAppConnectKey(AppConnectKeyRequest) (ConnectKey, error)
		UpdateAppConnectKey(AppConnectKeyRequest) (ConnectKey, error)
		DeleteAppConnectKey(string) error
		AppConnectKey(key string) (ConnectKey, error)
		AppConnectKeys(offset, limit int) ([]ConnectKey, error)
		AddPreAuthorizedKey(PreAuthorizedKeyRequest) (PreAuthorizedKey, error)
		DeletePreAuthorizedKey(types.PublicKey) error
		PreAuthorizedKey(types.PublicKey) (PreAuthorizedKey, error)
		PreAuthorizedKeys(offset, limit int) ([]PreAuthorizedKey, error)
		ConsumePreAuthorizedKey(types.PublicKey, types.Hash256) (connectKey string, userSecret types.Hash256, reconnecting bool, err error)
		PruneExpiredPreAuthorizedKeys(time.Time) error

		PutQuota(key string, req PutQuotaRequest) error
		DeleteQuota(key string) error
		Quota(key string) (Quota, error)
		Quotas(offset, limit int) ([]Quota, error)

		PruneAccounts(limit int) error
		AccountFundingInfo(threshold time.Time) ([]QuotaFundInfo, error)
		Account(types.PublicKey) (Account, error)
		Accounts(offset, limit int, opts ...QueryAccountsOpt) ([]Account, error)
		HasAccount(types.PublicKey) (bool, error)
		DeleteAccount(acc proto.Account) error
		UpdateAccount(types.PublicKey, UpdateAccountRequest) error
		SetFundingPaused(types.PublicKey, bool) error
		AddAccountFundingBudget(ctx context.Context, pk types.PublicKey, creditID int64, deltaUSD float64) (FundingBudget, error)
		AddAccountFundingSpend(ctx context.Context, pk types.PublicKey, usd float64) error
		ReserveAccountFunding(ctx context.Context, pk types.PublicKey, maxUSD float64) (float64, error)
		SettleAccountFundingReservation(ctx context.Context, pk types.PublicKey, reservedUSD, actualUSD float64) error
		RecordAccountDeposits(ctx context.Context, hk types.PublicKey, deposits map[types.PublicKey]types.Currency) error
		SetAccountFundingHeadroom(ctx context.Context, pk types.PublicKey, headroomUSD float64) (FundingBudget, error)
		AddPoolFundingSpend(ctx context.Context, poolKey types.PublicKey, usd float64) error
		// TESSERA FORK (2026-11-09) -- Sonnet packet "per-account fundable
		// hosts (geo funding)". AddFundableHosts persists the seed set of
		// candidate hosts for an account (closest live offer_n at first
		// real deposit). The caller (dataplane/hostfilter, a separate Go
		// module that owns the geo/offer_n logic) computes the host list;
		// indexd only ever stores and gates on it, never computes it.
		AddFundableHosts(ctx context.Context, pk types.PublicKey, hostKeys []types.PublicKey, source string) error

		// TESSERA FORK (2026-11-25) -- Sonnet packet "WRVM-pattern
		// last_used / fundable durable fix". See the matching doc on
		// contracts.AccountManager.TouchAccountsLastUsed (contracts/
		// manager.go) for the full rationale.
		TouchAccountsLastUsed(ctx context.Context, pks []types.PublicKey) error

		// TESSERA FORK (2026-11-09) -- Sonnet packet "deprecate balance-capped
		// headroom". FundableSetSize returns the number of distinct hosts in
		// pk's effective fundable set (seed UNION holding) -- the basis for
		// the flat, non-balance-derived safety ceiling that replaces the
		// Money-10 reservation as the only remaining bound on funding.
		FundableSetSize(ctx context.Context, pk types.PublicKey) (int, error)
		// FundableSetOverCeiling reads the cheap, indexed ceiling flag
		// instead of recomputing FundableSetSize. Packet "fundable-set
		// ceiling is a CPU storm" (2026-11-10).
		FundableSetOverCeiling(ctx context.Context, pk types.PublicKey) (bool, error)

		AccountStats() (AccountStats, error)
		AppStats(offset, limit int) ([]AppStats, error)
		ConnectKeyStats() (ConnectKeyStats, error)
	}

	// AccountManager manages accounts.
	AccountManager struct {
		pruneAccountsInterval time.Duration

		store Store

		tg  *threadgroup.ThreadGroup
		log *zap.Logger

		serviceAccountsMu sync.Mutex
		serviceAccounts   map[proto.Account]map[types.PublicKey]types.Currency
	}
)

// An Option is a functional option for the AccountManager.
type Option func(*AccountManager)

// WithLogger sets the logger for the AccountManager.
func WithLogger(l *zap.Logger) Option {
	return func(m *AccountManager) {
		m.log = l
	}
}

// WithPruneAccountsInterval sets the interval for pruning accounts and expired
// pre-authorized keys.
func WithPruneAccountsInterval(interval time.Duration) Option {
	return func(m *AccountManager) {
		m.pruneAccountsInterval = interval
	}
}

// Close closes the AccountManager.
func (m *AccountManager) Close() error {
	m.tg.Stop()
	return nil
}

// HasAccount reports whether the account exists. As a side effect, when the
// account exists its last_used timestamp is bumped to NOW().
func (m *AccountManager) HasAccount(ctx context.Context, pk types.PublicKey) (bool, error) {
	return m.store.HasAccount(pk)
}

// Account returns the account for the given public key.
func (m *AccountManager) Account(ctx context.Context, pk types.PublicKey) (Account, error) {
	return m.store.Account(pk)
}

// Accounts returns a list of accounts.
func (m *AccountManager) Accounts(ctx context.Context, offset, limit int, opts ...QueryAccountsOpt) ([]Account, error) {
	return m.store.Accounts(offset, limit, opts...)
}

// UpdateAccount updates the given account.
func (m *AccountManager) UpdateAccount(ctx context.Context, ak types.PublicKey, updates UpdateAccountRequest) error {
	return m.store.UpdateAccount(ak, updates)
}

// SetFundingPaused pauses or unpauses funding for the given account (Sonnet
// packet "standing-gate slice 2 (funder pause)", 2026-09-10). Reversible,
// no data-loss side effects -- distinct from DeleteAccount.
func (m *AccountManager) SetFundingPaused(ctx context.Context, ak types.PublicKey, paused bool) error {
	return m.store.SetFundingPaused(ak, paused)
}

// AddAccountFundingBudget atomically credits deltaUSD to the given account's
// funding budget (P3a). The credit is idempotent per globally unique creditID:
// replaying it is a no-op returning the current state, while reusing a credit
// applied to a different account returns ErrCreditIDReused.
func (m *AccountManager) AddAccountFundingBudget(ctx context.Context, ak types.PublicKey, creditID int64, deltaUSD float64) (FundingBudget, error) {
	return m.store.AddAccountFundingBudget(ctx, ak, creditID, deltaUSD)
}

// AddAccountFundingSpend atomically adds the USD value of a replenishment to
// the given account's funding spend (P3a).
func (m *AccountManager) AddAccountFundingSpend(ctx context.Context, ak types.PublicKey, usd float64) error {
	return m.store.AddAccountFundingSpend(ctx, ak, usd)
}

// ReserveAccountFunding atomically reserves up to maxUSD of the account's
// remaining funding budget before a deposit (Money-10 balance-capped prepay).
// It returns the reserved amount, which is 0 when nothing is left.
func (m *AccountManager) ReserveAccountFunding(ctx context.Context, ak types.PublicKey, maxUSD float64) (float64, error) {
	return m.store.ReserveAccountFunding(ctx, ak, maxUSD)
}

// SettleAccountFundingReservation replaces a reservation made by
// ReserveAccountFunding with the USD value actually deposited.
func (m *AccountManager) SettleAccountFundingReservation(ctx context.Context, ak types.PublicKey, reservedUSD, actualUSD float64) error {
	return m.store.SettleAccountFundingReservation(ctx, ak, reservedUSD, actualUSD)
}

// RecordAccountDeposits adds the hastings deposited into each account on the
// given host to the cumulative per-(account, host) deposit ledger.
func (m *AccountManager) RecordAccountDeposits(ctx context.Context, hk types.PublicKey, deposits map[types.PublicKey]types.Currency) error {
	return m.store.RecordAccountDeposits(ctx, hk, deposits)
}

// SetAccountFundingHeadroom sets an enforced account's funding budget to its
// current spend plus headroomUSD, so at most headroomUSD more is deposited
// into its host accounts until the next call (Money-10 balance-capped
// prepay). Unenforced accounts return ErrFundingNotEnforced.
func (m *AccountManager) SetAccountFundingHeadroom(ctx context.Context, ak types.PublicKey, headroomUSD float64) (FundingBudget, error) {
	return m.store.SetAccountFundingHeadroom(ctx, ak, headroomUSD)
}

// AddPoolFundingSpend attributes the USD value of a pool replenishment to the
// fundable budget-enforced account(s) on the pool's connect key (P3a).
func (m *AccountManager) AddPoolFundingSpend(ctx context.Context, poolKey types.PublicKey, usd float64) error {
	return m.store.AddPoolFundingSpend(ctx, poolKey, usd)
}

// AddFundableHosts records hostKeys as members of ak's seeded fundable-host
// set (source, e.g. "seed"). It is additive and idempotent: hosts already
// present (from this or an earlier call, or already a holding host) are
// left untouched. See persist/postgres/funding.go for how this set is
// combined with an account's holding hosts at funding time.
func (m *AccountManager) AddFundableHosts(ctx context.Context, ak types.PublicKey, hostKeys []types.PublicKey, source string) error {
	return m.store.AddFundableHosts(ctx, ak, hostKeys, source)
}

// TouchAccountsLastUsed bumps accounts.last_used for every given account key.
// See contracts.AccountManager.TouchAccountsLastUsed (contracts/manager.go)
// for the full rationale -- called only after a successful fund.
func (m *AccountManager) TouchAccountsLastUsed(ctx context.Context, pks []types.PublicKey) error {
	return m.store.TouchAccountsLastUsed(ctx, pks)
}

// FundableSetSize returns the number of distinct hosts in ak's effective
// fundable set (seed UNION holding).
func (m *AccountManager) FundableSetSize(ctx context.Context, ak types.PublicKey) (int, error) {
	return m.store.FundableSetSize(ctx, ak)
}

// FundableSetOverCeiling reads the cheap, indexed ceiling flag instead of
// recomputing FundableSetSize. Packet "fundable-set ceiling is a CPU storm"
// (2026-11-10).
func (m *AccountManager) FundableSetOverCeiling(ctx context.Context, ak types.PublicKey) (bool, error) {
	return m.store.FundableSetOverCeiling(ctx, ak)
}

// DeleteAccount soft deletes the account with the given public key.
// Objects/slabs/sectors associated with the account will be cleaned up by the
// account manager.
func (m *AccountManager) DeleteAccount(ctx context.Context, acc proto.Account) error {
	return m.store.DeleteAccount(acc)
}

// AccountsForFunding returns accounts that need funding for a given host,
// filtered by quota name. excludeKeys is used by PlanAccounts to page
// through more than one batch within a single planning pass -- accounts
// already collected on an earlier page of the SAME pass are excluded even
// though their account_hosts bookkeeping hasn't been written yet (planning
// defers that write until the execute-by-host phase). Pass nil/empty when
// not paging past the first batch.
func (m *AccountManager) AccountsForFunding(hk types.PublicKey, quotaName string, threshold time.Time, limit int, excludeKeys []types.PublicKey) ([]HostAccount, error) {
	return m.store.HostAccountsForFunding(hk, quotaName, threshold, limit, excludeKeys)
}

// AccountFundingInfo returns funding info grouped by quota.
func (m *AccountManager) AccountFundingInfo(threshold time.Time) ([]QuotaFundInfo, error) {
	return m.store.AccountFundingInfo(threshold)
}

// InsertPoolAttachments records that the given attachments have been made.
func (m *AccountManager) InsertPoolAttachments(hk types.PublicKey, attachments []PendingAttachment) error {
	return m.store.InsertPoolAttachments(hk, attachments)
}

// PendingPoolAttachments returns pool attachments that still need to be made.
func (m *AccountManager) PendingPoolAttachments(hk types.PublicKey, limit int) ([]PendingAttachment, error) {
	return m.store.PendingPoolAttachments(hk, limit)
}

// SharingPoolAttachments returns derived sharing account attachments that still
// need to be made.
func (m *AccountManager) SharingPoolAttachments(hk types.PublicKey, limit int) ([]PendingAttachment, error) {
	return m.store.SharingPoolAttachments(hk, limit)
}

// MarkSharingPoolsAttached records that the given pools' sharing accounts have
// been attached on the host.
func (m *AccountManager) MarkSharingPoolsAttached(hk types.PublicKey, attachments []PendingAttachment) error {
	return m.store.MarkSharingPoolsAttached(hk, attachments)
}

// PoolFundingInfo returns funding info grouped by quota for pools.
func (m *AccountManager) PoolFundingInfo(threshold time.Time) ([]QuotaFundInfo, error) {
	return m.store.PoolFundingInfo(threshold)
}

// PoolsForFunding returns pools that need funding for the given host. Only
// pools with at least one active account after the threshold are included.
func (m *AccountManager) PoolsForFunding(hk types.PublicKey, quotaName string, threshold time.Time, limit int) ([]HostPool, error) {
	return m.store.HostPoolsForFunding(hk, quotaName, threshold, limit)
}

// UpdateHostAccounts updates the given host accounts.
func (m *AccountManager) UpdateHostAccounts(accounts []HostAccount) error {
	return m.store.UpdateHostAccounts(accounts)
}

// UpdateHostPools updates the given host pools.
func (m *AccountManager) UpdateHostPools(pools []HostPool) error {
	return m.store.UpdateHostPools(pools)
}

// ServiceAccounts returns all registered service accounts for a given host.
func (m *AccountManager) ServiceAccounts(hk types.PublicKey) []HostAccount {
	m.serviceAccountsMu.Lock()
	defer m.serviceAccountsMu.Unlock()

	result := make([]HostAccount, 0, len(m.serviceAccounts))
	for serviceAccount := range m.serviceAccounts {
		result = append(result, HostAccount{
			AccountKey: serviceAccount,
			HostKey:    hk,
		})
	}
	return result
}

// UpdateFundedAccounts marks in-place the first `n` accounts as having a
// successful funding and applies the exponential backoff penalty to the
// accounts after the first `n`.
func UpdateFundedAccounts(accounts []HostAccount, n int, maxBackoff time.Duration) {
	if n > len(accounts) {
		panic("illegal number of funded accounts") // developer error
	}
	for i := range n {
		accounts[i].ConsecutiveFailedFunds = 0
		accounts[i].NextFund = time.Now().Add(AccountFundInterval)
	}
	for i := n; i < len(accounts); i++ {
		accounts[i].ConsecutiveFailedFunds++
		accounts[i].NextFund = time.Now().Add(min(time.Duration(math.Pow(2, float64(accounts[i].ConsecutiveFailedFunds)))*time.Minute, maxBackoff))
	}
}

// UpdateFundedPools marks in-place the first `n` pools as having a
// successful funding and applies the exponential backoff penalty to the
// pools after the first `n`.
func UpdateFundedPools(pools []HostPool, n int, maxBackoff time.Duration) {
	if n > len(pools) {
		panic("illegal number of funded pools") // developer error
	}
	for i := range n {
		pools[i].ConsecutiveFailedFunds = 0
		pools[i].NextFund = time.Now().Add(PoolFundInterval)
	}
	for i := n; i < len(pools); i++ {
		pools[i].ConsecutiveFailedFunds++
		pools[i].NextFund = time.Now().Add(min(time.Duration(math.Pow(2, float64(pools[i].ConsecutiveFailedFunds)))*time.Minute, maxBackoff))
	}
}

// HostFundTarget calculates the fund target for the given host. We fund
// accounts to cover the given amount of both read and write usage.
//
// TESSERA FORK (2026-11-19) -- Sonnet packet "indexd cherry-picks": ported
// upstream commit 85994027 ("Remove division in HostFundTarget"). The old
// Div64(2) on each term under-funded by ~2x -- the target must cover the
// FULL cost of both the read and write sectors, not half of each. Only
// service accounts (serviceAccountFundTargetBytes, contracts/funding.go)
// call HostFundTarget/HostReadFundTarget today; the customer-account/pool
// path was already replaced by the flat $0.01/bag prefund
// (customerHostFundTarget) and never calls these two functions, so this
// fix is isolated to service-account funding by construction, not just by
// intent.
func HostFundTarget(host hosts.Host, fundTargetBytes uint64) types.Currency {
	if fundTargetBytes == 0 {
		return types.ZeroCurrency
	}
	sectors := (fundTargetBytes + proto.SectorSize - 1) / proto.SectorSize // ceil div for at least 1 sector if fundTargetBytes > 0
	u1 := host.Settings.Prices.RPCWriteSectorCost(proto.SectorSize).RenterCost().Mul64(sectors)
	u2 := host.Settings.Prices.RPCReadSectorCost(proto.SectorSize).RenterCost().Mul64(sectors)
	return u1.Add(u2)
}

// HostReadFundTarget calculates the fund target for accounts that have no
// remaining storage. Since these accounts can only download, we only fund
// the read portion of HostFundTarget.
func HostReadFundTarget(host hosts.Host, fundTargetBytes uint64) types.Currency {
	if fundTargetBytes == 0 {
		return types.ZeroCurrency
	}
	sectors := (fundTargetBytes + proto.SectorSize - 1) / proto.SectorSize
	return host.Settings.Prices.RPCReadSectorCost(proto.SectorSize).RenterCost().Mul64(sectors)
}

// NewManager creates a new AccountManager.
func NewManager(store Store, opts ...Option) (*AccountManager, error) {
	m := &AccountManager{
		pruneAccountsInterval: 10 * time.Minute,
		serviceAccounts:       make(map[proto.Account]map[types.PublicKey]types.Currency),
		store:                 store,
		tg:                    threadgroup.New(),
		log:                   zap.NewNop(),
	}
	for _, opt := range opts {
		opt(m)
	}

	ctx, cancel, err := m.tg.AddContext(context.Background())
	if err != nil {
		return nil, err
	}

	go func() {
		defer cancel()
		m.maintenanceLoop(ctx)
	}()

	return m, nil
}

// maintenanceLoop performs background account-management tasks.
func (m *AccountManager) maintenanceLoop(ctx context.Context) {
	maintenanceTicker := time.NewTicker(m.pruneAccountsInterval)
	defer maintenanceTicker.Stop()

	for {
		select {
		case <-maintenanceTicker.C:
		case <-ctx.Done():
			return
		}
		if err := m.performPruneAccounts(); err != nil && !(errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
			m.log.Error("maintenance failed", zap.String("task", "prune accounts"), zap.Error(err))
		}
		if err := m.store.PruneExpiredPreAuthorizedKeys(time.Now()); err != nil && !(errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
			m.log.Error("maintenance failed", zap.String("task", "prune expired pre-authorized keys"), zap.Error(err))
		}
	}
}

func (m *AccountManager) performPruneAccounts() error {
	start := time.Now()
	log := m.log.Named("prune")
	log.Debug("starting account pruning")

	const objectBatchSize = 100
	for {
		if err := m.store.PruneAccounts(objectBatchSize); errors.Is(err, ErrNotFound) {
			break
		} else if err != nil {
			return fmt.Errorf("failed to prune accounts: %w", err)
		}
	}

	log.Debug("finished pruning accounts", zap.Duration("elapsed", time.Since(start)))
	return nil
}
