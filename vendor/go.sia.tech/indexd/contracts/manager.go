package contracts

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"go.sia.tech/core/consensus"
	proto "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/coreutils/rhp/v4"
	"go.sia.tech/coreutils/syncer"
	"go.sia.tech/coreutils/threadgroup"
	"go.sia.tech/indexd/accounts"
	client "go.sia.tech/indexd/client/v2"
	"go.sia.tech/indexd/contracttypes"
	"go.sia.tech/indexd/hosts"
	"go.uber.org/zap"
)

const (
	oneTB               = 1 << 40                                   // 1TB
	minRemainingStorage = (10 * 1 << 30) / uint64(proto.SectorSize) // 10GB
	maxContractSize     = contracttypes.MaxContractSize             // 10TB

	fundTimeout  = 2 * time.Minute
	pinTimeout   = 2 * time.Minute
	pruneTimeout = 2 * time.Minute

	// dialTimeout bounds a single host-funding RPC round trip. Packet
	// "independent pools + resource tracker" (2026-11-11, Money 12),
	// requirement 3: fundTimeout above already bounds the whole per-host
	// funding batch (which can cover many accounts/quotas), but a single
	// hung dial partway through that batch could otherwise still eat most
	// of the outer 2-minute budget. dialTimeout gives each individual
	// FundAccounts/FundServiceAccounts dial its own, tighter bound so a
	// hung host is detected fast and cannot hold up the rest of the batch.
	dialTimeout = 30 * time.Second

	unpinnableSectorThreshold = 3 * 24 * time.Hour

	pruneIntervalSuccess = 24 * time.Hour
	pruneIntervalFailure = 3 * time.Hour
)

var (
	// DefaultMaintenanceSettings are the default settings for contract
	// maintenance. These settings are configured in the database as defaults
	// when the global settings are initialized.
	DefaultMaintenanceSettings = MaintenanceSettings{
		Enabled:         false,
		Period:          144 * 7 * 6, // 6 weeks
		RenewWindow:     144 * 7 * 2, // 2 weeks
		WantedContracts: 50,
	}
)

type (
	// AccountFunder defines an interface to fund accounts and pools. The
	// funding methods return the deposits the host reported, keyed by account
	// key (FundAccounts) or pool key (FundPools), followed by the number of
	// funded units and the number of drained contracts.
	AccountFunder interface {
		AttachPools(ctx context.Context, hostKey types.PublicKey, inputs []rhp.PoolAttachInput, validity time.Duration) error
		FundAccounts(ctx context.Context, host hosts.Host, contractIDs []types.FileContractID, accounts []accounts.HostAccount, target types.Currency, log *zap.Logger) (map[types.PublicKey]types.Currency, int, int, error)
		FundPools(ctx context.Context, host hosts.Host, contractIDs []types.FileContractID, pools []accounts.HostPool, target types.Currency, log *zap.Logger) (map[types.PublicKey]types.Currency, int, int, error)
	}

	// AccountManager defines an interface that allows fetching and updating
	// account information.
	AccountManager interface {
		AccountsForFunding(hk types.PublicKey, quotaName string, threshold time.Time, limit int, excludeKeys []types.PublicKey) ([]accounts.HostAccount, error)
		AccountFundingInfo(threshold time.Time) ([]accounts.QuotaFundInfo, error)
		PendingPoolAttachments(hk types.PublicKey, limit int) ([]accounts.PendingAttachment, error)
		SharingPoolAttachments(hk types.PublicKey, limit int) ([]accounts.PendingAttachment, error)
		MarkSharingPoolsAttached(hk types.PublicKey, attachments []accounts.PendingAttachment) error
		PoolFundingInfo(threshold time.Time) ([]accounts.QuotaFundInfo, error)
		PoolsForFunding(hk types.PublicKey, quotaName string, threshold time.Time, limit int) ([]accounts.HostPool, error)
		Quotas(ctx context.Context, offset, limit int) ([]accounts.Quota, error)
		ServiceAccounts(hk types.PublicKey) []accounts.HostAccount
		UpdateHostAccounts(accounts []accounts.HostAccount) error
		UpdateHostPools(pools []accounts.HostPool) error
		InsertPoolAttachments(hk types.PublicKey, attachments []accounts.PendingAttachment) error
		UpdateServiceAccounts(accounts []accounts.HostAccount, balance types.Currency) error

		AddAccountFundingSpend(ctx context.Context, pk types.PublicKey, usd float64) error
		ReserveAccountFunding(ctx context.Context, pk types.PublicKey, maxUSD float64) (float64, error)
		SettleAccountFundingReservation(ctx context.Context, pk types.PublicKey, reservedUSD, actualUSD float64) error
		RecordAccountDeposits(ctx context.Context, hk types.PublicKey, deposits map[types.PublicKey]types.Currency) error
		AddPoolFundingSpend(ctx context.Context, poolKey types.PublicKey, usd float64) error
		// TESSERA FORK (2026-11-25) -- Sonnet packet "WRVM-pattern last_used /
		// fundable durable fix": TouchAccountsLastUsed bumps accounts.last_used
		// for every account key that was JUST successfully funded. Closes the
		// 7-day AccountActivityThreshold cliff for any account whose real
		// traffic never calls indexd's signed HTTP API (e.g. cmd/wrvm, which
		// writes directly to hosts via RHP4) -- as long as such an account
		// gets ONE initial fund cycle (via a fresh last_used + a seeded
		// account_fundable_hosts row, done once at provisioning), every
		// subsequent successful fund renews its own activity window, forever.
		// Does not change AccountActivityThreshold, rates, or pool-funding
		// status, and normal customer accounts are unaffected in practice --
		// their last_used is already kept fresh by real API traffic, so this
		// is a redundant no-op write for them, not a behavior change.
		TouchAccountsLastUsed(ctx context.Context, accountKeys []types.PublicKey) error

		// TESSERA FORK (2026-11-09) -- Sonnet packet "deprecate balance-capped
		// headroom": basis for the flat safety ceiling that replaces the
		// Money-10 reservation above.
		FundableSetSize(ctx context.Context, pk types.PublicKey) (int, error)
		FundableSetOverCeiling(ctx context.Context, pk types.PublicKey) (bool, error)
	}

	// ChainManager is the minimal interface of ChainManager functionality the
	// ContractManager requires.
	ChainManager interface {
		Block(id types.BlockID) (types.Block, bool)
		TipState() consensus.State
		V2TransactionSet(basis types.ChainIndex, txn types.V2Transaction) (types.ChainIndex, []types.V2Transaction, error)
	}

	// HostClient defines the dependencies required to interact with hosts
	// using the RHP4 protocol.
	HostClient interface {
		FormContract(ctx context.Context, chain client.ChainManager, signer rhp.FormContractSigner, params client.FormContractParams) (rhp.RPCFormContractResult, error)
		RefreshContract(ctx context.Context, chain client.ChainManager, signer rhp.FormContractSigner, params client.RefreshContractParams) (rhp.RPCRefreshContractResult, error)
		RenewContract(ctx context.Context, chain client.ChainManager, signer rhp.FormContractSigner, params client.RenewContractParams) (rhp.RPCRenewContractResult, error)
		AppendSectors(ctx context.Context, signer rhp.ContractSigner, chain client.ChainManager, revision rhp.ContractRevision, sectors []types.Hash256) (rhp.RPCAppendSectorsResult, error)
		SectorRoots(ctx context.Context, signer rhp.ContractSigner, chain client.ChainManager, contract rhp.ContractRevision, offset, length uint64) (rhp.RPCSectorRootsResult, error)
		FreeSectors(ctx context.Context, signer rhp.ContractSigner, chain client.ChainManager, contract rhp.ContractRevision, indices []uint64) (rhp.RPCFreeSectorsResult, error)
		LatestRevision(ctx context.Context, chain client.ChainManager, hostKey, renterKey types.PublicKey, contractID types.FileContractID) (proto.RPCLatestRevisionResponse, error)
		Prices(ctx context.Context, hostKey types.PublicKey) (proto.HostPrices, error)
	}

	// HostManager defines the minimal interface of HostManager functionality
	// the ContractManager requires.
	HostManager interface {
		Host(ctx context.Context, hostKey types.PublicKey) (hosts.Host, error)
		Hosts(ctx context.Context, offset, limit int, queryOpts ...hosts.HostQueryOpt) ([]hosts.Host, error)
		HostsForFunding(ctx context.Context) ([]types.PublicKey, error)

		// RecordFundingMiss/RecordFundingSuccess feed consecutive_funding_misses /
		// last_successful_funding (2026-11-30, host-gates-funding-miss) -- see
		// hosts.Store's doc comment for the transport-failure-only rule.
		RecordFundingMiss(ctx context.Context, hostKey types.PublicKey) error
		RecordFundingSuccess(ctx context.Context, hostKey types.PublicKey) error
		HostsForPruning(ctx context.Context) ([]types.PublicKey, error)
		HostsForPinning(ctx context.Context) ([]types.PublicKey, error)
		BlockHosts(ctx context.Context, hostKeys []types.PublicKey, reasons []string) error
		HostsWithUnpinnableSectors(ctx context.Context) ([]types.PublicKey, error)
		UsabilitySettings(ctx context.Context) (hosts.UsabilitySettings, error)

		WithScannedHost(ctx context.Context, hk types.PublicKey, fn func(h hosts.Host) error) error

		// WithScannedHostForServicing is like WithScannedHost but for
		// operations on a contract the host already holds (fund, renew, pin,
		// prune) -- it does not require the host to be accepting NEW
		// contracts. See hosts.Host.IsGoodForServicing.
		WithScannedHostForServicing(ctx context.Context, hk types.PublicKey, fn func(h hosts.Host) error) error
	}

	// Store is the minimal interface of Store functionality the ContractManager
	// requires.
	Store interface {
		Contract(id types.FileContractID) (Contract, error)
		Contracts(offset, limit int, queryOpts ...ContractQueryOpt) ([]Contract, error)

		AddFormedContract(hostKey types.PublicKey, contractID types.FileContractID, revision types.V2FileContract, contractPrice, allowance, minerFee types.Currency, usage proto.Usage) error
		AddRenewedContract(renewedFrom, renewedTo types.FileContractID, revision types.V2FileContract, contractPrice, minerFee types.Currency, usage proto.Usage) error
		ContractElement(contractID types.FileContractID) (types.V2FileContractElement, error)
		ContractRevision(contractID types.FileContractID) (rhp.ContractRevision, bool, error)
		ContractElementsForBroadcast(maxBlocksSinceExpiry uint64) ([]types.V2FileContractElement, error)
		ContractsForBroadcasting(minBroadcast time.Time, limit int) ([]types.FileContractID, error)
		ContractsForFunding(hk types.PublicKey, limit int) ([]types.FileContractID, error)
		ContractsForPinning(hk types.PublicKey, maxContractSize uint64) ([]types.FileContractID, error)
		ContractsForPruning(hk types.PublicKey) ([]types.FileContractID, error)

		MaintenanceSettings() (MaintenanceSettings, error)
		UpdateMaintenanceSettings(ms MaintenanceSettings) error

		MarkContractBad(contractID types.FileContractID) error
		MarkSectorsLost(hostKey types.PublicKey, roots []types.Hash256) error
		MarkBroadcastAttempt(contractID types.FileContractID) error
		MarkUnrenewableContractsBad(maxProofHeight uint64) error
		MarkSectorsUnpinnable(threshold time.Time) error
		PinSectors(contractID types.FileContractID, roots []types.Hash256) error
		PrunableContractRoots(contractID types.FileContractID, roots []types.Hash256) ([]types.Hash256, error)
		PruneExpiredContractElements(maxBlocksSinceExpiry uint64) error
		PruneContractSectorsMap(maxBlocksSinceExpiry uint64) error
		RejectPendingContracts(maxFormation time.Time) error
		ScheduleAccountForFunding(hostKey types.PublicKey, account proto.Account) error
		UnpinnedSectors(hostKey types.PublicKey, limit int) ([]types.Hash256, error)
		UpdateContractRevision(contract rhp.ContractRevision, usage proto.Usage) error
		UpdateNextPrune(contractID types.FileContractID, nextPrune time.Time) error
		UpdateAppendReady(contractID types.FileContractID, ready bool) error

		UpdateStuckHosts(stuck []types.PublicKey) error

		LastScannedIndex() (ci types.ChainIndex, err error)

		ContractsStats() (Stats, error)
		DeleteContract(contractID types.FileContractID) error

		// TryAdvisoryLockContract acquires the cross-process advisory-lock
		// fence (see persist/postgres's implementation) that fundingd's
		// account-funding path also takes before signing a revision on the
		// same contract. Must be acquired here (formation, renewal, pin,
		// prune) in addition to the existing in-process ContractLocker,
		// which fundingd cannot see. Non-blocking: ok=false means skip this
		// contract this pass, matching TryLockContract's skip-if-locked
		// style; never block on it.
		TryAdvisoryLockContract(ctx context.Context, contractID types.FileContractID) (unlock func(context.Context) error, ok bool, err error)

		// UpsertHostFundTargets publishes the per-host active-account/pool
		// count aggregate (TODOs item 1b) that ContractFundTarget reads via
		// WithActiveFundCountProvider instead of a direct AccountFundingInfo/
		// PoolFundingInfo call. Called from performAccountFunding (fundingd
		// only in practice, same as PerformAccountFunding itself).
		UpsertHostFundTargets(ctx context.Context, hostKeys []types.PublicKey, activeCount uint64) error

		// FundingControllerState returns the live funding controller state
		// that customerHostFundTarget reads. A read error there keeps the
		// last known good target, or centPerBagUSD when this process has
		// never read one. It does not return zero.
		FundingControllerState() (FundingControllerState, error)
	}

	// Syncer is the minimal interface of Syncer functionality the
	// ContractManager requires.
	Syncer interface {
		Peers() []*syncer.Peer
	}

	// Wallet is the minimal interface of Wallet functionality the
	// ContractManager requires.
	Wallet interface {
		Address() types.Address
		FundV2Transaction(txn *types.V2Transaction, amount types.Currency, useUnconfirmed bool) (types.ChainIndex, []int, error)
		RecommendedFee() types.Currency
		ReleaseInputs(txns []types.Transaction, v2txns []types.V2Transaction)
		SignV2Inputs(txn *types.V2Transaction, toSign []int)

		BroadcastV2TransactionSet(index types.ChainIndex, txns []types.V2Transaction) error
		// SplitUTXO splits the largest unspent UTXO into `n` smaller UTXOs with at
		// least `minAmount` value each. It returns the transaction that performs the
		// split. Unconfirmed UTXOs will also be considered when counting existing
		// UTXOs.
		//
		// If there are at least `n` UTXOs with at least `minAmount` already, no
		// transaction is created and an (types.V2Transaction{}, nil) is returned.
		SplitUTXO(n int, minValue types.Currency) (types.V2Transaction, error)
	}
)

type (
	// ContractManagerOpt is a functional option for the ContractManager.
	ContractManagerOpt func(*ContractManager)

	// MaintenanceSettings are the settings relevant to contract maintenance.
	MaintenanceSettings = contracttypes.MaintenanceSettings

	// ContractManager manages the contracts throughout their lifecycle.
	ContractManager struct {
		accounts      AccountManager
		accountFunder AccountFunder
		chain         ChainManager
		cl            *ContractLocker
		hosts         HostManager
		syncer        Syncer
		wallet        Wallet
		store         Store

		client    HostClient
		signer    rhp.FormContractSigner
		rev       *RevisionManager
		renterKey types.PublicKey

		// scUSD returns the current SC->USD rate used to convert account and
		// pool deposits into budget spend. ok is false when no fresh rate is
		// available; budget-enforced candidates are then skipped (fail closed)
		// while legacy candidates keep their funding behaviour.
		scUSD func() (float64, bool)

		// maxClientAccountFundTargetUSD is a hard per-cycle, per-(account,host)
		// safety ceiling on FundAccounts' top-up target, independent of
		// whatever PlanAccounts/ContractFundTarget computed upstream. It is
		// denominated in USD and converted to SC at the plan's own SC/USD
		// rate, so the ceiling holds its dollar value when the rate moves
		// (the target it bounds is USD-derived too). Zero (the default, used
		// by Indexd) means no cap -- only fundingd wires a real value in, via
		// WithMaxClientAccountFundTargetUSD. This exists to bound the blast
		// radius of an error anywhere upstream (rate math, offer_n, plan
		// computation), not to express a normal operating target.
		maxClientAccountFundTargetUSD float64

		// TESSERA FORK (2026-11-09) -- Sonnet packet "prefund $0.01/bag":
		// offerN returns the live bag size (El Grande's offer_n) used to
		// split the flat $0.01/bag customer prefund target across hosts.
		// A nil provider or a non-positive return both fall back to 40.
		offerN func() int

		// activeFundCountProvider returns the published active-account/
		// pool count aggregate (TODOs item 1b) that ContractFundTarget
		// uses in place of a direct AccountFundingInfo/PoolFundingInfo
		// read, when set. fresh=false (including when this field is nil)
		// means "do not use this value" -- ContractFundTarget falls back
		// to minAllowance, NOT to the old direct read (that would defeat
		// the point of removing it). Default (nil): today's exact
		// behavior, unchanged. Only wired by indexd's own construction
		// (cmd/indexd/run.go) -- fundingd's NewManagerWithoutMaintenanceLoop
		// never sets this, because fundingd never calls ContractFundTarget
		// (it doesn't form/renew contracts).
		activeFundCountProvider func(ctx context.Context, hostKey types.PublicKey) (count uint64, fresh bool, err error)

		log *zap.Logger
		tg  *threadgroup.ThreadGroup

		// lastGoodCustomerFundUSD is the last per-host USD target (and the
		// ceiling that came with it) read successfully by
		// customerHostFundTarget. A later read error uses it instead of zero
		// or a fallback. See that method.
		lastGoodCustomerFundUSD atomic.Pointer[customerFundUSDSnapshot]
		// customerFundUSDCache reuses that USD for customerFundUSDCacheTTL
		// so a formation pass does not read global_settings per contract.
		customerFundUSDCache atomic.Pointer[customerFundUSDSnapshot]

		contractRejectBuffer              time.Duration
		expiredContractBroadcastBuffer    uint64
		expiredContractPruneBuffer        uint64
		expiredContractSectorsPruneBuffer uint64
		fundingDialConcurrency            int
		maintenanceFrequency              time.Duration
		maxAccountFundingBackoff          time.Duration
		minHostDistanceKm                 float64
		poolFundingDisabled               bool
		pruneIntervalSuccess              time.Duration
		pruneIntervalFailure              time.Duration
		syncPollInterval                  time.Duration
		revisionBroadcastInterval         time.Duration
		sectorRootsBatchSize              uint64
	}
)

// WithLogger creates the contract manager with a custom logger
func WithLogger(l *zap.Logger) ContractManagerOpt {
	return func(cm *ContractManager) {
		cm.log = l
	}
}

// WithMaintenanceFrequency sets the frequency at which the contract manager
// performs maintenance tasks. The default is 10 minutes.
func WithMaintenanceFrequency(frequency time.Duration) ContractManagerOpt {
	return func(cm *ContractManager) {
		cm.maintenanceFrequency = frequency
	}
}

// WithSCUSDRate sets the provider for the SC->USD rate used to record funding
// budget spend. When the provider reports no fresh rate, budget-enforced
// accounts and pools are not funded (fail closed); legacy candidates are
// unaffected. The default provider never reports a rate.
func WithSCUSDRate(rate func() (float64, bool)) ContractManagerOpt {
	return func(cm *ContractManager) {
		cm.scUSD = rate
	}
}

// WithMaxClientAccountFundTargetUSD sets a hard per-cycle, per-(account,host)
// safety ceiling, in USD, on how much FundAccounts will ever ask a host to
// top a client account up to, regardless of what
// PlanAccounts/ContractFundTarget computed. The ceiling is converted to SC at
// the funding plan's SC/USD rate on every batch, so its dollar value does not
// drift with the rate. Zero or negative disables the cap entirely -- Indexd's
// own construction never calls this. It exists so an error anywhere upstream
// (rate math, offer_n, plan computation) cannot turn into an unbounded
// top-up; it is not meant to express a normal operating target, and a
// warning is logged any time it actually clamps something.
//
// History: until 2026-12-09 this was WithMaxClientAccountFundTarget(2 SC).
// An SC-denominated ceiling on a USD-derived target under-funds every host
// whenever SC/USD falls or the funding controller raises the per-bag target
// (live: "wanted 2.767 SC, limit 2 SC" on every pass, 2026-12-09).
func WithMaxClientAccountFundTargetUSD(limitUSD float64) ContractManagerOpt {
	return func(cm *ContractManager) {
		cm.maxClientAccountFundTargetUSD = limitUSD
	}
}

// WithMaxAccountFundingBackoff sets the maximum backoff duration for account
// funding retries. The default is 2 hours.
func WithMaxAccountFundingBackoff(backoff time.Duration) ContractManagerOpt {
	return func(cm *ContractManager) {
		cm.maxAccountFundingBackoff = backoff
	}
}

// WithPoolFundingDisabled stops the contract manager from moving SC into
// host pools (RPCReplenishPools / FundPools) when enabled.
//
// STANDING (Tessera product law): pool funding is intentionally disabled.
// All Tessera clients are per_action; pools are off. This is not an
// incomplete or temporary state. Do not re-enable without an explicit
// packet. The code paths (AttachPools, pool_attachments, FundPools) remain
// for possible future use but must stay short-circuited while this flag is
// true.
//
// Default in this fork: true (disabled). Upstream siastorage defaults to
// false (funding runs).
func WithPoolFundingDisabled(disabled bool) ContractManagerOpt {
	return func(cm *ContractManager) {
		cm.poolFundingDisabled = disabled
	}
}

// WithFundingDialConcurrency bounds how many hosts performAccountFunding's
// per-host goroutines may be actively dialing over RHP4 at once (scanning a
// host, funding accounts/pools). Default 16, per Director's fundingd-build
// review (2026-11-29): the funding and advisory-lock DB pools bound DB
// work, not RHP4 dial concurrency -- without this semaphore, every host in
// a sweep (e.g. 297) could dial at the same time. Applies identically
// whether PerformAccountFunding is called from Indexd's own maintenance
// loop or from fundingd.
func WithFundingDialConcurrency(n int) ContractManagerOpt {
	return func(cm *ContractManager) {
		if n > 0 {
			cm.fundingDialConcurrency = n
		}
	}
}

// WithMinHostDistance sets the minimum geographic separation required between
// hosts for the contract manager. The default is 10km, when set to
// 0, the distance check is disabled.
func WithMinHostDistance(km float64) ContractManagerOpt {
	return func(cm *ContractManager) {
		cm.minHostDistanceKm = km
	}
}

// WithPruneIntervalSuccess sets the interval for retrying contract pruning
// after a successful prune. The default is 24 hours.
func WithPruneIntervalSuccess(interval time.Duration) ContractManagerOpt {
	return func(cm *ContractManager) {
		cm.pruneIntervalSuccess = interval
	}
}

// WithSectorRootsBatchSize sets the batch size for fetching sector roots.
// The default is 1TB worth of sectors.
func WithSectorRootsBatchSize(batchSize uint64) ContractManagerOpt {
	if batchSize < 1 {
		panic("sector roots batch size must be at least 1") // developer error
	}
	return func(cm *ContractManager) {
		cm.sectorRootsBatchSize = batchSize
	}
}

// WithSyncPollInterval sets the interval at which the contract manager checks
// if the wallet is synced. The default is 1 minute.
func WithSyncPollInterval(interval time.Duration) ContractManagerOpt {
	return func(cm *ContractManager) {
		cm.syncPollInterval = interval
	}
}

// scUSDRate returns the current SC->USD rate and whether a fresh rate is
// available. A nil provider is treated as unavailable.
func (cm *ContractManager) scUSDRate() (float64, bool) {
	if cm.scUSD == nil {
		return 0, false
	}
	return cm.scUSD()
}

// defaultOfferN is the bag-size fallback used whenever offerN is unset or
// reports a non-positive value, per the "prefund $0.01/bag" packet.
const defaultOfferN = 40

// currentOfferN returns the live bag size (El Grande's offer_n), falling
// back to defaultOfferN when the provider is unset or reports <= 0.
func (cm *ContractManager) currentOfferN() int {
	if cm.offerN == nil {
		return defaultOfferN
	}
	if n := cm.offerN(); n > 0 {
		return n
	}
	return defaultOfferN
}

// WithOfferN sets the provider for the live bag size (El Grande's offer_n),
// used to split the flat $0.01/bag customer prefund target across hosts
// (packet "prefund $0.01/bag", 2026-11-09). The default provider always
// reports defaultOfferN (40).
func WithOfferN(offerN func() int) ContractManagerOpt {
	return func(cm *ContractManager) {
		cm.offerN = offerN
	}
}

// WithActiveFundCountProvider sets the provider ContractFundTarget uses in
// place of a direct AccountFundingInfo/PoolFundingInfo read when sizing a
// contract's allowance (TODOs item 1b: indexd stops querying client/quota
// data directly for this purpose; fundingd publishes the same aggregate it
// already computes into a narrow table instead). The default (unset)
// preserves today's exact behavior byte-for-byte. When set and the
// provider reports fresh=true, its count replaces the direct read
// entirely; on fresh=false or an error, ContractFundTarget falls back to
// minAllowance (fail closed) -- it does NOT fall back to the direct read,
// so a stale/missing published row can never quietly reintroduce the
// thing this option exists to remove.
func WithActiveFundCountProvider(provider func(ctx context.Context, hostKey types.PublicKey) (count uint64, fresh bool, err error)) ContractManagerOpt {
	return func(cm *ContractManager) {
		cm.activeFundCountProvider = provider
	}
}

func (cm *ContractManager) waitUntilSynced(ctx context.Context, log *zap.Logger) bool {
	isSynced := func() (bool, error) {
		ci, err := cm.store.LastScannedIndex()
		if err != nil {
			log.Debug("failed to get last scanned index", zap.Error(err))
			return false, fmt.Errorf("failed to get last scanned index: %w", err)
		}

		block, ok := cm.chain.Block(ci.ID)
		if !ok {
			log.Debug("failed to get block for last scanned index", zap.Stringer("indexID", ci.ID))
			return false, fmt.Errorf("failed to get block for last scanned index %v", ci.ID)
		}
		log.Debug("checking if wallet is synced", zap.Uint64("scannedHeight", ci.Height), zap.Time("blockTime", block.Timestamp))
		return time.Since(block.Timestamp) < 3*time.Hour, nil
	}

	// check if we are synced
	synced, _ := isSynced()
	if synced {
		return true
	}

	// if not, check again every minute
	log.Info("waiting for wallet to be scanned before doing contract maintenance")
	for {
		select {
		case <-ctx.Done():
			return false
		case <-time.After(cm.syncPollInterval):
		}

		synced, err := isSynced()
		if synced {
			return true
		} else if err != nil {
			log.Debug("failed to check synced", zap.Error(err))
		}
	}
}

// blockBadHosts blocks any hosts that we have contracts with that are not
// usable.
func (cm *ContractManager) blockBadHosts(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	log := cm.log.Named("blockhosts")

	const batchSize = 100
	toBlock := make(map[types.PublicKey][]string)
	for offset := 0; ; offset += batchSize {
		hostList, err := cm.hosts.Hosts(ctx, offset, batchSize,
			hosts.WithUsable(false),
			hosts.WithBlocked(false),
			hosts.WithActiveContracts(true))
		if err != nil {
			return fmt.Errorf("failed to fetch hosts to block: %w", err)
		}
		for _, host := range hostList {
			// TESSERA FORK (2026-12-09, repair-wave incident): a host is
			// blocklisted only if it has a HEALTH failure. A price-only failure
			// (egress price, storage price, collateral, contract duration, a
			// stale price table, not accepting new contracts) already makes the
			// host unusable for NEW work through the live usability check, which
			// is re-evaluated on every query -- so it needs no persistent record,
			// and it heals by itself when the price comes back down.
			//
			// Blocklisting a price failure used to flip contracts to good=false
			// and orphan unpinned sectors, which ordered migration for every slab
			// holding a shard on that host. One egress-price block on a host
			// holding a shard in 81% of all slabs ordered ~14,000 migrations, and
			// repair rebuilds each shard from OTHER hosts, so the expensive host
			// was never even read. Hysteresis is not needed here for price: with
			// no persistent block state there is nothing to flap.
			//
			// When a health failure IS present, every failed check is recorded,
			// so the blocklist still shows the full picture (including price).
			reasons := host.Usability.FailedChecks()
			var hasHealth bool
			for _, reason := range reasons {
				if hosts.IsHealthReason(reason) {
					hasHealth = true
					break
				}
			}
			if !hasHealth {
				continue
			}
			toBlock[host.PublicKey] = reasons
		}
		if len(hostList) < batchSize {
			break
		}
	}

	for hk, reasons := range toBlock {
		if err := cm.hosts.BlockHosts(ctx, []types.PublicKey{hk}, reasons); err != nil {
			log.Error("failed to block host", zap.Stringer("hostKey", hk), zap.Error(err))
			continue
		}
		log.Warn("blocking unusable host", zap.Stringer("hostKey", hk), zap.Strings("usability", reasons))
	}
	return nil
}

// TriggerAccountRefill marks the given account for funding ahead of its
// next scheduled funding pass. Item 1a (2026-12-01) removed Indexd's own
// funding scheduler/trigger entirely -- the actual refill now happens on
// fundingd's next poll, same as every other scheduled (account, host) pair.
// There is no faster trigger path today (fundingd has no equivalent
// mechanism); this is not a behavior change -- the old immediate-trigger
// call here was already a no-op in production, since Indexd's account
// funding has been disabled (and now removed) in this process.
func (cm *ContractManager) TriggerAccountRefill(ctx context.Context, hostKey types.PublicKey, account proto.Account) error {
	if err := cm.store.ScheduleAccountForFunding(hostKey, account); err != nil {
		return fmt.Errorf("failed to schedule account for funding: %w", err)
	}
	return nil
}

// Contract retrieves a contract by its ID.
func (cm *ContractManager) Contract(ctx context.Context, id types.FileContractID) (Contract, error) {
	return cm.store.Contract(id)
}

// Contracts retrieves a list of contracts.
func (cm *ContractManager) Contracts(ctx context.Context, offset, limit int, queryOpts ...ContractQueryOpt) ([]Contract, error) {
	return cm.store.Contracts(offset, limit, queryOpts...)
}

// MaintenanceSettings returns the current maintenance settings.
func (cm *ContractManager) MaintenanceSettings(ctx context.Context) (MaintenanceSettings, error) {
	return cm.store.MaintenanceSettings()
}

// HealthyContracts returns all contracts that are revisable and good regardless
// of renew window or size limits.
func (cm *ContractManager) HealthyContracts() ([]Contract, error) {
	var good []Contract
	const batchSize = 50
	for offset := 0; ; offset += batchSize {
		batch, err := cm.store.Contracts(offset, batchSize, WithRevisable(true), WithGood(true))
		if err != nil {
			return nil, fmt.Errorf("failed to fetch contracts: %w", err)
		}
		good = append(good, batch...)
		if len(batch) < batchSize {
			return good, nil
		}
	}
}

// UpdateMaintenanceSettings updates the maintenance settings.
func (cm *ContractManager) UpdateMaintenanceSettings(ctx context.Context, settings MaintenanceSettings) error {
	return cm.store.UpdateMaintenanceSettings(settings)
}

// DeleteContract unpins all sectors from a contract, updates stats, and marks
// the contract as bad.
func (cm *ContractManager) DeleteContract(contractID types.FileContractID) error {
	return cm.store.DeleteContract(contractID)
}

// Close closes the contract manager, terminates any background tasks and waits
// for them to exit.
func (cm *ContractManager) Close() error {
	cm.tg.Stop()
	return nil
}

func newContractManager(renterKey types.PublicKey, accounts AccountManager, accountFunder AccountFunder, chain ChainManager, store Store, client HostClient, signer rhp.FormContractSigner, rev *RevisionManager, cl *ContractLocker, hosts HostManager, syncer Syncer, wallet Wallet, opts ...ContractManagerOpt) *ContractManager {
	cm := &ContractManager{
		accounts:      accounts,
		accountFunder: accountFunder,
		chain:         chain,
		hosts:         hosts,

		syncer: syncer,
		wallet: wallet,
		store:  store,

		client: client,
		cl:     cl,
		signer: signer,
		rev:    rev,

		renterKey: renterKey,

		log: zap.NewNop(),
		tg:  threadgroup.New(),

		scUSD: func() (float64, bool) { return 0, false },

		contractRejectBuffer:              6 * time.Hour, // 6 hours after formation
		expiredContractBroadcastBuffer:    144,           // 144 block after expiration
		expiredContractPruneBuffer:        144,           // 144 blocks after broadcast
		expiredContractSectorsPruneBuffer: 36,            // 36 blocks (~6 hours) after expiration
		fundingDialConcurrency:            16,            // see WithFundingDialConcurrency
		maintenanceFrequency:              2 * time.Minute,
		maxAccountFundingBackoff:          2 * time.Hour,
		minHostDistanceKm:                 10,                 // 10km
		pruneIntervalSuccess:              24 * time.Hour,     // 1 day
		pruneIntervalFailure:              3 * time.Hour,      // 3 hours
		revisionBroadcastInterval:         7 * 24 * time.Hour, // 1 week,
		syncPollInterval:                  time.Minute,
		sectorRootsBatchSize:              oneTB / proto.SectorSize, // 1TB worth of sectors
	}
	for _, opt := range opts {
		opt(cm)
	}
	return cm
}

// NewManager creates a new contract manager. It is responsible for forming and
// renewing contracts as well as any interactions with hosts that require
// contracts.
func NewManager(renterKey types.PrivateKey, accountManager AccountManager, accountFunder AccountFunder, chainManager ChainManager, store Store, client HostClient, signer rhp.FormContractSigner, rev *RevisionManager, cl *ContractLocker, hm HostManager, syncer Syncer, wallet Wallet, opts ...ContractManagerOpt) (*ContractManager, error) {
	cm := newContractManager(renterKey.PublicKey(), accountManager, accountFunder, chainManager, store, client, signer, rev, cl, hm, syncer, wallet, opts...)

	ctx, cancel, err := cm.tg.AddContext(context.Background())
	if err != nil {
		return nil, err
	}
	go func() {
		defer cancel()
		cm.maintenanceLoop(ctx)
	}()
	return cm, nil
}

// NewManagerWithoutMaintenanceLoop builds the same ContractManager as
// NewManager (same struct, same methods: FundAccounts, FundServiceAccounts,
// FundPools, PerformAccountFunding, ...), but does NOT start
// maintenanceLoop's background goroutines -- no formation, no renewal, no
// wallet maintenance, no pinning, no pruning, and no automatic funding
// ticker.
//
// For fundingd (cmd/fundingd): it needs the exact same planner/executor
// Indexd uses for account funding (PerformAccountFunding), driven on its
// own ticker, without also starting Indexd's other maintenance concerns
// (which must stay Indexd-only per the fundingd resource review). Calling
// NewManager instead would start all of that inside fundingd's process too
// -- a real conflict, not just wasted work, since fundingd and Indexd would
// then both be renewing/forming/pruning the same contracts.
//
// The caller is responsible for calling PerformAccountFunding (or any other
// exported pass) on whatever schedule it wants; nothing runs automatically.
func NewManagerWithoutMaintenanceLoop(renterKey types.PrivateKey, accountManager AccountManager, accountFunder AccountFunder, chainManager ChainManager, store Store, client HostClient, signer rhp.FormContractSigner, rev *RevisionManager, cl *ContractLocker, hm HostManager, syncer Syncer, wallet Wallet, opts ...ContractManagerOpt) *ContractManager {
	return newContractManager(renterKey.PublicKey(), accountManager, accountFunder, chainManager, store, client, signer, rev, cl, hm, syncer, wallet, opts...)
}
