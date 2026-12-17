package contracts

import (
	"context"
	"fmt"
	"math"
	"math/big"
	"time"

	proto "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	rhp "go.sia.tech/coreutils/rhp/v4"
	"go.sia.tech/indexd/accounts"
	"go.sia.tech/indexd/hosts"
	"go.uber.org/zap"
)

const (
	// attachValidity is the replay window for pool attachment signatures.
	attachValidity = 5 * time.Minute

	// serviceAccountFundTargetBytes is the number of bytes used to calculate
	// the fund target for a host's service account. We fund accounts to cover
	// this amount of read and write usage. It roughly comes down to uploading
	// and downloading to and from a host at ~1Gbps for a period of 2 minutes.
	// With 30 good hosts, this results in about 30Gbps of maximum theoretical
	// throughput.
	serviceAccountFundTargetBytes = uint64(16 << 30) // 16 GiB

	// egressPriceCeilingHastingsPerByte replaces the old "p95 egress price"
	// label used to justify centPerBagUSD through 2026-11-28 (iterations
	// 0-3, see money/artifacts/TEST-PLAN-floor-trial-iterations-2026-11-28.md).
	// That label never corresponded to any percentile_cont(0.95...) query
	// anywhere in this codebase or any saved report -- traced 2026-11-29
	// and found unreproducible, and when reverse-derived it implied a price
	// ~43x the real measured p95 of live host egress prices. This value IS
	// a real, reproducible snapshot:
	//   SELECT percentile_cont(0.95) WITHIN GROUP (ORDER BY settings_egress_price)
	//   FROM hosts WHERE settings_egress_price > 0;
	// measured 2026-11-29 ~23:40 UTC = 1.0552e16 H/byte (656 priced hosts).
	// Not auto-refreshed -- manual re-measurement until a refresh routine
	// exists (still pinned/not built).
	egressPriceCeilingHastingsPerByte = 1.0552e16 //nolint:unused // kept in sync with dataplane/hostfilter/cycletarget.go's copy, see comment there

	// centPerBagUSD is the per-bag prefund target. Refactored 2026-11-29
	// away from the old "multiplier off a $0.72 breakeven" scheme (which
	// was never shown to bite mid-cycle on real expensive/fast hosts --
	// see money/artifacts/HANDOFF-session-2026-11-29.md) to a target
	// explicitly sized to starve a host priced at egressPriceCeilingHastingsPerByte
	// partway through one funding cycle:
	//   per-host target = observedRaceRateBytesPerSec * ceilingPrice * targetStarveSeconds
	// Observed race rate = 4.356 MiB/s (shard-refusal-probe pass-2,
	// 2026-11-29, tonight's actual fastest/priciest active host). Target
	// starve point = 40s = 33% into the 120s maintenanceFrequency cycle,
	// per explicit direction. At today's SC/USD rate (0.000594355):
	//   per-host target = 1.928 SC = $0.001146 -> centPerBagUSD = $0.001146 * offer_n(40) = $0.0458
	// This is a flat per-host figure (same for every host in the bag,
	// cheap or expensive) -- a host priced AT the ceiling, serving at the
	// observed rate, drains to zero at ~40s; cheaper hosts last longer on
	// the same flat budget. Not a shared account cap -- customer balance is
	// still debited only on metered push/pull/store. Service-account
	// funding (serviceAccountFundTargetBytes above) is unaffected. MUST
	// track dataplane/hostfilter/cycletarget.go's copy of this constant
	// exactly -- keep both in sync by hand.
	centPerBagUSD = 0.0458
)

// FundingControllerState is the live, DB-backed funding controller state
// (global_settings.funding_controller_*, 2026-12-01). Replaces the
// hand-edited centPerBagUSD constant above as the value
// customerHostFundTarget actually uses -- centPerBagUSD stays defined for
// now as the DEFAULT TargetUSD a fresh/never-adjusted row holds (see the
// migration default) and as documentation of the derivation history; it is
// no longer read directly by customerHostFundTarget.
//
// PURPOSE: this mechanism exists to deliberately starve SOME OF the most
// expensive hosts in a bag during any download that runs longer than one
// funding cycle (in practice 2+ cycles, since a download's start can't be
// predicted relative to the cycle boundary). A slab is recoverable from a
// subset of its shards, so when an expensive host's flat per-cycle prefund
// runs dry partway through the ~120s cycle it can refuse the read and lose
// the race to hosts that still have balance. The controller does not encode
// how many hosts a probe dials; it only sees the probe report.
// A probe reports peak_refusals_per_slab for one download. The controller
// (cmd/fundingcontrol) steps TargetUSD only from an accepted report. It
// does not assume how many hosts that probe dialed.
//
// UpperBound is the peak at or above which the target steps UP: that many
// refusals means hosts are running out of funds (underfunded). LowerBound
// is the peak at or below which the target steps DOWN: few refusals means
// the prefund is higher than it needs to be. StepUSD is one shared step,
// added on the way up and subtracted on the way down, and then capped by
// MaxStepUSD and clamped into [MinTargetUSD, MaxTargetUSD].
//
// FallbackUSD replaces TargetUSD only when the controller is armed, a
// measurement was accepted, and that measurement is older than StaleHours.
// While disarmed, EffectiveTargetUSD returns centPerBagUSD (0.0458) even
// if an earlier armed measurement has aged out. A nil LastMeasurementAt is
// not stale. A failed read of this row does not use FallbackUSD either;
// see customerHostFundTarget.
//
// StaleHours defaults to FundingControllerMaxAge (36h), three times
// FundingControllerCadence (12h). Armed defaults to false, so a fresh or
// migrated database keeps today's 0.0458 target until an operator sets
// armed.
type FundingControllerState struct {
	// TargetUSD is the current per-bag prefund target the reducer is
	// holding. What centPerBagUSD used to be, except mutable.
	TargetUSD float64
	// FallbackUSD replaces TargetUSD when LastMeasurementAt is set and older
	// than StaleHours. It is not used when LastMeasurementAt is nil, and it
	// is not used when the row cannot be read. The default is 0.48.
	FallbackUSD float64
	// UpperBound is the peak at or above which the target steps up.
	// LowerBound is the peak at or below which it steps down. A peak
	// strictly between them leaves the target unchanged. Defaults 11 and 9.
	// DEPRECATED as of the ratio band (2026-12-07): no longer read by the
	// reducer's band decision. Left in place, unused, so existing rows and
	// any dashboard reading them keep a value -- same reasoning as StepUSD
	// below. See UpperBoundRatio/LowerBoundRatio.
	UpperBound int
	LowerBound int
	// StepUSD is the legacy fixed-dollar step. No longer used to compute
	// the step (see StepPct); kept only so existing rows/dashboards still
	// show a value and no migration has to backfill a NULL.
	StepUSD float64
	// StepPct is the step size as a fraction of the CURRENT TargetUSD
	// (0.01 = 1%), shared by both directions -- TargetUSD*(1+StepPct) on
	// the UpperBound band, TargetUSD*(1-StepPct) on the LowerBound band.
	// Proportional on purpose: a fixed dollar step shrinks or grows out of
	// proportion with the target as it moves; a percentage step keeps the
	// relative move the same size at any target level. Default 0.01.
	StepPct float64
	// StaleHours is how old an accepted measurement may be before
	// EffectiveTargetUSD returns FallbackUSD. Nil LastMeasurementAt is not
	// stale. The default equals FundingControllerMaxAge, which is three
	// times FundingControllerCadence.
	StaleHours int
	// LastMeasurementPeakRefusals and LastMeasurementAt record the most
	// recent accepted probe. LastMeasurementAt is the probe's finished_at,
	// not the time the controller process happened to run.
	LastMeasurementPeakRefusals *int
	LastMeasurementAt           *time.Time
	// Armed gates writes and the customer target. false is the default, on
	// a fresh database and after the migration. While false, fundingcontrol
	// audits the decision and does not change TargetUSD, and
	// EffectiveTargetUSD returns centPerBagUSD.
	Armed bool
	// MinTargetUSD and MaxTargetUSD clamp every step. Defaults are 0.0229
	// and 0.48.
	MinTargetUSD float64
	MaxTargetUSD float64
	// MaxStepUSD is the largest move one accepted report may apply. The
	// move is the smaller of StepUSD and MaxStepUSD.
	MaxStepUSD float64
	// CooldownHours is the minimum gap between applied target changes,
	// measured with probe timestamps. Zero disables it. The default is 0
	// (disabled) -- see the 2026-12-05 live-tuning decision: single-sample
	// peak readings are noisy enough (observed 2x swings within an hour on
	// the same target) that gating on an elapsed cooldown just means a
	// correct reading sits suppressed while a stale one stands; better to
	// let every accepted reading act and bound risk via MaxStepUSD/StepPct
	// instead of via time.
	// An in-band measurement does not reset the cooldown.
	CooldownHours int
	// LastAppliedAt is the probe finished_at of the last run that changed
	// TargetUSD.
	LastAppliedAt *time.Time
	// UpperBoundRatio and LowerBoundRatio are the ratio-based band
	// (2026-12-07), replacing UpperBound/LowerBound as what the reducer's
	// band decision actually reads. The ratio is
	// peak_fund_distinct_hosts_per_slab / min_shards_per_slab -- distinct
	// hosts refused for lack of funds in the worst slab of a download,
	// over the minimum shard count that slab needs to reconstruct. Both
	// numerator and denominator come from the probe report (schema 2);
	// the host-level dedup (one host can only ever refuse once per slab)
	// is enforced upstream in tessera-sdk's download path (PR #9,
	// 2026-12-03/04), not here. Defaults 0.4 and 0.0 are a direct
	// translation of the raw-count band (4/10, 0/10) the operator had live
	// at migration time -- see migrateFundingControllerRatioBand.
	UpperBoundRatio float64
	LowerBoundRatio float64
}

// EffectiveTargetUSD returns the per-bag prefund target to use right now.
// Disarmed always returns centPerBagUSD (0.0458), including after an
// earlier armed measurement has aged past StaleHours. That path does not
// return FallbackUSD and does not return a target the reducer stepped
// while armed. Armed returns TargetUSD, or FallbackUSD when
// LastMeasurementAt is set and older than StaleHours. A nil
// LastMeasurementAt is not stale: the seeded target stands until a
// measurement is accepted.
func (s FundingControllerState) EffectiveTargetUSD(now time.Time) float64 {
	if !s.Armed {
		return centPerBagUSD
	}
	if s.LastMeasurementAt != nil && now.Sub(*s.LastMeasurementAt) > time.Duration(s.StaleHours)*time.Hour {
		return s.FallbackUSD
	}
	return s.TargetUSD
}

// customerHostFundTarget returns the flat per-host customer-account prefund
// target: the funding controller's effective USD, split across the live bag
// size (cm.currentOfferN, falling back to 40), converted to SC at rate
// (USD per SC).
//
// Read errors do not return zero and do not switch to FallbackUSD. A zero
// target would stop customer deposits for the pass. FallbackUSD (0.48) is
// about ten times today's target and is only for an armed measurement that
// was accepted and then went stale. On a read error this uses the last
// effective USD this process successfully read. If this process has never
// read one, it uses centPerBagUSD (0.0458). The error is logged on a cache
// miss. cmd/fundingcontrol documents the same rule.
//
// The result is cached for customerFundUSDCacheTTL. PlanAccounts calls
// this once per funding pass. ContractFundTarget calls it once per
// contract during formation, refresh, and renewal, so one pass can
// otherwise read global_settings once per contract. FundPools would call
// it once per host, and pool funding returns before that. The cache is
// not on a request or sector path.
//
// A stale SC/USD rate is separate: siacoinsFromUSD returns zero when rate
// is not fresh and positive, and the callers already skip customer
// deposits in that case.
func (cm *ContractManager) customerHostFundTarget(rate float64) types.Currency {
	usd := cm.customerFundUSD(time.Now())
	return siacoinsFromUSD(usd/float64(cm.currentOfferN()), rate)
}

// customerFundUSDCacheTTL is how long one successful or failed read is
// reused. 45s covers a formation pass without holding the value for a
// whole 2-minute maintenance cycle.
const customerFundUSDCacheTTL = 45 * time.Second

// customerFundUSDSnapshot is one cached effective per-bag USD.
type customerFundUSDSnapshot struct {
	usd     float64
	expires time.Time
}

func (cm *ContractManager) customerFundUSD(now time.Time) float64 {
	if snap := cm.customerFundUSDCache.Load(); snap != nil && now.Before(snap.expires) {
		return snap.usd
	}
	state, err := cm.store.FundingControllerState()
	var usd float64
	if err != nil {
		if last := cm.lastGoodCustomerFundUSD.Load(); last != nil {
			usd = *last
			cm.log.Error("funding controller state read failed; using last known good customer target",
				zap.Error(err), zap.Float64("target_usd", usd))
		} else {
			usd = centPerBagUSD
			cm.log.Error("funding controller state read failed; no last known good customer target; using centPerBagUSD",
				zap.Error(err), zap.Float64("target_usd", usd))
		}
	} else {
		usd = state.EffectiveTargetUSD(now)
		remembered := usd
		cm.lastGoodCustomerFundUSD.Store(&remembered)
	}
	cm.customerFundUSDCache.Store(&customerFundUSDSnapshot{
		usd:     usd,
		expires: now.Add(customerFundUSDCacheTTL),
	})
	return usd
}

// AttachPools attaches all pending pool attachments for the given host.
func (cm *ContractManager) AttachPools(ctx context.Context, hostKey types.PublicKey, log *zap.Logger) error {
	var exhausted bool
	for !exhausted {
		// fetch pending attachments
		pending, err := cm.accounts.PendingPoolAttachments(hostKey, proto.MaxAccountBatchSize)
		if err != nil {
			return fmt.Errorf("failed to fetch pending attachments: %w", err)
		} else if len(pending) == 0 {
			break
		} else if len(pending) < proto.MaxAccountBatchSize {
			exhausted = true
		}

		// construct attach inputs
		inputs := make([]rhp.PoolAttachInput, len(pending))
		for i, p := range pending {
			inputs[i] = rhp.PoolAttachInput{
				Account: p.AccountKey,
				PoolKey: p.PoolKey,
			}
		}

		// attach pools
		if err := cm.accountFunder.AttachPools(ctx, hostKey, inputs, attachValidity); err != nil {
			return fmt.Errorf("failed to attach pools: %w", err)
		} else if err := cm.accounts.InsertPoolAttachments(hostKey, pending); err != nil {
			return fmt.Errorf("failed to record attachments: %w", err)
		}

		log.Debug("attached pools to accounts", zap.Int("count", len(pending)))
	}

	return cm.attachSharingPools(ctx, hostKey, log)
}

// attachSharingPools attaches each funded pool's derived sharing account on the
// host.
func (cm *ContractManager) attachSharingPools(ctx context.Context, hostKey types.PublicKey, log *zap.Logger) error {
	var exhausted bool
	for !exhausted {
		sharing, err := cm.accounts.SharingPoolAttachments(hostKey, proto.MaxAccountBatchSize)
		if err != nil {
			return fmt.Errorf("failed to fetch sharing pool attachments: %w", err)
		} else if len(sharing) == 0 {
			break
		} else if len(sharing) < proto.MaxAccountBatchSize {
			exhausted = true
		}

		// construct attach inputs
		inputs := make([]rhp.PoolAttachInput, len(sharing))
		for i, p := range sharing {
			inputs[i] = rhp.PoolAttachInput{
				Account: p.AccountKey,
				PoolKey: p.PoolKey,
			}
		}

		// attach sharing accounts and record them
		if err := cm.accountFunder.AttachPools(ctx, hostKey, inputs, attachValidity); err != nil {
			return fmt.Errorf("failed to attach sharing pools: %w", err)
		} else if err := cm.accounts.MarkSharingPoolsAttached(hostKey, sharing); err != nil {
			return fmt.Errorf("failed to record sharing attachments: %w", err)
		}

		log.Debug("attached sharing accounts to pools", zap.Int("count", len(sharing)))
	}
	return nil
}

// ContractFundTarget calculates the fund target for a contract on the given
// host. For hosts that support pools it sums per-quota pool targets, for
// legacy hosts it sums per-quota per-account targets. One active pool counts
// the same as one active legacy account. Service accounts are always
// included.
func (cm *ContractManager) ContractFundTarget(ctx context.Context, host hosts.Host, minAllowance types.Currency) (types.Currency, error) {
	var sumActive uint64
	if cm.activeFundCountProvider != nil {
		// TODOs item 1b (2026-12-01): when this provider is wired (indexd
		// only -- fundingd never sets it), indexd no longer reads
		// AccountFundingInfo/PoolFundingInfo directly here at all;
		// fundingd publishes the same sum it already computes into
		// host_fund_targets instead (see WithActiveFundCountProvider).
		// fresh=false or an error must NOT fall back to the direct read
		// (that would defeat the point) -- treat it as zero active
		// accounts, which combined with the minAllowance floor below is
		// exactly the "fall back to minAllowance" behavior the spec calls
		// for.
		count, fresh, err := cm.activeFundCountProvider(ctx, host.PublicKey)
		if err != nil {
			cm.log.Warn("active fund count provider failed, falling back to minAllowance", zap.Stringer("hostKey", host.PublicKey), zap.Error(err))
		} else if !fresh {
			cm.log.Debug("active fund count stale or missing, falling back to minAllowance", zap.Stringer("hostKey", host.PublicKey))
		} else {
			sumActive = count
		}
	} else {
		threshold := time.Now().Add(-accounts.AccountActivityThreshold)

		var infos []accounts.QuotaFundInfo
		var err error
		// FLAG-COHERENCE FIX (2026-11-30, T-Pulse RED "Indexd-Funding"): must branch on the
		// SAME condition FundAccounts/FundPools actually fund under (funding.go:376,514) --
		// host.HasPoolSupport() && !cm.poolFundingDisabled -- not on HasPoolSupport() alone.
		// Previously this sized pool-capable hosts via PoolFundingInfo/pool targets even while
		// poolFundingDisabled=true forced them onto the AccountFundingInfo/FundAccounts fallback
		// path for the actual funding -- the computed TARGET and the actual FUNDED amount were
		// using two different sizing models for the same host. Pulse: 60 funding error lines/2h,
		// all on one pool-capable host, consistent with this mismatch.
		if host.HasPoolSupport() && !cm.poolFundingDisabled {
			infos, err = cm.accounts.PoolFundingInfo(threshold)
		} else {
			infos, err = cm.accounts.AccountFundingInfo(threshold)
		}
		if err != nil {
			return types.ZeroCurrency, err
		}
		for _, info := range infos {
			sumActive += info.Active
		}
	}

	var target types.Currency
	// TESSERA FORK (2026-11-09) -- Sonnet packet "prefund $0.01/bag":
	// customer accounts/pools now size to a flat $0.01/offer_n target
	// instead of the byte-derived HostFundTarget/HostReadFundTarget. The
	// target no longer depends on read-vs-write/full-storage state, so
	// upload and full-storage counts are just summed together. A stale
	// SC/USD rate contributes zero for customer quotas (fail closed, same
	// as FundAccounts/FundPools) -- minAllowance below still floors the
	// contract's allowance.
	rate, rateOK := cm.scUSDRate()
	var perHostTarget types.Currency
	if rateOK {
		perHostTarget = cm.customerHostFundTarget(rate)
	}
	target = target.Add(perHostTarget.Mul64(sumActive))

	// service accounts
	target = target.Add(accounts.HostFundTarget(host, serviceAccountFundTargetBytes).Mul64(uint64(len(cm.accounts.ServiceAccounts(host.PublicKey)))))

	if target.Cmp(minAllowance) < 0 {
		target = minAllowance
	}

	return target, nil
}

// plannedFundBatch is one account-shaped decision: a group of accounts at a
// specific host that should be funded to a specific target. The storage-state
// split (upload vs full-storage) is preserved as separate batches, exactly as
// before the split, even though both currently resolve to the same flat
// target (see customerHostFundTarget).
type plannedFundBatch struct {
	quotaKey string // for logging only
	accs     []accounts.HostAccount
	target   types.Currency
}

// FundingPlan is the account-shaped output of PlanAccounts: every (account,
// host) pair that should be funded this cycle, in execution order, grouped by
// host. FundAccounts (the execute-by-host phase) only consumes this -- it
// performs no eligibility, pause, or ceiling decisions of its own. The
// captured rate is carried along so spend is settled at the rate the plan was
// built with, even if the rate goes stale mid-pass.
type FundingPlan struct {
	byHost map[types.PublicKey][]plannedFundBatch
	rate   float64
	rateOK bool
}

// PlanAccounts is the single account-shaped planning pass for customer/legacy
// account funding. It runs once per funding cycle, before any host
// iteration -- callers must not invoke it from inside a per-host loop.
//
// It consumes the product-owned flags Tessera already writes and
// reimplements neither: funding_paused (filtered inside AccountsForFunding's
// own SQL) and fundable_set_over_ceiling (enforceFundableSetCeiling, below).
// It does not consume eligible_to_fund: that flag lives on hostfilter's
// fleet.entitlements table, a different service and database, gating a
// separate first-bag "post-payment blast" trigger that is not part of this
// indexd funding pass -- see the report for this packet.
//
// TESSERA FORK (2026-11-25) -- "planner-by-account then execute-by-host"
// (Sonnet packet, Money 15): extracted from FundAccounts, which used to do
// this fetch+split+ceiling work inside the per-host goroutine, once per
// host, every pass. No funding math changed here: the flat
// customerHostFundTarget, the upload/full-storage split, and the
// ceiling-deferral bookkeeping are byte-for-byte the same as before --
// only WHEN they run moved (once upfront, not once per host).
func (cm *ContractManager) PlanAccounts(ctx context.Context, hostKeys []types.PublicKey, quotas []accounts.Quota, log *zap.Logger) (*FundingPlan, error) {
	plan := &FundingPlan{byHost: make(map[types.PublicKey][]plannedFundBatch)}
	plan.rate, plan.rateOK = cm.scUSDRate()

	// TESSERA FORK (2026-11-09) -- Sonnet packet "prefund $0.01/bag": the
	// customer-account target is now a flat $0.01/offer_n figure converted
	// to SC via the SC/USD rate, not a byte-derived, host-priced target.
	// There is no price-based fallback anymore, so a stale/unavailable rate
	// makes the target zero for EVERY account (legacy included) and the
	// whole plan comes back empty -- nothing is even fetched, let alone
	// deferred -- not just budget-enforced candidates skipped, as before.
	var fundTarget types.Currency
	if plan.rateOK {
		fundTarget = cm.customerHostFundTarget(plan.rate)
	}
	if fundTarget.IsZero() {
		return plan, nil
	}
	readFundTarget := fundTarget // flat target: no separate read-only sizing

	threshold := time.Now().Add(-accounts.AccountActivityThreshold)
	for _, hostKey := range hostKeys {
		for _, quota := range quotas {
			var exhausted bool
			var excludeKeys []types.PublicKey // accounts already collected on an earlier page of THIS pass; see AccountsForFunding
			for !exhausted {
				accs, err := cm.accounts.AccountsForFunding(hostKey, quota.Key, threshold, accounts.AccountFundBatch, excludeKeys)
				if err != nil {
					return nil, fmt.Errorf("failed to fetch accounts for funding: %w", err)
				} else if len(accs) < accounts.AccountFundBatch {
					exhausted = true
				}
				if len(accs) == 0 {
					break
				}
				for _, acc := range accs {
					excludeKeys = append(excludeKeys, types.PublicKey(acc.AccountKey))
				}

				// split accounts by storage state
				var uploadAccs, fullStorageAccs []accounts.HostAccount
				for _, acc := range accs {
					if acc.FullStorage {
						fullStorageAccs = append(fullStorageAccs, acc)
					} else {
						uploadAccs = append(uploadAccs, acc)
					}
				}

				for _, batch := range []struct {
					accs   []accounts.HostAccount
					target types.Currency
				}{
					{uploadAccs, fundTarget},
					{fullStorageAccs, readFundTarget},
				} {
					if len(batch.accs) == 0 || batch.target.IsZero() {
						continue
					}

					// TESSERA FORK (2026-11-09) -- Sonnet packet "deprecate
					// balance-capped headroom". The Money-10 per-deposit USD
					// reservation (split/shrink/defer by funding_budget_usd)
					// is gone: every account in this batch is funded to the
					// full per-host target. The only remaining bound is a
					// flat, non-balance-derived safety ceiling on how large
					// one account's fundable set (seed UNION holding hosts)
					// may grow -- "almost never binds except on error" (the
					// fundable-set gate above already keeps a healthy
					// account near offer_n (~40) + its holding-host count).
					full, deferred := cm.enforceFundableSetCeiling(ctx, batch.accs, log)
					if len(deferred) > 0 {
						now := time.Now()
						for i := range deferred {
							deferred[i].NextFund = now.Add(accounts.AccountFundInterval)
							if !deferred[i].Existing {
								deferred[i].ConsecutiveFailedFunds = 1
							}
						}
						if err := cm.accounts.UpdateHostAccounts(deferred); err != nil {
							return nil, fmt.Errorf("failed to defer accounts over the fundable-set safety ceiling: %w", err)
						}
					}
					if len(full) == 0 {
						continue
					}
					plan.byHost[hostKey] = append(plan.byHost[hostKey], plannedFundBatch{quotaKey: quota.Key, accs: full, target: batch.target})
				}
			}
		}
	}
	return plan, nil
}

// FundAccounts executes the account-shaped plan produced by PlanAccounts for
// one host. For hosts that support pools, FundPools is normally used instead
// -- but if pool funding has been disabled (poolFundingDisabled, see
// WithPoolFundingDisabled), FundPools is a permanent no-op, so skipping
// pool-capable hosts here would silently stop funding them via EITHER path.
// In that case fall back to this ordinary per-key path for pool-capable
// hosts too. This does not re-enable pool funding; it only keeps
// account_hosts funding alive when pools are off.
//
// FundAccounts makes no eligibility, pause, or ceiling decisions -- those
// were already made by PlanAccounts. The only account-shaped work left here
// is settling the ACTUAL RPC result (deposits/funded/drained), which cannot
// be known before the host is actually dialed.
func (cm *ContractManager) FundAccounts(ctx context.Context, host hosts.Host, contractIDs []types.FileContractID, plan *FundingPlan, log *zap.Logger) error {
	batches := plan.byHost[host.PublicKey]
	if len(contractIDs) == 0 {
		log.Debug("no contracts provided")
		return nil
	} else if host.Blocked {
		log.Debug("host is blocked")
		return nil
	} else if !host.Usability.UsableForServicing() {
		// TESSERA FORK (2026-11-27): UsableForServicing, not Usable --
		// funding an existing contract shouldn't require AcceptingContracts.
		// This check is normally unreachable since WithScannedHostForServicing
		// already gates on it, but kept as defense in depth for any other
		// caller.
		//
		// THIS IS THE ONLY GATE -- funding never reads fleet.pair_state.tier
		// (confirmed 2026-11-28, Money-Funding/account-248 investigation).
		// A host WRVM has demoted to tier='suspended' keeps being funded as
		// long as IT independently passes this check: suspension is about
		// write-race eligibility (dataplane/poolpolicy/poolpolicy.py rule 2
		// -- "demotion is not eviction, keeps its data"), not payment
		// entitlement. A suspended-but-serveable host's nonzero deposit is
		// correct, not a bug; only a host that ALSO fails this technical
		// check (unrevisable contract, expired allowance, stale proof
		// height) should ever show zero deposit. Don't add a pair_state
		// join here to "fix" that -- see poolpolicy.py's rule 2 for the
		// WRVM-side half of this story. Same gate, same reasoning, at
		// FundServiceAccounts and FundPools below.
		log.Debug("host is not usable for servicing")
		return nil
	} else if host.HasPoolSupport() && !cm.poolFundingDisabled {
		return nil
	} else if len(batches) == 0 {
		return nil
	}

	rate, rateOK := plan.rate, plan.rateOK
	for _, batch := range batches {
		// TESSERA FORK (2026-11-09) -- Sonnet packet "prefund $0.01/bag":
		// the old per-batch "!rateOK -> skip only Enforced accounts" filter
		// is removed. PlanAccounts already returns an empty plan when the
		// rate is unavailable, so this loop is never reached with a stale
		// rate.
		reserved := make(map[types.PublicKey]float64) // kept empty: no reservations are made anymore

		// Safeguard (see WithMaxClientAccountFundTargetUSD): bound the per-
		// (account,host) top-up target before it's ever sent to a host,
		// regardless of what PlanAccounts/ContractFundTarget computed. Zero
		// limit (Indexd's default) disables this entirely. This is a last
		// gate, not a planning decision -- it catches an error anywhere
		// upstream, not just a specific known failure mode. The limit is
		// USD and converted at the plan's rate, the same rate the target
		// itself was derived from, so the two stay in the same unit.
		target := batch.target
		if limitUSD := cm.maxClientAccountFundTargetUSD; limitUSD > 0 {
			if !rateOK || rate <= 0 {
				// Fail closed: without a rate the ceiling cannot be
				// expressed in SC. PlanAccounts already returns an empty
				// plan in this case, so this is defense in depth.
				log.Warn("skipping client account funding: no SC/USD rate for the safeguard limit",
					zap.Stringer("hostKey", host.PublicKey))
				continue
			}
			limit := siacoinsFromUSD(limitUSD, rate)
			if target.Cmp(limit) > 0 {
				log.Warn("clamping client account fund target to safeguard limit",
					zap.Stringer("hostKey", host.PublicKey),
					zap.Stringer("wanted", target),
					zap.Stringer("limit", limit),
					zap.Float64("limitUSD", limitUSD),
					zap.Float64("scUSD", rate))
				target = limit
			}
		}
		groups := []fundGroup{{accs: batch.accs, target: target}}
		for gi, g := range groups {
			if len(g.accs) == 0 {
				continue
			}
			deposits, funded, drained, err := func() (map[types.PublicKey]types.Currency, int, int, error) {
				// Packet "independent pools + resource tracker"
				// (2026-11-11, Money 12), requirement 3: bound each
				// dial to this host so one hung connection cannot run
				// past dialTimeout, regardless of how large the outer
				// fundTimeout (2m, set by the maintenance loop around
				// the whole per-host batch) is. No DB transaction is
				// open while this call runs -- deposits/spend are
				// persisted afterward, in their own transactions.
				dialCtx, cancel := context.WithTimeout(ctx, dialTimeout)
				defer cancel()
				return cm.accountFunder.FundAccounts(dialCtx, host, contractIDs, g.accs, g.target, log)
			}()
			if err != nil {
				for _, rest := range groups[gi:] {
					cm.releaseAccountReservations(ctx, rest.accs, reserved, log)
				}
				return fmt.Errorf("failed to fund accounts: %w", err)
			}

			// record deposits and spend before the bookkeeping
			// updates below: the deposit already happened, so a
			// failure in UpdateFundedAccounts/UpdateHostAccounts must
			// not drop it
			if len(deposits) > 0 {
				if err := cm.accounts.RecordAccountDeposits(ctx, host.PublicKey, deposits); err != nil {
					log.Error("failed to record account deposits", zap.Stringer("hostKey", host.PublicKey), zap.Error(err))
				}
			}
			if rateOK {
				cm.settleAccountFundingSpend(ctx, g.accs, funded, deposits, rate, reserved, log)
			}

			accounts.UpdateFundedAccounts(g.accs, funded, cm.maxAccountFundingBackoff)
			if err := cm.accounts.UpdateHostAccounts(g.accs); err != nil {
				for _, rest := range groups[gi+1:] {
					cm.releaseAccountReservations(ctx, rest.accs, reserved, log)
				}
				return fmt.Errorf("failed to update accounts: %w", err)
			}

			// TESSERA FORK (2026-11-25) -- Sonnet packet "WRVM-pattern
			// last_used / fundable durable fix": a successful fund is
			// real evidence the account is active, independent of
			// whether it ever calls indexd's signed HTTP API (see
			// contracts.AccountManager.TouchAccountsLastUsed doc).
			// Best-effort: a failure here must not undo the deposit or
			// the bookkeeping above, which already happened and were
			// already persisted.
			if funded > 0 {
				keys := make([]types.PublicKey, 0, funded)
				for _, acc := range g.accs[:funded] {
					keys = append(keys, types.PublicKey(acc.AccountKey))
				}
				if err := cm.accounts.TouchAccountsLastUsed(ctx, keys); err != nil {
					log.Error("failed to refresh account activity after funding", zap.Error(err))
				}
			}

			contractIDs = contractIDs[drained:]
			if len(contractIDs) == 0 {
				for _, rest := range groups[gi+1:] {
					cm.releaseAccountReservations(ctx, rest.accs, reserved, log)
				}
				log.Debug("not all accounts could be funded, no more contracts available", zap.String("quota", batch.quotaKey))
				return nil
			}
		}
	}

	return nil
}

// FundServiceAccounts funds service accounts on any host.
func (cm *ContractManager) FundServiceAccounts(ctx context.Context, host hosts.Host, contractIDs []types.FileContractID, log *zap.Logger) error {
	if len(contractIDs) == 0 {
		log.Debug("no contracts provided")
		return nil
	} else if host.Blocked {
		log.Debug("host is blocked")
		return nil
	} else if !host.Usability.UsableForServicing() {
		// TESSERA FORK (2026-11-27): UsableForServicing, not Usable --
		// funding an existing contract shouldn't require AcceptingContracts.
		// This check is normally unreachable since WithScannedHostForServicing
		// already gates on it, but kept as defense in depth for any other
		// caller.
		//
		// Funding never reads fleet.pair_state.tier, by design -- see the
		// full note on this same check in FundAccounts above.
		log.Debug("host is not usable for servicing")
		return nil
	}

	// fund service accounts
	serviceAccounts := cm.accounts.ServiceAccounts(host.PublicKey)
	if len(serviceAccounts) > 0 {
		fundTarget := accounts.HostFundTarget(host, serviceAccountFundTargetBytes)
		// Packet "independent pools + resource tracker" (2026-11-11, Money
		// 12), requirement 3: bound this dial too -- see the comment on the
		// equivalent FundAccounts call site.
		dialCtx, cancel := context.WithTimeout(ctx, dialTimeout)
		_, funded, _, err := cm.accountFunder.FundAccounts(dialCtx, host, contractIDs, serviceAccounts, fundTarget, log)
		cancel()
		if err != nil {
			return fmt.Errorf("failed to fund service accounts: %w", err)
		}

		if err := cm.accounts.UpdateServiceAccounts(serviceAccounts[:funded], fundTarget); err != nil {
			cm.log.Warn("failed to update service account balances", zap.Error(err))
		}
	}
	return nil
}

// FundPools attempts to fund all pools for the given host key. It does so
// using the provided contract IDs, which are used in the order they're given.
// Only hosts that support pools (>= 5.1.0) are funded.
//
// *** TESSERA DOES NOT FUND HOST POOL ACCOUNTS. THIS IS DEAD CODE IN
// PRODUCTION, BY PRODUCT DESIGN, NOT BY ACCIDENT. ***
// Funding client (customer/legacy/service) accounts only is foundational
// to the Tessera product -- every Tessera client is per_action, never
// pool-based. cm.poolFundingDisabled defaults to true in this fork
// specifically so this function returns immediately below, every call,
// forever, independent of SC/USD rate, host version, quotas, or anything
// else. Do not re-enable without an explicit packet, and do not infer from
// this function's existence, its doc comment above, or any upstream
// siastorage behavior that pools are actually funded here -- they are not.
func (cm *ContractManager) FundPools(ctx context.Context, host hosts.Host, contractIDs []types.FileContractID, quotas []accounts.Quota, log *zap.Logger) error {
	if cm.poolFundingDisabled {
		// Short-circuit, per packet sonnet-packet-stop-pool-funding-2026-10-28.md:
		// all Tessera clients are intentionally non-pool, so replenishing
		// pools is pure waste. The code path below (and AttachPools,
		// pool_attachments, etc.) is left intact and inert.
		log.Debug("pool funding disabled, skipping")
		return nil
	}
	if !host.HasPoolSupport() {
		log.Debug("host does not support pools", zap.Stringer("version", host.Settings.ProtocolVersion))
		return nil
	} else if len(contractIDs) == 0 {
		log.Debug("no contracts provided")
		return nil
	} else if host.Blocked {
		log.Debug("host is blocked")
		return nil
	} else if !host.Usability.UsableForServicing() {
		// TESSERA FORK (2026-11-27): UsableForServicing, not Usable --
		// funding an existing contract shouldn't require AcceptingContracts.
		// This check is normally unreachable since WithScannedHostForServicing
		// already gates on it, but kept as defense in depth for any other
		// caller.
		//
		// Funding never reads fleet.pair_state.tier, by design -- see the
		// full note on this same check in FundAccounts above.
		log.Debug("host is not usable for servicing")
		return nil
	}

	threshold := time.Now().Add(-accounts.AccountActivityThreshold)

	// TESSERA FORK (2026-11-09) -- Sonnet packet "prefund $0.01/bag": same
	// flat $0.01/offer_n target as FundAccounts, converted via the SC/USD
	// rate -- see the comment there. This function is currently dead code
	// (pool funding is globally disabled, see poolFundingDisabled) but kept
	// consistent in case it is ever re-enabled.
	rate, rateOK := cm.scUSDRate()
	var fundTarget, readFundTarget types.Currency
	if rateOK {
		fundTarget = cm.customerHostFundTarget(rate)
		readFundTarget = fundTarget
	}
OUTER:
	for _, quota := range quotas {
		if fundTarget.IsZero() && readFundTarget.IsZero() {
			continue
		}

		var exhausted bool
		for !exhausted {
			pools, err := cm.accounts.PoolsForFunding(host.PublicKey, quota.Key, threshold, proto.MaxAccountBatchSize)
			if err != nil {
				return fmt.Errorf("failed to fetch pools for funding: %w", err)
			} else if len(pools) < proto.MaxAccountBatchSize {
				exhausted = true
			}
			if len(pools) == 0 {
				break
			}

			// split pools by storage state
			var uploadPools, fullStoragePools []accounts.HostPool
			for _, p := range pools {
				if p.FullStorage {
					fullStoragePools = append(fullStoragePools, p)
				} else {
					uploadPools = append(uploadPools, p)
				}
			}

			for _, batch := range []struct {
				pools  []accounts.HostPool
				target types.Currency
			}{
				{uploadPools, fundTarget},
				{fullStoragePools, readFundTarget},
			} {
				if len(batch.pools) == 0 || batch.target.IsZero() {
					continue
				}

				batchPools := batch.pools
				// TESSERA FORK (2026-11-09) -- Sonnet packet "prefund
				// $0.01/bag": same removal as FundAccounts -- this filter
				// could never fire anymore, see the comment there.

				deposits, funded, drained, err := cm.accountFunder.FundPools(ctx, host, contractIDs, batchPools, batch.target, log)
				if err != nil {
					return fmt.Errorf("failed to fund pools: %w", err)
				}

				// record spend before the bookkeeping updates below: the
				// deposit already happened, so a failure in
				// UpdateFundedPools/UpdateHostPools must not drop it
				if rateOK {
					cm.recordPoolFundingSpend(ctx, batchPools[:funded], deposits, rate, log)
				}

				accounts.UpdateFundedPools(batchPools, funded, cm.maxAccountFundingBackoff)
				if err := cm.accounts.UpdateHostPools(batchPools); err != nil {
					return fmt.Errorf("failed to update pools: %w", err)
				}

				contractIDs = contractIDs[drained:]
				if len(contractIDs) == 0 {
					log.Debug("not all pools could be funded, no more contracts available", zap.String("quota", quota.Key))
					break OUTER
				}
			}
		}
	}

	return nil
}

// fundGroup is a set of accounts funded with one target.
type fundGroup struct {
	accs   []accounts.HostAccount
	target types.Currency
}

// siacoinsFromUSD converts usd to hastings at rate (USD per SC), rounding
// down. Non-positive or non-finite inputs return zero.
func siacoinsFromUSD(usd, rate float64) types.Currency {
	sc := usd / rate
	if !(usd > 0) || !(rate > 0) || math.IsInf(sc, 0) || math.IsNaN(sc) {
		return types.ZeroCurrency
	}
	f := new(big.Float).Mul(big.NewFloat(sc), new(big.Float).SetInt(types.Siacoins(1).Big()))
	i, _ := f.Int(nil)
	if i.Sign() <= 0 || i.BitLen() > 128 {
		return types.ZeroCurrency
	}
	lo := new(big.Int).And(i, new(big.Int).SetUint64(math.MaxUint64)).Uint64()
	hi := new(big.Int).Rsh(i, 64).Uint64()
	return types.NewCurrency(lo, hi)
}

// accountFundingSafetyCeilingHosts is the flat, non-balance-derived error
// bound from the "deprecate balance-capped headroom" packet (2026-11-09):
// an account's effective fundable set (seed UNION holding hosts) is not
// expected to exceed offer_n (an operator-tunable knob, ~40 as of the recon
// report REPORT-good-to-fund-hosts-recon-2026-11-09.md) plus however many
// hosts hold its data. 2000 is ~50x that normal ceiling -- reachable only by a
// clear bug (e.g. a runaway seeding loop) or a deliberate test, never by
// ordinary account growth.
const accountFundingSafetyCeilingHosts = 2000

// enforceFundableSetCeiling replaces the Money-10 balance-capped reservation
// (deprecated 2026-11-09): every account is funded to the full per-host
// target; the only remaining bound is accountFundingSafetyCeilingHosts,
// checked per account regardless of budget-enforcement status. An account at
// or over the ceiling is deferred and logged loudly, never silently
// under-funded to a partial target.
//
// Packet "fundable-set ceiling is a CPU storm" (2026-11-10): accs is one row
// PER (account, host) -- see accounts.HostAccount's own doc comment -- so
// this loop runs once per host, not once per account. It used to call the
// ~100k-row FundableSetSize query that many times per pass for the SAME
// account (e.g. 346x for a 346-host account, ~220ms each, on an unchanged
// value every single pass); it now reads FundableSetOverCeiling, an O(1)
// indexed boolean on the accounts row, refreshed only by the writes that
// can actually grow a fundable set (AddFundableHosts,
// RefreshFundableSetCeilingFlagForSlab) -- never by funding a host.
func (cm *ContractManager) enforceFundableSetCeiling(ctx context.Context, accs []accounts.HostAccount, log *zap.Logger) (full, deferred []accounts.HostAccount) {
	for _, acc := range accs {
		key := types.PublicKey(acc.AccountKey)
		over, err := cm.accounts.FundableSetOverCeiling(ctx, key)
		if err != nil {
			log.Warn("failed to check fundable-set safety ceiling, funding anyway", zap.Stringer("accountKey", key), zap.Error(err))
			full = append(full, acc)
			continue
		}
		if over {
			log.Error("account's fundable set exceeds the safety ceiling, deferring",
				zap.Stringer("accountKey", key), zap.Int("ceiling", accountFundingSafetyCeilingHosts))
			deferred = append(deferred, acc)
			continue
		}
		full = append(full, acc)
	}
	return
}

// releaseAccountReservations returns the reservations of accounts that were
// not funded to their budget.
func (cm *ContractManager) releaseAccountReservations(ctx context.Context, accs []accounts.HostAccount, reserved map[types.PublicKey]float64, log *zap.Logger) {
	for _, acc := range accs {
		key := types.PublicKey(acc.AccountKey)
		r, ok := reserved[key]
		if !ok {
			continue
		}
		delete(reserved, key)
		if err := cm.accounts.SettleAccountFundingReservation(ctx, key, r, 0); err != nil {
			log.Error("failed to release account funding reservation",
				zap.Stringer("accountKey", key), zap.Float64("usd", r), zap.Error(err))
		}
	}
}

// settleAccountFundingSpend settles the reservations of a funded group: the
// first funded accounts are charged the USD value of their deposit at the
// captured rate, the rest are refunded. An enforced account without a
// reservation falls back to recording its deposit as spend.
func (cm *ContractManager) settleAccountFundingSpend(ctx context.Context, accs []accounts.HostAccount, funded int, deposits map[types.PublicKey]types.Currency, rate float64, reserved map[types.PublicKey]float64, log *zap.Logger) {
	for i, acc := range accs {
		if !acc.Enforced {
			continue
		}
		key := types.PublicKey(acc.AccountKey)
		var usd float64
		if i < funded {
			usd = deposits[key].Siacoins() * rate
		}
		r, ok := reserved[key]
		if !ok {
			if usd > 0 {
				cm.recordAccountFundingSpend(ctx, []accounts.HostAccount{acc}, deposits, rate, log)
			}
			continue
		}
		delete(reserved, key)
		if err := cm.accounts.SettleAccountFundingReservation(ctx, key, r, usd); err != nil {
			log.Error("failed to settle account funding spend",
				zap.Stringer("accountKey", key), zap.Float64("reservedUsd", r), zap.Float64("usd", usd), zap.Error(err))
		}
	}
}

// recordAccountFundingSpend converts the deposits returned for the funded
// budget-enforced accounts to USD at the given (captured) rate and atomically
// adds them to each account's funding spend. Legacy accounts and accounts that
// received no deposit are skipped. Failures are logged at error level: the
// deposit already happened, so a lost spend record must be visible.
func (cm *ContractManager) recordAccountFundingSpend(ctx context.Context, accs []accounts.HostAccount, deposits map[types.PublicKey]types.Currency, rate float64, log *zap.Logger) {
	for _, acc := range accs {
		if !acc.Enforced {
			continue
		}
		key := types.PublicKey(acc.AccountKey)
		if usd := deposits[key].Siacoins() * rate; usd > 0 {
			if err := cm.accounts.AddAccountFundingSpend(ctx, key, usd); err != nil {
				log.Error("failed to record account funding spend",
					zap.Stringer("accountKey", key), zap.Float64("usd", usd), zap.Error(err))
			}
		}
	}
}

// recordPoolFundingSpend converts the deposits returned for the funded
// budget-enforced pools to USD at the given (captured) rate and atomically
// adds them to the spend of the budget-enforced accounts on each pool's
// connect key. Legacy pools and pools that received no deposit are skipped.
// Failures are logged at error level: the deposit already happened, so a lost
// spend record must be visible.
func (cm *ContractManager) recordPoolFundingSpend(ctx context.Context, pools []accounts.HostPool, deposits map[types.PublicKey]types.Currency, rate float64, log *zap.Logger) {
	for _, pool := range pools {
		if !pool.Enforced {
			continue
		}
		key := pool.PoolKey.PublicKey()
		if usd := deposits[key].Siacoins() * rate; usd > 0 {
			if err := cm.accounts.AddPoolFundingSpend(ctx, key, usd); err != nil {
				log.Error("failed to record pool funding spend",
					zap.Stringer("poolKey", key), zap.Float64("usd", usd), zap.Error(err))
			}
		}
	}
}
