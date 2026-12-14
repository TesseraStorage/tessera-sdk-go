package contracts

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"go.sia.tech/core/types"
	"go.sia.tech/indexd/accounts"
	"go.sia.tech/indexd/hosts"
	"go.uber.org/zap"
)

func (cm *ContractManager) performContractMaintenance(ctx context.Context, log *zap.Logger) error {
	// fetch settings and determine if maintenance is supposed to run
	settings, err := cm.store.MaintenanceSettings()
	if err != nil {
		return fmt.Errorf("failed to fetch settings for contract maintenance: %w", err)
	} else if !settings.Enabled {
		log.Debug("contract maintenance is disabled, skipping")
		return nil
	}

	blockHeight := cm.chain.TipState().Index.Height

	// block bad hosts we have contracts with
	if err := cm.blockBadHosts(ctx); err != nil {
		return fmt.Errorf("failed to block bad hosts: %w", err)
	}

	// renew any good contracts within their renew window
	if err := cm.performContractRenewals(ctx, settings.Period, settings.RenewWindow, log.Named("renew")); err != nil {
		return fmt.Errorf("failed to renew contracts: %w", err)
	}

	// mark any contracts too close to their expiration height as bad
	if err := cm.store.MarkUnrenewableContractsBad(blockHeight + settings.RenewWindow/2); err != nil {
		return fmt.Errorf("failed to mark unrenewable contracts bad: %w", err)
	}

	// form new contracts until there are enough good contracts to use
	if err := cm.performContractFormation(ctx, settings, blockHeight, log.Named("maintenance")); err != nil {
		return fmt.Errorf("failed to form contracts: %w", err)
	}

	// rebroadcast revisions for all good contracts
	if err := cm.performBroadcastContractRevisions(ctx, log); err != nil {
		return fmt.Errorf("failed to broadcast contract revisions: %w", err)
	}

	return nil
}

// PerformAccountFunding runs one funding pass: fetch hosts that need
// funding, fetch quotas, plan account-funding targets, then execute the
// plan per host (service accounts, legacy/customer accounts). Exported so
// fundingd (cmd/fundingd) can call the exact same planner/executor Indexd
// uses -- see WithAccountFundingDisabled for the cutover flag that stops
// Indexd's own maintenance loop from calling this concurrently.
//
// *** TESSERA DOES NOT FUND HOST POOL ACCOUNTS. ***
// This is foundational product law, not an implementation detail: every
// Tessera client is per_action, pools are permanently off
// (WithPoolFundingDisabled, default true in this fork -- see that doc
// comment for the full standing rule), and this function only ever moves
// SC into CLIENT accounts (service accounts + legacy/customer accounts).
// FundPools is still called below for defense-in-depth on any host that
// somehow reports pool support, but it is a hard no-op by product design,
// unconditionally, regardless of SC/USD rate, host version, or anything
// else computed in this pass. Any log line, comment, or report that talks
// about "pools" being funded, skipped-due-to-rate, or otherwise
// participating in this pass is describing dead code, not real behavior --
// do not read pool-shaped wording here as evidence pools matter.
func (cm *ContractManager) PerformAccountFunding(ctx context.Context, log *zap.Logger) error {
	return cm.performAccountFunding(ctx, log)
}

func (cm *ContractManager) performAccountFunding(ctx context.Context, log *zap.Logger) error {
	start := time.Now()

	// Customer/legacy accounts cannot be priced without a fresh SC/USD rate
	// (flat $0.01/offer_n target, see PlanAccounts); the funding methods
	// fail closed and only fund service accounts (which are byte-priced,
	// not rate-gated) when the rate is unavailable. The warning is logged
	// once per pass. This has NOTHING to do with pools -- pools are never
	// funded by this process at all, rate available or not (see the banner
	// on PerformAccountFunding above).
	if _, ok := cm.scUSDRate(); !ok {
		log.Warn("SC/USD rate unavailable: customer/legacy accounts will not be funded this pass (service accounts unaffected; pools are never funded, see PerformAccountFunding)")
	}

	// fetch hosts
	hostsToFund, err := cm.hosts.HostsForFunding(ctx)
	if err != nil {
		return fmt.Errorf("failed to fetch hosts for account funding: %w", err)
	}

	// TODOs item 1b (2026-12-01): publish the same active-account/pool
	// aggregate ContractFundTarget used to read directly, so indexd can
	// size contract allowances from this table instead (see
	// WithActiveFundCountProvider). This process (fundingd in practice --
	// indexd has no funding loop of its own as of item 1a) computes the
	// sum once per pass and upserts it for every host currently known to
	// need funding attention. Best-effort: a failure here must not abort
	// the real funding pass below -- indexd's own fallback (minAllowance
	// on a stale/missing row) covers a missed publish.
	if activeInfos, err := cm.accounts.AccountFundingInfo(time.Now().Add(-accounts.AccountActivityThreshold)); err != nil {
		log.Warn("failed to compute active fund count for publishing", zap.Error(err))
	} else {
		var sumActive uint64
		for _, info := range activeInfos {
			sumActive += info.Active
		}
		if err := cm.store.UpsertHostFundTargets(ctx, hostsToFund, sumActive); err != nil {
			log.Warn("failed to publish host fund targets", zap.Error(err))
		}
	}

	// fetch quotas
	quotas, err := cm.accounts.Quotas(ctx, 0, math.MaxInt)
	if err != nil {
		return fmt.Errorf("failed to fetch quotas: %w", err)
	}

	// TESSERA FORK (2026-11-25) -- "planner-by-account then execute-by-host"
	// (Sonnet packet, Money 15): fetch each host's contracts concurrently
	// first (host-shaped, not an account decision -- same call, same
	// concurrency, and same per-host fundTimeout budget as before, just
	// moved a half-step earlier). A host with no contracts never had its
	// accounts fetched/ceiling-checked in the old per-host code either (it
	// was gated by `if len(contractIDs) > 0`); only hosts that actually
	// have contracts are passed into PlanAccounts, so the single upfront
	// planning pass does not balloon into querying every known host's
	// account list regardless of whether it can be funded this cycle.
	type hostContracts struct {
		hostKey     types.PublicKey
		contractIDs []types.FileContractID
	}
	contractsCh := make(chan hostContracts, len(hostsToFund))
	var fetchWg sync.WaitGroup
	for _, hk := range hostsToFund {
		fetchWg.Add(1)
		go func(hostKey types.PublicKey) {
			defer fetchWg.Done()
			contractIDs, err := cm.store.ContractsForFunding(hostKey, 10)
			if err != nil {
				log.Error("failed to fetch contracts for funding", zap.Stringer("hostKey", hostKey), zap.Error(err))
				return
			}
			contractsCh <- hostContracts{hostKey, contractIDs}
		}(hk)
	}
	fetchWg.Wait()
	close(contractsCh)

	hostContractIDs := make(map[types.PublicKey][]types.FileContractID, len(hostsToFund))
	var plannableHosts []types.PublicKey
	for hc := range contractsCh {
		hostContractIDs[hc.hostKey] = hc.contractIDs
		if len(hc.contractIDs) > 0 {
			plannableHosts = append(plannableHosts, hc.hostKey)
		}
	}

	// TESSERA FORK (2026-11-25) -- all account-shaped decisions (which
	// accounts need funding, at what target, deferred-by-ceiling or not)
	// happen once here, before any host iteration. The host loop below
	// only executes this plan; see PlanAccounts/FundAccounts for the
	// account-shaped work that used to live inside the per-host goroutine.
	plan, err := cm.PlanAccounts(ctx, plannableHosts, quotas, log)
	if err != nil {
		return fmt.Errorf("failed to plan account funding: %w", err)
	}

	// fund accounts on all hosts
	//
	// TESSERA FORK (2026-11-29, fundingd build review): bounded by
	// fundingDialConcurrency (default 16, see WithFundingDialConcurrency).
	// Each goroutine below does a live RHP4 dial (WithScannedHostForServicing
	// -> ScanHost when prices are stale, plus AttachPools' RPCReplenishPools)
	// -- the funding/advisory-lock DB pools only bound DB work, not RHP4
	// dial concurrency, so without this semaphore all of hostsToFund (e.g.
	// 297) could dial simultaneously. This is the semaphore Director's
	// fundingd-build review required ("pool-size throttling is not a
	// substitute for a worker semaphore").
	sem := make(chan struct{}, cm.fundingDialConcurrency)
	var wg sync.WaitGroup
	for _, hk := range hostsToFund {
		wg.Add(1)
		go func(ctx context.Context, hostKey types.PublicKey, log *zap.Logger) {
			ctx, cancel := context.WithTimeout(ctx, fundTimeout)
			defer func() {
				wg.Done()
				cancel()
			}()

			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				return
			}

			// contracts were already fetched above, concurrently, before
			// planning
			contractIDs := hostContractIDs[hostKey]

			// fund accounts
			if len(contractIDs) > 0 {
				// TESSERA FORK (2026-11-27): use WithScannedHostForServicing --
				// funding an existing account/pool on an existing contract
				// shouldn't require the host to be accepting NEW contracts.
				// See FINDINGS-fundability-predicates-audit-2026-11-27.md.
				err := cm.hosts.WithScannedHostForServicing(ctx, hostKey, func(host hosts.Host) error {
					// fund service accounts
					err := cm.FundServiceAccounts(ctx, host, contractIDs, log)
					if err != nil {
						log.Debug("failed to fund service accounts", zap.Error(err))
					}

					// fund account pools
					err = cm.FundPools(ctx, host, contractIDs, quotas, log)
					if err != nil {
						log.Debug("failed to fund account pools", zap.Error(err))
					}

					// fund legacy accounts from the precomputed plan
					err = cm.FundAccounts(ctx, host, contractIDs, plan, log)
					if err != nil {
						log.Debug("failed to fund accounts", zap.Error(err))
					}

					return nil
				})
				if err != nil {
					log.Debug("failed to scan host for funding", zap.Error(err))
				}
			} else {
				log.Debug("no contracts for funding")
			}

			// AttachPools is skipped while pool funding is disabled.
			// STANDING: pool funding disabled is intentional Tessera product
			// law (per_action only; pools off), not incomplete. Do not remove
			// this guard without an explicit packet. See WithPoolFundingDisabled.
			if !cm.poolFundingDisabled {
				if err := cm.AttachPools(ctx, hostKey, log); err != nil {
					log.Debug("failed to attach pools", zap.Error(err))
				}
			}
		}(ctx, hk, log.With(zap.Stringer("hostKey", hk)))
	}
	wg.Wait()

	// Info, not Debug (sonnet-packet-indexd-funding-flag-coherence-2026-11-26.md,
	// residual 2): monitors need to see that a funding pass completed.
	log.Info("funding finished", zap.Duration("duration", time.Since(start)))
	return ctx.Err()
}

// maintenanceLoop performs any background tasks that the contract manager needs
// to perform on contracts
func (cm *ContractManager) maintenanceLoop(ctx context.Context) {
	log := cm.log.Named("maintenance")
	var wg sync.WaitGroup
	defer wg.Wait()

	// NOTE (item 1a, 2026-12-01): this process no longer runs its own
	// account-funding loop at all -- fundingd (cmd/fundingd) is the only
	// process that calls performAccountFunding/PerformAccountFunding now.
	// This used to be a dedicated wg.Go goroutine here, gated by a runtime
	// boolean (contracts.disableAccountFunding) that could be flipped back
	// on by a config edit alone; it is now erased from process
	// construction entirely -- reintroducing it requires writing and
	// reviewing code again. See SCOPE-sonnet-todos-item1a-2026-12-01.md.

	// contract maintenance loop
	wg.Go(func() {
		t := time.NewTicker(cm.maintenanceFrequency)
		defer t.Stop()
		for {
			if !cm.waitUntilSynced(ctx, log) {
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				log.Debug("starting scheduled contract maintenance")
			}
			walletLog := log.Named("wallet")
			if err := cm.performWalletMaintenance(ctx, walletLog); err != nil {
				log.Debug("maintenance failed", zap.Error(err)) // wallet maintenance is best-effort
			}
			maintenanceLog := log.Named("contracts")
			logError(cm.performContractMaintenance(ctx, maintenanceLog), maintenanceLog)
		}
	})

	// remaining maintenance loop
	wg.Go(func() {
		t := time.NewTicker(cm.maintenanceFrequency)
		defer t.Stop()
		for {
			if !cm.waitUntilSynced(ctx, log) {
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				log.Debug("starting scheduled maintenance")
			}

			pruningLog := log.Named("pruning")
			logError(cm.performContractPruning(ctx, pruningLog), pruningLog)
			pinningLog := log.Named("pinning")
			logError(cm.performSectorPinning(ctx, pinningLog), pinningLog)

			unpinnableLog := log.Named("unpinnable")
			threshold := time.Now().Add(-unpinnableSectorThreshold)
			logError(cm.store.MarkSectorsUnpinnable(threshold), unpinnableLog)
			log.Debug("maintenance complete")
		}
	})
}

func (cm *ContractManager) performWalletMaintenance(ctx context.Context, log *zap.Logger) error {
	const maxUTXOs = 250 // cap at 250 UTXOs

	settings, err := cm.store.MaintenanceSettings()
	if err != nil {
		return fmt.Errorf("failed to fetch maintenance settings: %w", err)
	}

	// estimate the number of UTXOs needed per block based
	// on the number of hosts we have a contract with since
	// each contract potentially requires maintenance (renewal, funding, etc).
	hosts, err := cm.hosts.Hosts(ctx, 0, maxUTXOs, hosts.WithActiveContracts(true), hosts.WithUsable(true))
	if err != nil {
		return fmt.Errorf("failed to fetch active contracts: %w", err)
	}

	utxoCount := min(max(len(hosts), int(settings.WantedContracts), 1), maxUTXOs)

	// note: 1KS is arbitrary, but it's a minimum. The actual value depends on
	// the largest UTXO the wallet has. It might be better to make it configurable
	// in a follow-up, but we should see how this performs first.
	//
	// These values mean that only a UTXO >= wanted contracts * 1KS will be
	// split.
	if txn, err := cm.wallet.SplitUTXO(utxoCount, types.Siacoins(1000)); err != nil {
		return fmt.Errorf("failed to split UTXOs: %w", err)
	} else if txn.ID() == (types.TransactionID{}) || len(txn.SiacoinInputs) == 0 || len(txn.SiacoinOutputs) == 0 {
		log.Debug("enough UTXOs present, no split needed")
	} else {
		input := txn.SiacoinInputs[0].Parent.SiacoinOutput.Value
		output := txn.SiacoinOutputs[0].Value
		log.Info("split UTXO for contract funding", zap.Stringer("txnID", txn.ID()), zap.Stringer("fee", txn.MinerFee), zap.Stringer("input", input), zap.Stringer("output", output), zap.Int("created", len(txn.SiacoinOutputs)))
	}

	return nil
}

func logError(err error, log *zap.Logger) {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return
	}
	log.Error("maintenance failed", zap.Error(err))
}
