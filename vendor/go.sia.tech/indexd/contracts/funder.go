package contracts

import (
	"context"
	"errors"
	"time"

	proto "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/coreutils/rhp/v4"
	"go.sia.tech/indexd/accounts"
	"go.sia.tech/indexd/client/v2"
	"go.sia.tech/indexd/hosts"
	"go.uber.org/zap"
)

type (
	// FunderHostClient defines the interface for the funder to interact with the
	// host.
	FunderHostClient interface {
		AttachPools(ctx context.Context, hostKey types.PublicKey, inputs []rhp.PoolAttachInput, validity time.Duration) error
		ReplenishAccounts(ctx context.Context, signer rhp.ContractSigner, chain client.ChainManager, params rhp.RPCReplenishAccountsParams) (rhp.RPCReplenishAccountsResult, error)
		ReplenishPools(ctx context.Context, signer rhp.ContractSigner, chain client.ChainManager, params rhp.RPCReplenishPoolsParams) (rhp.RPCReplenishPoolsResult, error)
	}

	// FundingHealthRecorder feeds the consecutive_funding_misses /
	// last_successful_funding reachability signal (2026-11-30,
	// host-gates-funding-miss) from real RHP4 funding traffic. A miss is only
	// recorded for a TRUE TRANSPORT FAILURE (the host never answered at all,
	// i.e. the error isn't a typed *proto.RPCError) -- a host that answers and
	// declines (ErrNotEnoughStorage, etc.) is a success, not a miss, because it
	// proved it is reachable.
	FundingHealthRecorder interface {
		RecordFundingMiss(ctx context.Context, hostKey types.PublicKey) error
		RecordFundingSuccess(ctx context.Context, hostKey types.PublicKey) error
	}

	// Funder dials a host and replenishes ephemeral accounts and balance pools.
	Funder struct {
		client   FunderHostClient
		locker   *ContractLocker
		signer   rhp.ContractSigner
		chain    ChainManager
		rev      *RevisionManager
		recorder FundingHealthRecorder // may be nil; nil disables the funding-miss signal

		log *zap.Logger
	}
)

// NewFunder creates a new Funder. recorder may be nil, which disables the
// funding-miss reachability signal (e.g. in tests that don't care about it).
func NewFunder(client FunderHostClient, cl *ContractLocker, rev *RevisionManager, signer rhp.ContractSigner, chain ChainManager, recorder FundingHealthRecorder, log *zap.Logger) *Funder {
	return &Funder{
		client:   client,
		locker:   cl,
		signer:   signer,
		chain:    chain,
		rev:      rev,
		recorder: recorder,
		log:      log,
	}
}

// FundAccounts tops up the provided accounts to the target balance using the
// specified contracts in order. The given accounts should not exceed the batch
// size used in the replenish RPC. This method returns a map of the deposits
// the host reported for each funded account key, the number of accounts that
// were funded, and the number of contracts that were drained. The deposits are
// paired positionally with the request slice. Consecutive calls for the same
// host should take this into account and adjust the contract IDs that are being
// passed in.
func (f *Funder) FundAccounts(ctx context.Context, host hosts.Host, contractIDs []types.FileContractID, accs []accounts.HostAccount, target types.Currency, log *zap.Logger) (deposits map[types.PublicKey]types.Currency, funded int, drained int, _ error) {
	// sanity check the input
	if len(accs) > proto.MaxAccountBatchSize {
		return nil, 0, 0, errors.New("too many accounts")
	} else if len(contractIDs) == 0 {
		return nil, 0, 0, errors.New("no contract provided")
	} else if len(accs) == 0 {
		return nil, 0, 0, nil
	}

	deposits = make(map[types.PublicKey]types.Currency)

	// anyHostResponse/sawTransportFailure feed the funding-miss reachability
	// signal: a host that answers at all (success, or a typed RPCError like
	// "not enough storage") proves it's reachable; only a true transport
	// failure with NO host response anywhere in this round counts as a miss.
	var anyHostResponse, sawTransportFailure bool

	// prepare account keys
	accountKeys := make([]proto.Account, len(accs))
	for i, account := range accs {
		accountKeys[i] = account.AccountKey
	}

	// iterate over contracts
	for _, contractID := range contractIDs {
		done, err := func() (bool, error) {
			contractLog := log.With(zap.Stringer("contractID", contractID))

			lc, unlock := f.locker.TryLockContract(contractID)
			if lc == nil {
				contractLog.Debug("ignoring locked contract for funding")
				return false, nil
			}
			defer unlock()

			var res rhp.RPCReplenishAccountsResult
			var err error
			err = f.rev.WithRevision(ctx, lc, func(contract rhp.ContractRevision) (rhp.ContractRevision, proto.Usage, error) {
				if contract.Revision.RenterOutput.Value.Cmp(target) < 0 {
					return rhp.ContractRevision{}, proto.Usage{}, ErrContractInsufficientFunds
				}

				batchSize := int(max(1, min(contract.Revision.RenterOutput.Value.Div(target).Big().Uint64(), proto.MaxAccountBatchSize)))
				maxEnd := min(len(accountKeys), funded+batchSize)
				// execute replenish RPC
				res, err = f.client.ReplenishAccounts(ctx, f.signer, f.chain, rhp.RPCReplenishAccountsParams{
					Accounts: accountKeys[funded:maxEnd],
					Target:   target,
					Contract: contract,
				})
				if err != nil {
					return rhp.ContractRevision{}, proto.Usage{}, err
				}
				// the host reports one deposit per requested account, in
				// request order; pair them with the slice we sent rather than
				// assuming the result is keyed
				for i := 0; i < len(res.Deposits) && funded+i < maxEnd; i++ {
					key := types.PublicKey(accountKeys[funded+i])
					deposits[key] = deposits[key].Add(res.Deposits[i].Amount)
				}
				funded = maxEnd
				return rhp.ContractRevision{
					ID:       contractID,
					Revision: res.Revision,
				}, res.Usage, nil
			})
			if errors.Is(err, ErrContractInsufficientFunds) {
				contractLog.Debug("contract has insufficient funds", zap.Error(err))
				drained++
				return false, nil
			} else if errors.Is(err, ErrContractNotRevisable) {
				contractLog.Debug("contract is not revisable", zap.Error(err)) // sanity check
				drained++
				return false, nil
			} else if err != nil {
				contractLog.Debug("failed to replenish accounts", zap.Error(err))
				// classify: did the host actually answer (even with a typed
				// decline, e.g. "not enough storage"), or did we get nothing
				// back at all? Only the latter is evidence of unreachability.
				var rpcErr *proto.RPCError
				if errors.As(err, &rpcErr) {
					anyHostResponse = true
				} else {
					sawTransportFailure = true
				}
				return false, nil
			} else if res.Revision.RemainingAllowance().Cmp(target) < 0 {
				contractLog.Debug("contract was drained by replenish RPC",
					zap.Stringer("remainingAllowance", res.Revision.RemainingAllowance()),
					zap.Stringer("target", target))
				drained++
				anyHostResponse = true
			} else {
				anyHostResponse = true
			}

			return funded == len(accountKeys), nil
		}()
		if err != nil {
			return nil, 0, 0, err
		} else if done {
			break
		}
	}

	if f.recorder != nil {
		// one aggregate signal per FundAccounts call, not per contract: a host
		// that answered on any contract attempt this round proves reachability
		// even if other contracts on the same host transport-failed.
		var recErr error
		if anyHostResponse {
			recErr = f.recorder.RecordFundingSuccess(ctx, host.PublicKey)
		} else if sawTransportFailure {
			recErr = f.recorder.RecordFundingMiss(ctx, host.PublicKey)
		}
		if recErr != nil {
			log.Debug("failed to record funding health signal", zap.Error(recErr))
		}
	}

	return deposits, funded, drained, nil
}

// AttachPools attaches pools to accounts on the specified host.
func (f *Funder) AttachPools(ctx context.Context, hostKey types.PublicKey, inputs []rhp.PoolAttachInput, validity time.Duration) error {
	return f.client.AttachPools(ctx, hostKey, inputs, validity)
}

// FundPools tops up the provided pools to the target balance using the
// specified contracts in order. It returns a map of the deposits the host
// reported for each funded pool key, the number of pools that were funded, and
// the number of contracts that were drained. The deposits are paired
// positionally with the request slice.
func (f *Funder) FundPools(ctx context.Context, host hosts.Host, contractIDs []types.FileContractID, pools []accounts.HostPool, target types.Currency, log *zap.Logger) (deposits map[types.PublicKey]types.Currency, funded int, drained int, _ error) {
	if len(pools) > proto.MaxAccountBatchSize {
		return nil, 0, 0, errors.New("too many pools")
	} else if len(contractIDs) == 0 {
		return nil, 0, 0, errors.New("no contract provided")
	} else if len(pools) == 0 {
		return nil, 0, 0, nil
	}

	deposits = make(map[types.PublicKey]types.Currency)

	poolKeys := make([]proto.Account, len(pools))
	for i, pool := range pools {
		poolKeys[i] = proto.Account(pool.PoolKey.PublicKey())
	}

	for _, contractID := range contractIDs {
		done, err := func() (bool, error) {
			contractLog := log.With(zap.Stringer("contractID", contractID))

			lc, unlock := f.locker.TryLockContract(contractID)
			if lc == nil {
				contractLog.Debug("ignoring locked contract for funding")
				return false, nil
			}
			defer unlock()

			var res rhp.RPCReplenishPoolsResult
			var err error
			err = f.rev.WithRevision(ctx, lc, func(contract rhp.ContractRevision) (rhp.ContractRevision, proto.Usage, error) {
				if contract.Revision.RenterOutput.Value.Cmp(target) < 0 {
					return rhp.ContractRevision{}, proto.Usage{}, ErrContractInsufficientFunds
				}

				batchSize := int(max(1, min(contract.Revision.RenterOutput.Value.Div(target).Big().Uint64(), proto.MaxAccountBatchSize)))
				maxEnd := min(len(poolKeys), funded+batchSize)
				res, err = f.client.ReplenishPools(ctx, f.signer, f.chain, rhp.RPCReplenishPoolsParams{
					Pools:    poolKeys[funded:maxEnd],
					Target:   target,
					Contract: contract,
				})
				if err != nil {
					return rhp.ContractRevision{}, proto.Usage{}, err
				}
				// the host reports one deposit per requested pool, in request
				// order; pair them with the slice we sent rather than assuming
				// the result is keyed
				for i := 0; i < len(res.Deposits) && funded+i < maxEnd; i++ {
					key := types.PublicKey(poolKeys[funded+i])
					deposits[key] = deposits[key].Add(res.Deposits[i].Amount)
				}
				funded = maxEnd
				return rhp.ContractRevision{
					ID:       contractID,
					Revision: res.Revision,
				}, res.Usage, nil
			})
			if errors.Is(err, ErrContractInsufficientFunds) {
				contractLog.Debug("contract has insufficient funds", zap.Error(err))
				drained++
				return false, nil
			} else if errors.Is(err, ErrContractNotRevisable) {
				contractLog.Debug("contract is not revisable", zap.Error(err))
				drained++
				return false, nil
			} else if err != nil {
				contractLog.Debug("failed to replenish pools", zap.Error(err))
				return false, nil
			} else if res.Revision.RemainingAllowance().Cmp(target) < 0 {
				contractLog.Debug("contract was drained by replenish pools RPC",
					zap.Stringer("remainingAllowance", res.Revision.RemainingAllowance()),
					zap.Stringer("target", target))
				drained++
			}

			return funded == len(poolKeys), nil
		}()
		if err != nil {
			return nil, 0, 0, err
		} else if done {
			break
		}
	}

	return deposits, funded, drained, nil
}
