package contracts

import (
	"errors"

	proto "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/indexd/contracttypes"
)

// The canonical definitions live in contracttypes so packages that only need
// contract data (e.g. slabs) do not link the funding code. The following
// aliases keep the contracts package's public API compatible.
type (
	// ContractState is an alias for contracttypes.ContractState.
	ContractState = contracttypes.ContractState
	// ContractSpending is an alias for contracttypes.ContractSpending.
	ContractSpending = contracttypes.ContractSpending
	// Contract is an alias for contracttypes.Contract.
	Contract = contracttypes.Contract
)

// The following consts define the various states a contract can be in.
const (
	ContractStatePending  = contracttypes.ContractStatePending
	ContractStateActive   = contracttypes.ContractStateActive
	ContractStateResolved = contracttypes.ContractStateResolved
	ContractStateExpired  = contracttypes.ContractStateExpired
	ContractStateRejected = contracttypes.ContractStateRejected
)

var (
	// ErrNotFound is returned by database operations that fail due to a
	// contract not being found.
	ErrNotFound = errors.New("contract not found")

	// ErrInvalidSortField is returned when we don't support sorting by the
	// requested field.
	ErrInvalidSortField = errors.New("invalid sort field")
)

type (
	// ContractQueryOpts contains the options for querying contracts.
	ContractQueryOpts struct {
		Revisable *bool
		Good      *bool
		IDs       []types.FileContractID
		HostKeys  []types.PublicKey
		Sorting   []ContractSortOpt
	}

	// ContractQueryOpt is a functional option for querying contracts.
	ContractQueryOpt func(*ContractQueryOpts)

	// ContractSortOpt specifies a sorting option for querying contracts.
	ContractSortOpt struct {
		Field      string
		Descending bool
	}
)

// WithGood filters contracts by whether they are considered good.
func WithGood(good bool) ContractQueryOpt {
	return func(opts *ContractQueryOpts) {
		opts.Good = &good
	}
}

// WithRevisable filters contracts by whether they can still be revised.
func WithRevisable(revisable bool) ContractQueryOpt {
	return func(opts *ContractQueryOpts) {
		opts.Revisable = &revisable
	}
}

// WithIDs limits the set of returned contracts to those with an ID in the
// provided slice.
func WithIDs(ids []types.FileContractID) ContractQueryOpt {
	return func(opts *ContractQueryOpts) {
		opts.IDs = ids
	}
}

// WithHostKeys limits the set of returned contracts to those on a host with a
// public key in the provided slice
func WithHostKeys(hks []types.PublicKey) ContractQueryOpt {
	return func(opts *ContractQueryOpts) {
		opts.HostKeys = hks
	}
}

// WithSorting adds a sorting option to the contract query. Multiple sorting
// options can be provided and will be applied in the order they were added.
func WithSorting(field string, descending bool) ContractQueryOpt {
	return func(opts *ContractQueryOpts) {
		opts.Sorting = append(opts.Sorting, ContractSortOpt{
			Field:      field,
			Descending: descending,
		})
	}
}

// maxRenewableContractSize returns the maximum size a contract can have to
// still be renewable
func maxRenewableContractSize(hostSettings proto.HostSettings, period uint64) uint64 {
	return contracttypes.MaxRenewableContractSize(hostSettings, period)
}

// The pre-move names are kept so existing package tests (export_test.go) keep
// compiling without change.
const (
	minContractGrowthRate = contracttypes.MinContractGrowthRate
	maxContractGrowthRate = contracttypes.MaxContractGrowthRate
)

var minHostCollateral = contracttypes.MinHostCollateral
