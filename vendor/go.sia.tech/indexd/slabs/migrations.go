package slabs

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"go.sia.tech/core/types"
	"go.sia.tech/indexd/contracttypes"
	"go.sia.tech/indexd/hosts"
	"go.uber.org/zap"
	"golang.org/x/crypto/chacha20"
)

// migrationSlabsPerWorker is the number of unhealthy slabs fetched per
// migration worker when batching migrations, ensuring the workers don't finish
// their work before the next batch is ready. It is shared by the local
// migration loop and remote migration workers.
const migrationSlabsPerWorker = 10

// recoveryFailedReason is recorded on a slab that has been below MinShards of
// stored sectors for RecoveryWindow, so the reason is legible in the database
// long after the log lines have rotated away.
var recoveryFailedReason = fmt.Sprintf("failed to recover the slab's shards for %d days", int(RecoveryWindow/(24*time.Hour)))

// MigrationState holds the hosts, contracts, and chain state needed to
// determine which sectors of a slab require migration and which hosts can
// receive them. It is shipped to remote nodes alongside a batch of unhealthy
// slabs so they can make the same decisions the local migration loop makes.
type MigrationState struct {
	Height              uint64                            `json:"height"`
	HealthyContracts    []contracttypes.Contract          `json:"healthyContracts"`
	Hosts               []hosts.Host                      `json:"hosts"`
	MaintenanceSettings contracttypes.MaintenanceSettings `json:"maintenanceSettings"`
	// MinHostDistanceKm is the primary node's minimum distance between hosts
	// storing sectors of the same slab, so remote nodes apply the same
	// placement policy.
	MinHostDistanceKm float64 `json:"minHostDistanceKm"`

	// FamilyFilterEnabled gates the repair-stays-in-the-family restriction
	// (Sonnet packet "repair-stays-in-the-family", 2026-11-10). When false,
	// sectorsToMigrate's candidate selection is byte-for-byte the pre-packet
	// behavior -- every pre-existing test, and any batch where the primary
	// node has no primary-host provider configured or that provider errored,
	// takes this path. Set true by fetchMigrationState only when the
	// Primary-tier host set and the owning-account/family lookups all
	// succeeded for this batch.
	FamilyFilterEnabled bool `json:"familyFilterEnabled"`
	// PrimaryHosts is the set of Primary-tier, non-sidelined host public
	// keys (writable_pairs.tier='primary', host_sideline null/expired),
	// fetched once per batch. Only consulted when FamilyFilterEnabled.
	PrimaryHosts map[types.PublicKey]bool `json:"primaryHosts,omitempty"`
	// SlabAccount maps a slab to the account id(s) that own it per
	// account_slabs. A slab absent from this map (or mapped to an empty
	// slice) has no owning account recorded and is left on the legacy,
	// unrestricted candidate path for that slab -- the caller logs this.
	// Only populated when FamilyFilterEnabled.
	SlabAccount map[SlabID][]int64 `json:"slabAccount,omitempty"`
	// AccountFamily maps an account id to its "family": the UNION of its
	// seeded fundable-host set (account_fundable_hosts) and its holding set
	// (account_slabs -> slab_sectors -> sectors.host_id), as host public
	// keys -- the same derivation the per-account fundable-hosts funding
	// gate uses (persist/postgres/funding.go, REPORT-per-account-fundable-
	// hosts-2026-11-09.md). A repair landing inside the family does not grow
	// this set; it is read-only here. Only populated when
	// FamilyFilterEnabled.
	AccountFamily map[int64]map[types.PublicKey]bool `json:"accountFamily,omitempty"`
	// OwnerLookupFailed is true when the owning-account lookup
	// (Store.SlabAccounts) itself failed for this batch -- a FAIL-CLOSED
	// signal, distinct from "this particular slab legitimately has no
	// owning account" (an empty/absent SlabAccount entry, which is a
	// legitimate business state the packet says to leave on the legacy
	// unrestricted path). When true, sectorsToMigrate treats EVERY slab in
	// the batch as if it had an owning account with an EMPTY family --
	// candidate selection is restricted to nothing (driving the
	// repair_family_short path) rather than silently falling through to the
	// unrestricted "no account" escape hatch, which would be exactly the
	// unfiltered fallback during an outage the packet forbids. Only
	// meaningful when FamilyFilterEnabled.
	OwnerLookupFailed bool `json:"ownerLookupFailed,omitempty"`
}

// FamilyDecision reports what the repair-family filter actually did for one
// slab's candidate selection in sectorsToMigrate, so the caller (which owns
// the logger) can log repair_family_short / repair_no_account without
// sectorsToMigrate performing any I/O itself -- it stays a pure function with
// unchanged unit-test ergonomics (slabs/migrations_test.go,
// slabs/export_test.go).
type FamilyDecision struct {
	// Applied is true iff the family/Primary filter was actually consulted
	// for this slab (state.FamilyFilterEnabled was set).
	Applied bool
	// HasAccount is true iff the slab had an owning account in
	// account_slabs. False means the slab is on the legacy, unrestricted
	// path for this pass regardless of Applied -- the "no account" case the
	// packet says to leave unchanged and log.
	HasAccount bool
	// AccountIDs are the owning account id(s) for the slab (account_slabs
	// theoretically allows more than one -- e.g. a shared object -- in which
	// case the family is the union of all owners' families).
	AccountIDs []int64
	// FamilySize is the size of the account's family ∩ Primary -- the
	// legal candidate pool BEFORE the one-host-per-slab, geo-spacing and
	// appendable-contract checks further narrow it.
	FamilySize int
	// Need is the number of sector indices that required migration
	// (len(targets)). Have is the number of candidates actually returned
	// after every check. FamilyShort is true iff Applied, HasAccount, and
	// Have < Need -- the case the packet's repair_family_short log line
	// exists to measure.
	Need, Have  int
	FamilyShort bool
}

type (
	// Migrator performs the network-heavy part of a slab migration: it recovers
	// a slab's missing shards from hosts and uploads the re-encrypted shards to
	// new hosts. It holds only what recovery and upload require and is used both
	// by the SlabManager (full node) and directly by remote migration workers.
	// It trusts the candidate hosts it is given — they were vetted when the
	// migration was prepared.
	Migrator struct {
		hosts               HostClient
		migrationAccountKey types.PrivateKey
		shardTimeout        time.Duration

		// recoveryChunkSize is the size of the segment-aligned byte range
		// requested from each host during slab recovery. Smaller chunks
		// spread a recovery across more hosts (more parallel pipes) at the
		// cost of more RPCs. Must be a multiple of proto.LeafSize.
		recoveryChunkSize int

		log *zap.Logger
	}

	// MigrationBatch is a batch of unhealthy slabs together with the migration
	// state a remote node needs to determine which of their sectors to migrate
	// and which hosts can receive them. A NextCursor of 0 means there are no
	// more unhealthy slabs. State is only populated when the batch's page had
	// claimable slabs: a batch with an empty Slabs list may carry a zero
	// State, so consumers must not act on it.
	MigrationBatch struct {
		Slabs      []Slab         `json:"slabs"`
		State      MigrationState `json:"state"`
		NextCursor int64          `json:"nextCursor"`
	}

	// MigrationResult is the outcome of migrating a single slab, reported back
	// by a remote node for the primary to persist.
	MigrationResult struct {
		SlabID   SlabID  `json:"slabID"`
		Migrated []Shard `json:"migrated"`
		Lost     []Shard `json:"lost"`
		// Recovered reports whether the slab's shards were successfully
		// recovered. If false, the repair state is left untouched.
		Recovered bool `json:"recovered"`
		// Success reports whether every required sector was migrated. Only
		// meaningful when Recovered is true.
		Success bool `json:"success"`
	}
)

// fetchMigrationState fetches everything needed to decide which of a slab's
// sectors to migrate and where: all unblocked hosts with active contracts, the
// healthy contracts, maintenance settings, chain height, the configured
// minimum host distance, and -- for the slabs in slabIDs -- the
// repair-stays-in-the-family data (Sonnet packet "repair-stays-in-the-family",
// 2026-11-10): each slab's owning account(s) and their family (fundable set)
// intersected with the fleet's Primary tier. slabIDs may be nil/empty (e.g. a
// caller that only wants the host/contract state); the family lookups are
// simply skipped and FamilyFilterEnabled stays false.
func (m *SlabManager) fetchMigrationState(ctx context.Context, slabIDs []SlabID) (state MigrationState, err error) {
	state.MinHostDistanceKm = m.minHostDistanceKm
	const batchSize = 500
	for offset := 0; ; offset += batchSize {
		batch, err := m.store.Hosts(offset, batchSize,
			hosts.WithBlocked(false),
			hosts.WithActiveContracts(true))
		if err != nil {
			return state, fmt.Errorf("failed to fetch hosts: %w", err)
		}

		state.Hosts = append(state.Hosts, batch...)
		if len(batch) < batchSize {
			break
		}
	}

	// fetch healthy contracts
	state.HealthyContracts, err = m.cm.HealthyContracts()
	if err != nil {
		return state, fmt.Errorf("failed to fetch healthy contracts: %w", err)
	}

	// fetch maintenance settings
	state.MaintenanceSettings, err = m.store.MaintenanceSettings()
	if err != nil {
		return state, fmt.Errorf("failed to fetch maintenance settings: %w", err)
	}

	// fetch chain height
	tip, err := m.store.Tip()
	if err != nil {
		return state, fmt.Errorf("failed to fetch consensus tip: %w", err)
	}
	state.Height = tip.Height

	// Repair-stays-in-the-family (Sonnet packet 2026-11-10): only attempted
	// when a Primary-host provider is configured AND there are slabs to look
	// up for. CORRECTION (2026-11-10, post-review): this must FAIL CLOSED on
	// infrastructure failure, never fail open. Falling back to
	// FamilyFilterEnabled=false here would let repair fall through to the
	// old unfiltered global host list during exactly the outage this packet
	// exists to guard against ("hosts outside Primary never receive a
	// repaired shard"; "do not fall back to the global contract list"). So
	// once a provider is configured and there are slabs to check,
	// FamilyFilterEnabled is unconditionally set true below; any individual
	// lookup failure degrades that lookup's own data to EMPTY rather than
	// disarming the filter -- an empty Primary set or an empty family
	// naturally drives sectorsToMigrate's candidate pool to zero
	// (repair_family_short: migrate nothing this batch, retried next pass),
	// never an unfiltered fallback. This is a hard per-batch floor, same
	// spirit as the "family is short" case sectorsToMigrate already fails
	// closed on per-slab.
	//
	// SlabAccounts failing is handled differently from the other two: an
	// owners map degraded to empty would make every slab look like it has
	// NO owning account, which is the legitimate, intentionally-unrestricted
	// escape hatch the packet says to leave alone (repair_no_account) --
	// exactly the unfiltered fallback we must not produce by accident here.
	// OwnerLookupFailed signals sectorsToMigrate to treat every slab as
	// HAVING an account with an EMPTY family instead, so it still fails
	// closed rather than sneaking into that escape hatch.
	log := m.log.Named("migrations")
	if m.primaryHosts != nil && len(slabIDs) > 0 {
		state.FamilyFilterEnabled = true

		primary, perr := m.primaryHosts(ctx)
		if perr != nil {
			log.Error("repair-family filter FAILING CLOSED for this batch: failed to fetch primary host set; treating primary set as EMPTY", zap.Error(perr))
			primary = map[types.PublicKey]bool{}
		}

		owners, oerr := m.store.SlabAccounts(slabIDs)
		if oerr != nil {
			log.Error("repair-family filter FAILING CLOSED for this batch: failed to fetch slab owners; every slab treated as family-restricted with an empty family", zap.Error(oerr))
			owners = nil
			state.OwnerLookupFailed = true
		}

		accountIDs := make(map[int64]struct{})
		for _, ids := range owners {
			for _, id := range ids {
				accountIDs[id] = struct{}{}
			}
		}
		ids := make([]int64, 0, len(accountIDs))
		for id := range accountIDs {
			ids = append(ids, id)
		}

		var families map[int64]map[types.PublicKey]bool
		if len(ids) > 0 {
			var ferr error
			families, ferr = m.store.AccountFamilyHosts(ids)
			if ferr != nil {
				log.Error("repair-family filter FAILING CLOSED for this batch: failed to fetch account family hosts; treating family as EMPTY", zap.Error(ferr))
				families = map[int64]map[types.PublicKey]bool{}
			}
		}

		state.PrimaryHosts = primary
		state.SlabAccount = owners
		state.AccountFamily = families
	}
	return state, nil
}

func (m *SlabManager) migrateSlab(ctx context.Context, slabID SlabID, state MigrationState, log *zap.Logger) {
	slab, err := m.store.Slab(slabID)
	if err != nil {
		log.Error("failed to fetch slab", zap.Error(err))
		return
	}
	res, attempted := m.migrator.MigrateSlab(ctx, slab, state)
	if !attempted {
		// UnhealthySlabs already claimed this slab for an hour. Nothing was
		// attempted, so the claim must not hide it from the next pass.
		if err := m.store.ReleaseSlabRepairClaim(slabID); err != nil {
			log.Error("failed to release unrepaired slab claim", zap.Error(err))
		}
		return
	}
	m.applyMigrationResult(res, log)
}

// RepairSlabNow runs one repair of id on this process, the same work one
// iteration of the migration loop does for that slab. It does not wait for
// the maintenance ticker and it does not take the UnhealthySlabs claim.
func (m *SlabManager) RepairSlabNow(ctx context.Context, id SlabID) error {
	state, err := m.fetchMigrationState(ctx, []SlabID{id})
	if err != nil {
		return err
	}
	m.migrateSlab(ctx, id, state, m.log.Named("repair").With(zap.Stringer("slab", id)))
	return nil
}

// A MigratorOption configures an optional Migrator setting.
type MigratorOption func(*Migrator)

// WithRecoveryChunkSize sets the size of the segment-aligned byte range
// requested from each host during slab recovery. Smaller chunks spread a
// recovery across more hosts at the cost of more RPCs. The value is clamped
// to [proto.LeafSize, proto.SectorSize] and rounded down to a multiple of
// proto.LeafSize when used. The default is 1 MiB.
func WithRecoveryChunkSize(size int) MigratorOption {
	return func(m *Migrator) {
		if size <= 0 {
			panic("recovery chunk size must be positive") // developer error
		}
		m.recoveryChunkSize = size
	}
}

// NewMigrator creates a Migrator that recovers a slab's shards from hosts and
// uploads the re-encrypted shards to new hosts. It is what a remote migration
// worker runs directly (a remote node fetches batches of unhealthy slabs from
// the primary, migrates them via MigrateSlab and reports the results back);
// the full SlabManager uses one internally.
func NewMigrator(hosts HostClient, migrationAccount types.PrivateKey, log *zap.Logger, opts ...MigratorOption) *Migrator {
	if log == nil {
		log = zap.NewNop()
	}
	m := &Migrator{
		hosts:               hosts,
		migrationAccountKey: migrationAccount,
		shardTimeout:        2 * time.Minute,
		recoveryChunkSize:   defaultRecoveryChunkSize,
		log:                 log,
	}
	for _, opt := range opts {
		opt(m)
	}
	return m
}

// repairSequenceStamper is implemented by a HostClient decorator that can
// stamp the current repair sequence onto subsequent RPCs. The repairmeter
// package's decorator satisfies it.
type repairSequenceStamper interface {
	SetSequenceForSlab(SlabID, string)
}

// executeMigration recovers the required shards of a slab, re-encrypts them and
// uploads them to the candidate hosts. The migrated and lost (root, host) pairs
// are returned for the caller to persist. A non-nil error indicates recovery
// failed, in which case the slab's repair state should be left untouched; lost
// is still populated so the caller can persist any sectors discovered lost
// during the failed recovery.
func (m *Migrator) executeMigration(ctx context.Context, slab Slab, targets []migrationTarget, candidates []types.PublicKey, egressPrices map[types.PublicKey]types.Currency, log *zap.Logger) (migrated, lost []Shard, downloadElapsed, uploadElapsed time.Duration, err error) {
	// COST ATTRIBUTION (Tessera addition, reporting only). Stamp a sequence id so every priced RPC
	// performed below -- the ~10 egressing hosts in recoverShards plus the 1 ingressing host in
	// uploadShards -- groups into ONE repair. Without this the rows exist but cannot be aggregated
	// into "what did repairing one shard cost", which is the only question worth asking of them.
	//
	// Cause set: a repair sequence can contain shards with DIFFERENT causes (lost, bad_host,
	// bad_contract) sharing the same egress RPCs (Reed-Solomon reconstructs every required shard
	// from the same host reads at once -- see
	// .hermes/plans/2026-08-23_repair-events-cause-column.md §2). So the meter is stamped with
	// every DISTINCT cause among this sequence's targets, comma-joined, never a single
	// arbitrarily-picked value.
	//
	// No-op unless the HostClient was wrapped with repairmeter.WithRepairRecorder, so stock
	// operation is untouched.
	if stamper, ok := m.hosts.(repairSequenceStamper); ok {
		seen := make(map[repairCause]bool, len(targets))
		var causes []string
		for _, t := range targets {
			if !seen[t.Cause] {
				seen[t.Cause] = true
				causes = append(causes, string(t.Cause))
			}
		}
		stamper.SetSequenceForSlab(slab.ID, strings.Join(causes, ","))
	}

	// indicate what shards are required
	indices := make([]int, len(targets))
	for i, t := range targets {
		indices[i] = t.Index
	}
	required := make([]bool, len(slab.Sectors))
	for _, i := range indices {
		required[i] = true
	}

	// recover the required shards by downloading segment-aligned chunks spread
	// across all available hosts and reconstructing them in plaintext.
	// note: timeouts are set within recoverShards to avoid timing
	// out the database
	downloadStart := time.Now()
	shards, lost, err := m.recoverShards(ctx, slab, required, egressPrices, log.Named("recover"))
	downloadElapsed = time.Since(downloadStart)
	if err != nil {
		return nil, lost, downloadElapsed, 0, err
	}

	// re-encrypt the recovered shards for upload
	nonce := make([]byte, 24)
	for i, req := range required {
		if !req {
			shards[i] = nil
			continue
		}

		nonce[0] = byte(i)
		c, _ := chacha20.NewUnauthenticatedCipher(slab.EncryptionKey[:], nonce)
		c.XORKeyStream(shards[i], shards[i])
	}

	// migrate the shards
	// note: timeouts are set within uploadShards to avoid timing out the database
	// priority 0: the shard's host is gone or blocked. priority 1: the host
	// is still usable and only the contract is stale. A scarce candidate
	// list must spend its hosts on priority 0 first.
	priority := make([]int, len(shards))
	for i := range priority {
		priority[i] = 1
	}
	for _, t := range targets {
		if t.Cause == causeLost || t.Cause == causeBadHost {
			priority[t.Index] = 0
		}
	}
	uploadStart := time.Now()
	migrated, err = m.uploadShards(ctx, slab, shards, candidates, priority, log.Named("migrate"))
	uploadElapsed = time.Since(uploadStart)
	if err != nil {
		log.Warn("failed to upload migrated shards",
			zap.Duration("downloadElapsed", downloadElapsed),
			zap.Duration("uploadElapsed", uploadElapsed),
			zap.Int("migrated", len(migrated)), zap.Error(err))
	}
	return migrated, lost, downloadElapsed, uploadElapsed, nil
}

// applyMigrationResult persists the outcome of migrating a single slab: it
// records lost sectors, the new locations of migrated sectors and updates the
// slab's repair state. It is shared by the local migration loop and the remote
// result-reporting endpoint. All failures are logged; the returned error
// reports store failures only, so a stale result (e.g. a sector that no
// longer needs migrating) is not an error.
func (m *SlabManager) applyMigrationResult(res MigrationResult, log *zap.Logger) error {
	var errs []error
	// group lost sectors by host so each host is marked in a single call
	if len(res.Lost) > 0 {
		lostByHost := make(map[types.PublicKey][]types.Hash256)
		for _, s := range res.Lost {
			lostByHost[s.HostKey] = append(lostByHost[s.HostKey], s.Root)
		}
		for hk, roots := range lostByHost {
			if err := m.store.MarkSectorsLost(hk, roots); err != nil {
				log.Error("failed to mark sectors as lost", zap.Stringer("host", hk), zap.Error(err))
				errs = append(errs, fmt.Errorf("failed to mark sectors as lost: %w", err))
			}
		}
	}

	// TESSERA FORK (2026-12-09, repair-wave incident). A failed RECOVERY now
	// records the failure and takes the exponential backoff instead of
	// dropping the claim back to NOW. Releasing the claim made the slab
	// immediately eligible again, which defeated the hour-long claim floor
	// entirely: the remote worker retried the same 14,852 slabs every pass,
	// 71,933 times over three days, each attempt a full ~10-host read race
	// that could not succeed. RecordFailedSlabRecovery marks the slab
	// unrecoverable once it has been below MinShards for RecoveryWindow, so a
	// slab that genuinely cannot be reconstructed eventually stops being
	// retried instead of hammering hosts forever.
	//
	// The partial-success path below still releases the claim, deliberately:
	// a pass that migrated some shards should be allowed to finish on the
	// next trigger, and that case is not a recovery failure.
	if !res.Recovered {
		if _, err := m.store.RecordFailedSlabRecovery(res.SlabID, recoveryFailedReason); errors.Is(err, ErrSlabNotFound) {
			log.Debug("unrecovered slab no longer exists", zap.Error(err))
		} else if err != nil {
			log.Error("failed to record failed slab recovery", zap.Error(err))
			errs = append(errs, fmt.Errorf("failed to record failed slab recovery: %w", err))
		}
		if err := m.store.MarkSlabRepaired(res.SlabID, false); errors.Is(err, ErrSlabNotFound) {
			log.Debug("unrecovered slab no longer exists", zap.Error(err))
		} else if err != nil {
			log.Error("failed to apply repair backoff", zap.Error(err))
			errs = append(errs, fmt.Errorf("failed to apply repair backoff: %w", err))
		}
		return errors.Join(errs...)
	}

	// a migrated sector only counts as repaired once its new location is
	// persisted; a store failure or no-op here must not mark the slab
	// successfully repaired or the uploaded sector is orphaned and the slab's
	// failure counter is reset even though it still needs repair.
	persisted := 0
	for _, s := range res.Migrated {
		if migrated, err := m.store.MigrateSector(s.Root, s.HostKey); err != nil {
			log.Error("failed to record migrated sector", zap.Stringer("root", s.Root), zap.Error(err))
			errs = append(errs, fmt.Errorf("failed to record migrated sector: %w", err))
			continue
		} else if !migrated {
			// the sector or the destination host no longer exists
			log.Warn("migrated sector no longer applicable", zap.Stringer("root", s.Root), zap.Stringer("host", s.HostKey))
			continue
		}
		persisted++
	}
	if persisted > 0 {
		// record the slab got migrated so object events get updated
		if err := m.store.RecordSlabMigrated(res.SlabID); err != nil {
			log.Debug("failed to record slab migration", zap.Error(err))
		}
		// Packet "fundable-set ceiling is a CPU storm" (2026-11-10): this is
		// the OTHER write (besides AddFundableHosts) that can attach a new
		// holding host to an account's fundable set -- re-derive the ceiling
		// flag here, once per repaired slab, not once per migrated sector and
		// never once per host-per-funding-pass. Best-effort: a failure here
		// only means the next AddFundableHosts call or migration re-derives
		// it; it must never fail the migration itself.
		if err := m.store.RefreshFundableSetCeilingFlagForSlab(res.SlabID); err != nil {
			log.Warn("failed to refresh fundable-set ceiling flag after migration", zap.Stringer("slab", res.SlabID), zap.Error(err))
		}
	}
	// A partial repair (or one whose uploads did not persist) must not take
	// the failure backoff. MarkSlabRepaired(false) parks the slab for at
	// least an hour. That hides the sectors that still need a host, which
	// is exactly the case where the next pass can finish: a contract
	// refresh made a second sector look bad, the only spare host took one
	// shard, and the host that shard left is free once its new contract
	// is in place. Parking the slab drops that retry on the floor.
	if !res.Success || persisted != len(res.Migrated) {
		if err := m.store.ReleaseSlabRepairClaim(res.SlabID); err != nil {
			errs = append(errs, fmt.Errorf("failed to release slab repair claim: %w", err))
		}
		return errors.Join(errs...)
	}
	if err := m.store.MarkSlabRepaired(res.SlabID, true); errors.Is(err, ErrSlabNotFound) {
		// the slab was deleted after the migration was prepared; staleness,
		// not a store failure
		log.Debug("repaired slab no longer exists", zap.Error(err))
	} else if err != nil {
		log.Error("failed to mark slab repaired", zap.Error(err))
		errs = append(errs, fmt.Errorf("failed to mark slab repaired: %w", err))
	}
	return errors.Join(errs...)
}

func (m *SlabManager) releaseRepairClaims(ids []SlabID, log *zap.Logger) {
	for _, id := range ids {
		if err := m.store.ReleaseSlabRepairClaim(id); err != nil {
			log.Error("failed to release slab repair claim", zap.Stringer("slab", id), zap.Error(err))
		}
	}
}

// PrepareMigrationBatch selects a batch of unhealthy slabs and bundles them
// with the migration state a remote node needs to migrate them, mirroring the
// decisions the local migration loop makes. The batch's cursor is passed to
// the next call to continue paging; a cursor of 0 means there are no more
// unhealthy slabs.
func (m *SlabManager) PrepareMigrationBatch(ctx context.Context, cursor int64, limit int) (MigrationBatch, error) {
	ids, nextCursor, err := m.store.UnhealthySlabs(cursor, limit)
	if err != nil {
		return MigrationBatch{}, fmt.Errorf("failed to fetch unhealthy slabs: %w", err)
	} else if len(ids) == 0 {
		return MigrationBatch{NextCursor: nextCursor}, nil
	}

	state, err := m.fetchMigrationState(ctx, ids)
	if err != nil {
		// UnhealthySlabs already claimed these slabs. A batch that never
		// leaves this process must not keep that claim.
		m.releaseRepairClaims(ids, m.log.Named("migrations"))
		return MigrationBatch{}, fmt.Errorf("failed to fetch migration state: %w", err)
	}

	log := m.log.Named("migrations")
	batchSlabs := make([]Slab, 0, len(ids))
	for _, id := range ids {
		slab, err := m.store.Slab(id)
		if err != nil {
			// tolerate per-slab failures (e.g. the slab was pruned after being
			// claimed) so one bad slab doesn't abort a batch of already-claimed
			// slabs, mirroring the local migration loop. The claim still has
			// to be dropped or this slab is hidden for an hour.
			log.Error("failed to fetch slab", zap.Stringer("slab", id), zap.Error(err))
			if relErr := m.store.ReleaseSlabRepairClaim(id); relErr != nil {
				log.Error("failed to release slab repair claim", zap.Error(relErr))
			}
			continue
		}
		batchSlabs = append(batchSlabs, slab)
	}

	return MigrationBatch{
		Slabs:      batchSlabs,
		State:      state,
		NextCursor: nextCursor,
	}, nil
}

// ApplyMigrationResults persists the outcomes of migrations reported by a
// remote node. Per-result store failures are logged and skipped, matching the
// local migration loop, but if every result in the batch failed to persist —
// indicating a database problem rather than per-result staleness — an error
// is returned so the reporting node fails its report and backs off. A
// destination host that was blocked after the batch was prepared is not
// re-validated here: the sector is recorded and the next health check
// re-flags the slab, re-migrating it away at most one batch later.
func (m *SlabManager) ApplyMigrationResults(results []MigrationResult) error {
	log := m.log.Named("migrations")
	failed := 0
	var lastErr error
	for _, res := range results {
		if err := m.applyMigrationResult(res, log.With(zap.Stringer("slab", res.SlabID))); err != nil {
			failed++
			lastErr = err
		}
	}
	if len(results) > 0 && failed == len(results) {
		return fmt.Errorf("failed to persist all %d migration results: %w", len(results), lastErr)
	}
	return nil
}

// egressPriceMap builds a host-public-key -> EgressPrice lookup from the
// MigrationState's host list (the same batch fetchMigrationState already
// fetched for candidate selection -- never an extra host RPC). Sonnet packet
// "repair-cheapest-15" (2026-11-25), used by recoverShards/recoverChunk to
// bias the repair race toward cheap hosts.
func egressPriceMap(hs []hosts.Host) map[types.PublicKey]types.Currency {
	m := make(map[types.PublicKey]types.Currency, len(hs))
	for _, h := range hs {
		m[h.PublicKey] = h.Settings.Prices.EgressPrice
	}
	return m
}

// MigrateSlab determines which of the slab's sectors require migration and
// which hosts can receive them — the same decisions the local migration loop
// makes — then performs the shard recovery and upload. It performs no store
// writes; the returned result is persisted by the primary node. attempted
// reports whether a migration was actually performed: a slab that needs no
// migration or has no candidate hosts is skipped and its result must not be
// applied.
func (m *Migrator) MigrateSlab(ctx context.Context, slab Slab, state MigrationState) (res MigrationResult, attempted bool) {
	res = MigrationResult{SlabID: slab.ID}
	// a caller whose context is already dead gets no attempt: queued work
	// drained during shutdown must not produce doomed results that would be
	// recorded as failed repair attempts
	if ctx.Err() != nil {
		return res, false
	}
	log := m.log.With(zap.Stringer("slab", slab.ID))

	targets, candidates, decision := sectorsToMigrate(slab, state)
	// Repair-stays-in-the-family (Sonnet packet 2026-11-10). Log the one
	// metric the packet's Proof section asks for -- repair_family_short --
	// and, separately, the "no owning account" fallback case. Neither log
	// line changes the decision already made inside sectorsToMigrate; they
	// only report it.
	if decision.Applied {
		if !decision.HasAccount {
			log.Info("repair_no_account: slab has no owning account in account_slabs, candidate selection left unrestricted")
		} else if decision.FamilyShort {
			log.Warn("repair_family_short",
				zap.Int64s("account", decision.AccountIDs),
				zap.Int("need", decision.Need),
				zap.Int("have", decision.Have),
				zap.Int("familySize", decision.FamilySize))
		}
	}
	if len(targets) == 0 {
		log.Debug("tried to migrate slab but no indices require migration")
		return res, false
	} else if len(candidates) == 0 {
		log.Warn("tried to migrate slab but no hosts are available for migration")
		return res, false
	}
	indices := make([]int, len(targets))
	for i, t := range targets {
		indices[i] = t.Index
	}
	log = log.With(zap.Int("toMigrate", len(indices)), zap.Int("uploadCandidates", len(candidates)))

	migrated, lost, downloadElapsed, uploadElapsed, err := m.executeMigration(ctx, slab, targets, candidates, egressPriceMap(state.Hosts), log)
	res.Migrated, res.Lost = migrated, lost
	log = log.With(zap.Duration("downloadElapsed", downloadElapsed), zap.Duration("uploadElapsed", uploadElapsed), zap.Int("migrated", len(migrated)))
	if err != nil {
		if ctx.Err() == nil {
			log.Error("failed to recover slab", zap.Error(err))
		}
		return res, true
	}
	res.Recovered = true
	res.Success = len(migrated) == len(indices)
	if res.Success {
		log.Debug("slab successfully repaired")
	} else {
		log.Debug("slab partially repaired")
	}
	return res, true
}

// repairCause names why a sector needed migration. Computed once, at the only place the
// decision is made (sectorsToMigrate below), so the reason is never re-derived or guessed
// downstream. Tessera addition, reporting only -- see
// .hermes/plans/2026-08-23_repair-events-cause-column.md.
type repairCause string

const (
	causeLost        repairCause = "lost"         // sector.HostKey == nil
	causeBadHost     repairCause = "bad_host"     // host failed IsGood()
	causeBadContract repairCause = "bad_contract" // contract failed GoodForAppend
)

// TODO (Skeen, 2026-08-27): if we ever actively invoke indexd's own migration machinery to mark a
// host bad (causeBadHost, above) as OUR deliberate action -- rather than just observing it happen --
// we need a companion mechanism so we don't wind up forming a NEW contract with that same host
// later. indexd's own contract-formation path has no awareness of OUR reason for migrating a
// host's sectors away; nothing here stops it from re-selecting that same host key on a subsequent
// formation pass. Any future "mark for migration" action on our side must pair with an explicit,
// durable exclusion (e.g. a blocklist keyed by host_key that contract formation consults), not just
// the migration call itself.

// migrationTarget pairs a sector index with why it needs migrating. sectorsToMigrate already
// computes this distinction internally (three branches below); this type is what lets that
// fact travel to the repair-cost recorder instead of being thrown away.
type migrationTarget struct {
	Index int
	Cause repairCause
}

// sectorsToMigrate filters the sectors of a slab and returns the indices of the
// sectors that require migration together with hosts that can be used to
// migrate bad sectors to. These hosts are guaranteed to be at least
// minHostDistance apart from each other and are returned in random order.
// The subset of healthy contracts eligible for uploading migrated sectors is
// derived by filtering with GoodForAppend.
//
// Repair-stays-in-the-family (Sonnet packet "repair-stays-in-the-family",
// 2026-11-10): when state.FamilyFilterEnabled and the slab has an owning
// account, the candidate pool returned is additionally restricted to that
// account's family (state.AccountFamily) intersected with Primary
// (state.PrimaryHosts) -- never the other way around (the restriction never
// widens who counts as a "good" host for classifying EXISTING sectors, only
// narrows who may receive a NEW shard). A slab with no owning account, or a
// batch where the filter was not armed, is unaffected -- the legacy,
// unrestricted candidate pool is returned exactly as before this packet. The
// returned FamilyDecision lets the caller log repair_family_short /
// repair_no_account without this function performing any I/O.
func sectorsToMigrate(slab Slab, state MigrationState) ([]migrationTarget, []types.PublicKey, FamilyDecision) {
	// prepare a map of good hosts
	hostsMap := make(map[types.PublicKey]hosts.Host)
	for _, host := range state.Hosts {
		if host.IsGood() {
			hostsMap[host.PublicKey] = host
		}
	}

	// prepare a map of healthy contracts for sector health checks and track
	// which hosts have migration eligible contracts for candidate selection
	healthyContractMap := make(map[types.FileContractID]contracttypes.Contract)
	hasAppendContract := make(map[types.PublicKey]struct{})
	for _, contract := range state.HealthyContracts {
		host, ok := hostsMap[contract.HostKey]
		if !ok {
			continue
		}
		healthyContractMap[contract.ID] = contract
		if contract.GoodForAppend(host.Settings, state.MaintenanceSettings.RenewWindow, state.Height, state.MaintenanceSettings.Period) == nil {
			hasAppendContract[contract.HostKey] = struct{}{}
		}
	}

	// keep track of hosts in a spaced set, ensuring we store sectors on hosts
	// that are sufficiently far apart. We don't care if two good sectors on
	// hosts that are too close to one another, but we don't want to migrate bad
	// sectors to hosts that are too close to those same hosts
	set := hosts.NewSpacedSet(state.MinHostDistanceKm)

	// determine whether the sector needs to be migrated. That's the case if
	// one of the following is true:
	// - the sector is stored on a bad host
	// - the sector is lost (host key is nil)
	// - the sector is stored on a bad contract
	var toMigrate []migrationTarget
	for i, sector := range slab.Sectors {
		if sector.HostKey == nil {
			// sector is lost
			toMigrate = append(toMigrate, migrationTarget{Index: i, Cause: causeLost})
			continue
		}

		host, ok := hostsMap[*sector.HostKey]
		if !ok {
			// sector is on a bad host
			toMigrate = append(toMigrate, migrationTarget{Index: i, Cause: causeBadHost})
			continue
		}
		// prevent duplicate hosts
		delete(hostsMap, *sector.HostKey)

		if sector.ContractID != nil {
			if _, ok := healthyContractMap[*sector.ContractID]; !ok {
				// sector is on a bad contract
				toMigrate = append(toMigrate, migrationTarget{Index: i, Cause: causeBadContract})
				continue
			}
			delete(healthyContractMap, *sector.ContractID)
		}

		// sector will not be migrated. Remove it from the hosts map
		// and add it to the spaced set.
		set.Add(host)
	}

	// Repair-stays-in-the-family: narrow the DESTINATION candidate pool
	// (hostsMap, after the classification loop above) to the slab's owning
	// account's family ∩ Primary. This must happen AFTER the classification
	// loop -- that loop needs every good host to correctly judge EXISTING
	// sectors, not just family-eligible ones -- and BEFORE the candidate
	// loop below, which only ever reads hostsMap as a source of NEW
	// destinations.
	decision := FamilyDecision{Applied: state.FamilyFilterEnabled, Need: len(toMigrate)}
	if state.FamilyFilterEnabled {
		accountIDs := state.SlabAccount[slab.ID]
		// OwnerLookupFailed (fail-closed correction, 2026-11-10): the
		// owner lookup itself errored this batch, so an empty/absent
		// accountIDs here is NOT a legitimate "no owning account" --
		// treat the slab as owned with an empty family so the filter
		// still restricts it to nothing, instead of falling through to
		// the unrestricted path below.
		decision.HasAccount = len(accountIDs) > 0 || state.OwnerLookupFailed
		decision.AccountIDs = accountIDs
		if decision.HasAccount {
			family := make(map[types.PublicKey]bool)
			for _, acc := range accountIDs {
				for pk := range state.AccountFamily[acc] {
					if state.PrimaryHosts[pk] {
						family[pk] = true
					}
				}
			}
			decision.FamilySize = len(family)
			for pk := range hostsMap {
				if !family[pk] {
					delete(hostsMap, pk)
				}
			}
		}
		// else: no owning account recorded for this slab -- leave hostsMap
		// unrestricted (today's path); the caller logs repair_no_account.
	}

	var candidates []types.PublicKey
	for _, host := range hostsMap {
		if _, ok := hasAppendContract[host.PublicKey]; !ok {
			// must have an appendable contract
			continue
		} else if !host.GoodForUpload() {
			// must not be stuck and have storage left
			continue
		}

		// must be sufficiently far apart
		if set.Add(host) {
			candidates = append(candidates, host.PublicKey)
		}
	}
	decision.Have = len(candidates)
	decision.FamilyShort = decision.Applied && decision.HasAccount && decision.Have < decision.Need
	return toMigrate, candidates, decision
}
