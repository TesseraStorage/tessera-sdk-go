package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// Sonnet packet "funding membership push (Stage 1)" (2026-11-22): replaces
// the funding planner's live-manifest scan (account_fundable_hosts UNION
// account_slabs -> slab_sectors -> sectors, see fundableAccountIDsForHost in
// funding.go) with a maintained funding_membership table. The pin path
// (PinSlabs, unpinSlabs, MigrateSector) never writes funding_membership
// directly -- it enqueues a small delta row into funding_membership_deltas
// inside its own transaction and moves on; FlushFundingMembershipDelta is
// the only thing that ever applies deltas to funding_membership, on its own
// schedule, in its own transaction. Neither side ever locks or joins the
// other's tables. Mirrors the pre-existing stats_deltas/FlushStatsDelta
// pattern (see stats.go) -- same reasoning applies here: deltas are applied
// in enqueued (id) order, BIGSERIAL ids are never reused even across a
// rolled-back transaction, and exactly one consumer (stats.Manager, wired in
// cmd/indexd/run.go) ever calls Flush*.

// membershipDelta is a single (account, host) funding_membership delta to be
// enqueued from inside a pin/unpin/migration transaction.
type membershipDelta struct {
	accountID int64
	hostID    int64
	delta     int64
}

// enqueueFundingMembershipDeltas records deltas into the narrow
// funding_membership_deltas queue inside the caller's own transaction. This
// is a single small batched INSERT -- it never reads or joins
// funding_membership itself, so it can't contend with the consumer side.
// Zero-delta entries are skipped.
func enqueueFundingMembershipDeltas(ctx context.Context, tx *txn, deltas []membershipDelta) error {
	if len(deltas) == 0 {
		return nil
	}
	batch := &pgx.Batch{}
	for _, d := range deltas {
		if d.delta == 0 {
			continue
		}
		batch.Queue(`INSERT INTO funding_membership_deltas (account_id, host_id, membership_delta) VALUES ($1, $2, $3)`, d.accountID, d.hostID, d.delta)
	}
	if batch.Len() == 0 {
		return nil
	}
	return tx.SendBatch(ctx, batch).Close()
}

// FlushFundingMembershipDelta aggregates up to limit pending
// funding_membership deltas and applies them to funding_membership
// atomically, in the order they were enqueued. It returns true if there may
// be more rows to flush. GREATEST(0, ...) guards against a negative
// sector_count: this can only happen if a decrement for a (account, host)
// pair is applied before its corresponding increment has been flushed yet
// (queue order still preserved; just means the running total dipped below
// zero transiently) -- it is never a sign of a real negative membership.
func (s *Store) FlushFundingMembershipDelta(limit int) (more bool, err error) {
	err = s.transaction(func(ctx context.Context, tx *txn) error {
		_, err := tx.Exec(ctx, `
			WITH batch AS (
				SELECT id FROM funding_membership_deltas
				ORDER BY id
				LIMIT $1
				FOR UPDATE
			),
			deleted AS (
				DELETE FROM funding_membership_deltas
				USING batch
				WHERE funding_membership_deltas.id = batch.id
				RETURNING account_id, host_id, membership_delta
			),
			aggregated AS (
				SELECT account_id, host_id, SUM(membership_delta) AS total_delta
				FROM deleted
				GROUP BY account_id, host_id
			)
			INSERT INTO funding_membership (account_id, host_id, sector_count, updated_at)
			SELECT a.account_id, a.host_id, GREATEST(0, COALESCE(fm.sector_count, 0) + a.total_delta), NOW()
			FROM aggregated a
			LEFT JOIN funding_membership fm ON fm.account_id = a.account_id AND fm.host_id = a.host_id
			ON CONFLICT (account_id, host_id) DO UPDATE SET
				sector_count = EXCLUDED.sector_count,
				updated_at = NOW()
		`, limit)
		if err != nil {
			return fmt.Errorf("failed to flush funding membership delta: %w", err)
		}

		return tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM funding_membership_deltas LIMIT 1)`).Scan(&more)
	})
	return
}
