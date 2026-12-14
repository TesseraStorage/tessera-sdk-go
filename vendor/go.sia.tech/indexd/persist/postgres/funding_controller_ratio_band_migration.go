package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/pgconn"
	"go.uber.org/zap"
)

// fundingControllerRatioBandMigrationSQL is the idempotent upgrade from slot
// 33 (egress_rank) to slot 34, funding_controller_ratio_band.
//
// Adds a ratio-based band (UpperBoundRatio/LowerBoundRatio) alongside the
// existing raw-count band (funding_controller_upper_bound/lower_bound).
// The raw-count columns are left in place, unused by the reducer's band
// decision from this point on -- same pattern as
// migrateFundingControllerStepPct's step_usd/step_pct split -- so existing
// rows and any dashboard reading them keep a value and nothing has to
// backfill a NULL.
//
// WHY a ratio and not a count: peak_fund_refusals_per_slab (the band's
// input) is the number of distinct hosts that refused one slab's reads for
// lack of funds (tessera-sdk PR #9, 2026-12-03/04, "download: dedupe
// out-of-funds shard failures per slab" -- a slab holds exactly one shard
// per host, so this was ALREADY host-deduped at the source well before this
// migration; nothing upstream needed to change). A raw count has no
// built-in sense of scale: 4 refused hosts out of a slab that only ever
// needs 10 shards is a very different signal than 4 refused out of a slab
// that needs 80. Dividing by min_shards_per_slab (the probe's own
// ValidityLimits.min_shards_per_slab, constant per deployment, currently
// 10) turns the band into "what fraction of the shards this slab needs
// came from a host that had gone broke", which is portable across any
// future change to redundancy settings. See
// tessera-silos/indexd/artifacts/NOTES-dhfm-ratio-band-2026-12-07-hermes.md
// for the full derivation, the historical-report verification that proved
// the dedup fix was already live, and why peak-single-slab (not
// whole-download) is the intended scope.
//
// Defaults (0.0 / 0.4) are a DIRECT TRANSLATION of the live, operator-set
// raw-count band at the time of this migration (LowerBound=0, UpperBound=4,
// set 2026-12-0X per the operator's own retune) divided by
// min_shards_per_slab=10 -- i.e. this migration does not change live
// behavior by itself; cmd/fundingcontrol must still be rebuilt and
// redeployed, and the reducer switched over, before the ratio columns do
// anything. Until that happens the raw-count columns keep governing.
//
// The INSERT version must match migrationSlots' funding_controller_ratio_band
// entry and the same INSERT in init.sql. TestMigrationSlots fails if those
// three drift.
const fundingControllerRatioBandMigrationSQL = `
SET LOCAL lock_timeout = '5s';

ALTER TABLE global_settings ADD COLUMN IF NOT EXISTS funding_controller_upper_bound_ratio NUMERIC NOT NULL DEFAULT 0.4;
ALTER TABLE global_settings ADD COLUMN IF NOT EXISTS funding_controller_lower_bound_ratio NUMERIC NOT NULL DEFAULT 0.0;

DO $fcrb$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'funding_controller_bound_ratio_check') THEN
        ALTER TABLE global_settings ADD CONSTRAINT funding_controller_bound_ratio_check
            CHECK (funding_controller_upper_bound_ratio > funding_controller_lower_bound_ratio
                   AND funding_controller_lower_bound_ratio >= 0);
    END IF;
END
$fcrb$;

INSERT INTO schema_migrations (version, name) VALUES (34, 'funding_controller_ratio_band')
ON CONFLICT (version) DO NOTHING;
`

func migrateFundingControllerRatioBand(ctx context.Context, tx *txn, log *zap.Logger) error {
	slot, err := migrationSlotByName("funding_controller_ratio_band")
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, fundingControllerRatioBandMigrationSQL); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "55P03" {
			return fmt.Errorf("funding controller ratio_band migration timed out waiting for a lock on global_settings (lock_timeout 5s); refusing to queue behind it")
		}
		return err
	}
	var owner string
	if err := tx.QueryRow(ctx, `SELECT name FROM schema_migrations WHERE version = $1`, slot.version).Scan(&owner); err != nil {
		return fmt.Errorf("funding controller ratio_band migration did not record slot %d: %w", slot.version, err)
	}
	if owner != slot.name {
		return fmt.Errorf("migration slot %d is recorded as %q, not %q", slot.version, owner, slot.name)
	}
	if log != nil {
		log.Debug("funding controller ratio_band migration applied", zap.Int64("version", slot.version), zap.String("name", slot.name))
	}
	return nil
}
