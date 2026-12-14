package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/pgconn"
	"go.uber.org/zap"
)

// fundingControllerPerHostMigrationSQL is the idempotent upgrade from slot 37
// (host_block_events) to slot 38, funding_controller_per_host.
//
// WHY: the funding controller's control variable was a per-bag USD figure
// that contracts.customerHostFundTarget divided by offer_n before depositing.
// A host's funding needs have nothing to do with how many hosts happen to sit
// in a client's tray, and the divisor moved for reasons the controller never
// decided (a stale l3-offer.json falls back to 40, the smallest plausible
// bag, which raises per-host funding up to 9.8x with no controller action).
// From this slot on every funding-controller column is USD PER HOST, and the
// deposit path reads it directly. No bag total is derived or carried
// anywhere.
//
// BEHAVIOR-NEUTRAL CONVERSION: every existing row is divided by 40, the
// documented defaultOfferN and the live offer_n at migration time, so the
// per-host deposit on deploy is exactly what it was the moment before. The
// clamp CHECK is dropped before the UPDATE and re-added after it, so a row
// that was inside its (also-converted) clamp cannot trip the constraint
// mid-statement.
//
// The INSERT version must match migrationSlots' funding_controller_per_host
// entry and the same INSERT in init.sql. TestMigrationSlots fails if those
// three drift.
const fundingControllerPerHostMigrationSQL = `
SET LOCAL lock_timeout = '5s';

ALTER TABLE global_settings DROP CONSTRAINT IF EXISTS funding_controller_target_within_clamp_check;

ALTER TABLE global_settings
    ALTER COLUMN funding_controller_target_usd SET DEFAULT 0.001145,
    ALTER COLUMN funding_controller_fallback_usd SET DEFAULT 0.012,
    ALTER COLUMN funding_controller_step_usd SET DEFAULT 0.0001145,
    ALTER COLUMN funding_controller_min_target_usd SET DEFAULT 0.0005725,
    ALTER COLUMN funding_controller_max_target_usd SET DEFAULT 0.012,
    ALTER COLUMN funding_controller_max_step_usd SET DEFAULT 0.0001145;

UPDATE global_settings SET
    funding_controller_target_usd = funding_controller_target_usd / 40,
    funding_controller_fallback_usd = funding_controller_fallback_usd / 40,
    funding_controller_step_usd = funding_controller_step_usd / 40,
    funding_controller_min_target_usd = funding_controller_min_target_usd / 40,
    funding_controller_max_target_usd = funding_controller_max_target_usd / 40,
    funding_controller_max_step_usd = funding_controller_max_step_usd / 40;

ALTER TABLE global_settings ADD CONSTRAINT funding_controller_target_within_clamp_check CHECK (
    funding_controller_target_usd >= funding_controller_min_target_usd
    AND funding_controller_target_usd <= funding_controller_max_target_usd
);

COMMENT ON COLUMN global_settings.funding_controller_target_usd IS
  'USD per host. The DHFM control variable: a flat prefund deposited to each host a client''s tray contains. NOT a per-bag or per-client figure -- bag size decides which hosts are funded, never how much each gets.';
COMMENT ON COLUMN global_settings.funding_controller_min_target_usd IS
  'USD per host lower clamp on funding_controller_target_usd.';
COMMENT ON COLUMN global_settings.funding_controller_max_target_usd IS
  'USD per host ceiling on funding_controller_target_usd. Also enforced independently at the spender (contracts.customerHostFundTarget).';
COMMENT ON COLUMN global_settings.funding_controller_fallback_usd IS
  'Legacy per-host fallback. Retained for schema compatibility; no longer read for staleness (a stale measurement holds the last accepted target).';

INSERT INTO schema_migrations (version, name) VALUES (38, 'funding_controller_per_host')
ON CONFLICT (version) DO NOTHING;
`

func migrateFundingControllerPerHost(ctx context.Context, tx *txn, log *zap.Logger) error {
	slot, err := migrationSlotByName("funding_controller_per_host")
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, fundingControllerPerHostMigrationSQL); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "55P03" {
			return fmt.Errorf("funding controller per-host migration timed out waiting for a lock on global_settings (lock_timeout 5s); refusing to queue behind it")
		}
		return err
	}
	var owner string
	if err := tx.QueryRow(ctx, `SELECT name FROM schema_migrations WHERE version = $1`, slot.version).Scan(&owner); err != nil {
		return fmt.Errorf("funding controller per-host migration did not record slot %d: %w", slot.version, err)
	}
	if owner != slot.name {
		return fmt.Errorf("migration slot %d is recorded as %q, not %q", slot.version, owner, slot.name)
	}
	if log != nil {
		log.Debug("funding controller per-host migration applied", zap.Int64("version", slot.version), zap.String("name", slot.name))
	}
	return nil
}
