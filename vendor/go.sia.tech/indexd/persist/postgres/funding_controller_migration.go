package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/pgconn"
	"go.uber.org/zap"
)

// fundingControllerMigrationSQL is the idempotent upgrade from slot 30
// (append_ready) to slot 31, the funding controller.
//
// It does not rewrite global_settings. ADD COLUMN ... NOT NULL DEFAULT
// <constant> is metadata-only on Postgres 11 and newer, and the CHECK
// constraints scan a one-row table. SET LOCAL lock_timeout bounds how long
// this transaction will wait for the ACCESS EXCLUSIVE lock those statements
// take, so a busy reader is not stuck behind a queued ALTER. SET LOCAL
// ends with the transaction and does not leak onto a pooled connection.
//
// Staleness is applied at read time by
// contracts.FundingControllerState.EffectiveTargetUSD. This migration does
// not copy fallback_usd into target_usd. A row that has never been measured
// keeps the seeded target (0.0458). armed defaults to false, so nothing
// here changes customer funding until an operator arms the controller.
//
// The INSERT version must match migrationSlots' funding_controller entry
// and the same INSERT in init.sql. TestFundingControllerMigrationSlot
// fails if those three drift.
const fundingControllerMigrationSQL = `
SET LOCAL lock_timeout = '5s';

ALTER TABLE global_settings ADD COLUMN IF NOT EXISTS funding_controller_target_usd NUMERIC NOT NULL DEFAULT 0.0458;
ALTER TABLE global_settings ADD COLUMN IF NOT EXISTS funding_controller_fallback_usd NUMERIC NOT NULL DEFAULT 0.48;
ALTER TABLE global_settings ADD COLUMN IF NOT EXISTS funding_controller_upper_bound INTEGER NOT NULL DEFAULT 11;
ALTER TABLE global_settings ADD COLUMN IF NOT EXISTS funding_controller_lower_bound INTEGER NOT NULL DEFAULT 9;
ALTER TABLE global_settings ADD COLUMN IF NOT EXISTS funding_controller_step_usd NUMERIC NOT NULL DEFAULT 0.00458;
ALTER TABLE global_settings ADD COLUMN IF NOT EXISTS funding_controller_stale_hours INTEGER NOT NULL DEFAULT 36;
ALTER TABLE global_settings ADD COLUMN IF NOT EXISTS funding_controller_last_measurement_peak_refusals INTEGER;
ALTER TABLE global_settings ADD COLUMN IF NOT EXISTS funding_controller_last_measurement_at TIMESTAMP WITH TIME ZONE;
ALTER TABLE global_settings ADD COLUMN IF NOT EXISTS funding_controller_armed BOOLEAN NOT NULL DEFAULT false;
ALTER TABLE global_settings ADD COLUMN IF NOT EXISTS funding_controller_min_target_usd NUMERIC NOT NULL DEFAULT 0.0229;
ALTER TABLE global_settings ADD COLUMN IF NOT EXISTS funding_controller_max_target_usd NUMERIC NOT NULL DEFAULT 0.48;
ALTER TABLE global_settings ADD COLUMN IF NOT EXISTS funding_controller_max_step_usd NUMERIC NOT NULL DEFAULT 0.00458;
ALTER TABLE global_settings ADD COLUMN IF NOT EXISTS funding_controller_cooldown_hours INTEGER NOT NULL DEFAULT 24;
ALTER TABLE global_settings ADD COLUMN IF NOT EXISTS funding_controller_last_applied_at TIMESTAMP WITH TIME ZONE;

DO $fc$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'funding_controller_upper_gt_lower_check') THEN
        ALTER TABLE global_settings ADD CONSTRAINT funding_controller_upper_gt_lower_check CHECK (funding_controller_upper_bound > funding_controller_lower_bound);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'funding_controller_target_usd_check') THEN
        ALTER TABLE global_settings ADD CONSTRAINT funding_controller_target_usd_check CHECK (funding_controller_target_usd > 0);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'funding_controller_fallback_usd_check') THEN
        ALTER TABLE global_settings ADD CONSTRAINT funding_controller_fallback_usd_check CHECK (funding_controller_fallback_usd > 0);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'funding_controller_step_usd_check') THEN
        ALTER TABLE global_settings ADD CONSTRAINT funding_controller_step_usd_check CHECK (funding_controller_step_usd > 0);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'funding_controller_stale_hours_check') THEN
        ALTER TABLE global_settings ADD CONSTRAINT funding_controller_stale_hours_check CHECK (funding_controller_stale_hours > 0);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'funding_controller_min_target_usd_check') THEN
        ALTER TABLE global_settings ADD CONSTRAINT funding_controller_min_target_usd_check CHECK (funding_controller_min_target_usd > 0);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'funding_controller_max_target_usd_check') THEN
        ALTER TABLE global_settings ADD CONSTRAINT funding_controller_max_target_usd_check CHECK (funding_controller_max_target_usd >= funding_controller_min_target_usd);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'funding_controller_max_step_usd_check') THEN
        ALTER TABLE global_settings ADD CONSTRAINT funding_controller_max_step_usd_check CHECK (funding_controller_max_step_usd > 0);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'funding_controller_cooldown_hours_check') THEN
        ALTER TABLE global_settings ADD CONSTRAINT funding_controller_cooldown_hours_check CHECK (funding_controller_cooldown_hours >= 0);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'funding_controller_target_within_clamp_check') THEN
        ALTER TABLE global_settings ADD CONSTRAINT funding_controller_target_within_clamp_check CHECK (funding_controller_target_usd >= funding_controller_min_target_usd AND funding_controller_target_usd <= funding_controller_max_target_usd);
    END IF;
END
$fc$;

CREATE TABLE IF NOT EXISTS schema_migrations (
    version INTEGER PRIMARY KEY,
    name TEXT NOT NULL UNIQUE
);
INSERT INTO schema_migrations (version, name) VALUES (31, 'funding_controller')
ON CONFLICT (version) DO NOTHING;

CREATE TABLE IF NOT EXISTS funding_controller_events (
    id BIGSERIAL PRIMARY KEY,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    report_sha256 TEXT NOT NULL,
    report_finished_at TIMESTAMPTZ,
    peak_refusals INTEGER,
    old_target_usd NUMERIC,
    new_target_usd NUMERIC,
    direction TEXT NOT NULL,
    armed BOOLEAN NOT NULL,
    dry_run BOOLEAN NOT NULL,
    applied BOOLEAN NOT NULL,
    accepted BOOLEAN NOT NULL,
    reason TEXT NOT NULL,
    actor TEXT NOT NULL DEFAULT 'fundingcontrol'
);
CREATE UNIQUE INDEX IF NOT EXISTS funding_controller_events_accepted_report_idx
    ON funding_controller_events (report_sha256)
    WHERE accepted;
`

func migrateFundingController(ctx context.Context, tx *txn, log *zap.Logger) error {
	slot, err := migrationSlotByName("funding_controller")
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, fundingControllerMigrationSQL); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "55P03" {
			// Return a plain error so the store's retry loop, which retries
			// lock_not_available, does not queue another ACCESS EXCLUSIVE
			// request. Five seconds of waiting is the bound.
			return fmt.Errorf("funding controller migration timed out waiting for a lock on global_settings (lock_timeout 5s); refusing to queue behind it")
		}
		return err
	}
	var owner string
	if err := tx.QueryRow(ctx, `SELECT name FROM schema_migrations WHERE version = $1`, slot.version).Scan(&owner); err != nil {
		return fmt.Errorf("funding controller migration did not record slot %d: %w", slot.version, err)
	}
	if owner != slot.name {
		return fmt.Errorf("migration slot %d is recorded as %q, not %q", slot.version, owner, slot.name)
	}
	if log != nil {
		log.Debug("funding controller migration applied", zap.Int64("version", slot.version), zap.String("name", slot.name))
	}
	return nil
}
