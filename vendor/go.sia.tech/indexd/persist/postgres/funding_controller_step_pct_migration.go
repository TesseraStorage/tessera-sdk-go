package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/pgconn"
	"go.uber.org/zap"
)

// fundingControllerStepPctMigrationSQL is the idempotent upgrade from slot 31
// (funding_controller) to slot 32, funding_controller_step_pct.
//
// It adds a proportional step (fraction of the current target) alongside
// the existing fixed-dollar funding_controller_step_usd column.
// funding_controller_step_usd is left in place, unused by the reducer's
// step calculation from this point on, so existing rows and any dashboard
// reading it keep a value and nothing has to backfill a NULL.
//
// The INSERT version must match migrationSlots' funding_controller_step_pct
// entry and the same INSERT in init.sql. TestMigrationSlots fails if those
// three drift.
const fundingControllerStepPctMigrationSQL = `
SET LOCAL lock_timeout = '5s';

ALTER TABLE global_settings ADD COLUMN IF NOT EXISTS funding_controller_step_pct NUMERIC NOT NULL DEFAULT 0.01;

DO $fcsp$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'funding_controller_step_pct_check') THEN
        ALTER TABLE global_settings ADD CONSTRAINT funding_controller_step_pct_check CHECK (funding_controller_step_pct > 0);
    END IF;
END
$fcsp$;

INSERT INTO schema_migrations (version, name) VALUES (32, 'funding_controller_step_pct')
ON CONFLICT (version) DO NOTHING;
`

func migrateFundingControllerStepPct(ctx context.Context, tx *txn, log *zap.Logger) error {
	slot, err := migrationSlotByName("funding_controller_step_pct")
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, fundingControllerStepPctMigrationSQL); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "55P03" {
			return fmt.Errorf("funding controller step_pct migration timed out waiting for a lock on global_settings (lock_timeout 5s); refusing to queue behind it")
		}
		return err
	}
	var owner string
	if err := tx.QueryRow(ctx, `SELECT name FROM schema_migrations WHERE version = $1`, slot.version).Scan(&owner); err != nil {
		return fmt.Errorf("funding controller step_pct migration did not record slot %d: %w", slot.version, err)
	}
	if owner != slot.name {
		return fmt.Errorf("migration slot %d is recorded as %q, not %q", slot.version, owner, slot.name)
	}
	if log != nil {
		log.Debug("funding controller step_pct migration applied", zap.Int64("version", slot.version), zap.String("name", slot.name))
	}
	return nil
}
