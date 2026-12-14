package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/pgconn"
	"go.uber.org/zap"
)

// egressRankMigrationSQL is the idempotent upgrade from slot 32
// (funding_controller_step_pct) to slot 33, egress_rank.
//
// It adds hosts.egress_rank, a nullable integer where 1 is the best
// (cheapest + fastest) host and NULL means "not ranked yet". Ties are
// allowed and share a rank. wrvm writes it at the end of every pass; the
// app API serves it on GET /objects/:key/hosts so the SDK can sort by it.
// It also adds the blend knob global_settings.egress_rank_price_weight
// (0..1): weight on price, speed gets 1 - weight.
//
// The INSERT version must match migrationSlots' egress_rank entry and the
// same INSERT in init.sql. TestMigrationSlots fails if those three drift.
const egressRankMigrationSQL = `
SET LOCAL lock_timeout = '5s';

ALTER TABLE hosts ADD COLUMN IF NOT EXISTS egress_rank INTEGER;
ALTER TABLE global_settings ADD COLUMN IF NOT EXISTS egress_rank_price_weight NUMERIC NOT NULL DEFAULT 0.5;

DO $er$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'egress_rank_price_weight_check') THEN
        ALTER TABLE global_settings ADD CONSTRAINT egress_rank_price_weight_check CHECK (egress_rank_price_weight >= 0 AND egress_rank_price_weight <= 1);
    END IF;
END
$er$;

INSERT INTO schema_migrations (version, name) VALUES (33, 'egress_rank')
ON CONFLICT (version) DO NOTHING;
`

func migrateEgressRank(ctx context.Context, tx *txn, log *zap.Logger) error {
	slot, err := migrationSlotByName("egress_rank")
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, egressRankMigrationSQL); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "55P03" {
			return fmt.Errorf("egress_rank migration timed out waiting for a lock (lock_timeout 5s); refusing to queue behind it")
		}
		return err
	}
	var owner string
	if err := tx.QueryRow(ctx, `SELECT name FROM schema_migrations WHERE version = $1`, slot.version).Scan(&owner); err != nil {
		return fmt.Errorf("egress_rank migration did not record slot %d: %w", slot.version, err)
	}
	if owner != slot.name {
		return fmt.Errorf("migration slot %d is recorded as %q, not %q", slot.version, owner, slot.name)
	}
	if log != nil {
		log.Debug("egress_rank migration applied", zap.Int64("version", slot.version), zap.String("name", slot.name))
	}
	return nil
}
