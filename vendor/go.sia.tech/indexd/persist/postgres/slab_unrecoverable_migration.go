package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/pgconn"
	"go.uber.org/zap"
)

// slab_unrecoverable_migration.go -- slot 36.
//
// Ports upstream indexd's give-up mechanism for slabs that cannot be recovered.
// Our fork never had it: `UnhealthySlabs` had no unrecoverable filter and
// `applyMigrationResult` returned early on a failed recovery without recording
// anything, so a slab that could not be reconstructed was retried forever (the
// only brake was the 1h claim floor in UnhealthySlabs). Upstream instead counts
// failures only while the slab is below MinShards of stored sectors, and marks
// the slab unrecoverable once that has persisted for RecoveryWindow (30 days).
//
// Two nullable columns, deliberately not upstream's 'epoch' sentinel plus a
// separate `unrecoverable` boolean: nothing in this fork calls
// MarkSlabUnrecoverable for a permanent case, so NULL means "never marked" and a
// timestamp means "failing since". A successful recovery clears both.
//
// The INSERT version must match migrationSlots' slab_unrecoverable entry and the
// same INSERT in init.sql. TestMigrationSlots fails if those three drift.
const slabUnrecoverableMigrationSQL = `
SET LOCAL lock_timeout = '5s';

ALTER TABLE slabs ADD COLUMN IF NOT EXISTS unrecoverable_since TIMESTAMPTZ;
ALTER TABLE slabs ADD COLUMN IF NOT EXISTS unrecoverable_reason TEXT;

INSERT INTO schema_migrations (version, name) VALUES (36, 'slab_unrecoverable')
ON CONFLICT (version) DO NOTHING;
`

func migrateSlabUnrecoverable(ctx context.Context, tx *txn, log *zap.Logger) error {
	slot, err := migrationSlotByName("slab_unrecoverable")
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, slabUnrecoverableMigrationSQL); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "55P03" {
			return fmt.Errorf("slab_unrecoverable migration timed out waiting for a lock (lock_timeout 5s); refusing to queue behind it")
		}
		return err
	}
	var owner string
	if err := tx.QueryRow(ctx, `SELECT name FROM schema_migrations WHERE version = $1`, slot.version).Scan(&owner); err != nil {
		return fmt.Errorf("slab_unrecoverable migration did not record slot %d: %w", slot.version, err)
	}
	if owner != slot.name {
		return fmt.Errorf("migration slot %d is recorded as %q, not %q", slot.version, owner, slot.name)
	}
	if log != nil {
		log.Debug("slab_unrecoverable migration applied", zap.Int64("version", slot.version), zap.String("name", slot.name))
	}
	return nil
}
