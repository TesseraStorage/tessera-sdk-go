package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/pgconn"
	"go.uber.org/zap"
)

// ingressRankMigrationSQL is the idempotent upgrade from slot 34
// (funding_controller_ratio_band) to slot 35, ingress_rank.
//
// It adds hosts.ingress_rank, a nullable integer where 1 is the fastest
// host to WRITE to (speed only -- no price term) and NULL means "not ranked
// yet". Ties share a rank. wrvm writes it at the end of every pass, next to
// egress_rank; the app API serves it on GET /hosts (the upload host list)
// and GET /objects/:key/hosts so the SDK can sort upload picks by it.
//
// The INSERT version must match migrationSlots' ingress_rank entry and the
// same INSERT in init.sql. TestMigrationSlots fails if those three drift.
const ingressRankMigrationSQL = `
SET LOCAL lock_timeout = '5s';

ALTER TABLE hosts ADD COLUMN IF NOT EXISTS ingress_rank INTEGER;

INSERT INTO schema_migrations (version, name) VALUES (35, 'ingress_rank')
ON CONFLICT (version) DO NOTHING;
`

func migrateIngressRank(ctx context.Context, tx *txn, log *zap.Logger) error {
	slot, err := migrationSlotByName("ingress_rank")
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, ingressRankMigrationSQL); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "55P03" {
			return fmt.Errorf("ingress_rank migration timed out waiting for a lock (lock_timeout 5s); refusing to queue behind it")
		}
		return err
	}
	var owner string
	if err := tx.QueryRow(ctx, `SELECT name FROM schema_migrations WHERE version = $1`, slot.version).Scan(&owner); err != nil {
		return fmt.Errorf("ingress_rank migration did not record slot %d: %w", slot.version, err)
	}
	if owner != slot.name {
		return fmt.Errorf("migration slot %d is recorded as %q, not %q", slot.version, owner, slot.name)
	}
	if log != nil {
		log.Debug("ingress_rank migration applied", zap.Int64("version", slot.version), zap.String("name", slot.name))
	}
	return nil
}
