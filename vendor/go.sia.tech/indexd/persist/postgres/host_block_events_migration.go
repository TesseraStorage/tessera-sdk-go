package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/pgconn"
	"go.uber.org/zap"
)

// host_block_events_migration.go -- slot 37.
//
// Minimal audit trail for blocklisting decisions. The repair-wave incident
// (2026-12-09) took hours of inference because nothing captured the host's
// price at the moment it was blocked: the hosts table only holds the CURRENT
// settings, so "why was host 199 blocked on Dec 5" had to be reconstructed
// from today's price and a rate series. One row per block event fixes that,
// and it is written only when a host is blocked, which is a rare event.
//
// The INSERT version must match migrationSlots' host_block_events entry and the
// same INSERT in init.sql. TestMigrationSlots fails if those three drift.
const hostBlockEventsMigrationSQL = `
SET LOCAL lock_timeout = '5s';

CREATE TABLE IF NOT EXISTS host_block_events (
    id BIGSERIAL PRIMARY KEY,
    observed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    public_key BYTEA NOT NULL CHECK (LENGTH(public_key) = 32),
    reasons TEXT[] NOT NULL,
    health BOOLEAN NOT NULL, -- true when at least one reason means "cannot serve"
    egress_price NUMERIC(50,0) NOT NULL,
    ingress_price NUMERIC(50,0) NOT NULL,
    storage_price NUMERIC(50,0) NOT NULL,
    collateral NUMERIC(50,0) NOT NULL,
    contract_price NUMERIC(50,0) NOT NULL,
    free_sector_price NUMERIC(50,0) NOT NULL,
    sc_usd_rate NUMERIC -- NULL when no fresh rate was available at block time
);
CREATE INDEX IF NOT EXISTS host_block_events_pk_idx ON host_block_events (public_key, observed_at DESC);

INSERT INTO schema_migrations (version, name) VALUES (37, 'host_block_events')
ON CONFLICT (version) DO NOTHING;
`

func migrateHostBlockEvents(ctx context.Context, tx *txn, log *zap.Logger) error {
	slot, err := migrationSlotByName("host_block_events")
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, hostBlockEventsMigrationSQL); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "55P03" {
			return fmt.Errorf("host_block_events migration timed out waiting for a lock (lock_timeout 5s); refusing to queue behind it")
		}
		return err
	}
	var owner string
	if err := tx.QueryRow(ctx, `SELECT name FROM schema_migrations WHERE version = $1`, slot.version).Scan(&owner); err != nil {
		return fmt.Errorf("host_block_events migration did not record slot %d: %w", slot.version, err)
	}
	if owner != slot.name {
		return fmt.Errorf("migration slot %d is recorded as %q, not %q", slot.version, owner, slot.name)
	}
	if log != nil {
		log.Debug("host_block_events migration applied", zap.Int64("version", slot.version), zap.String("name", slot.name))
	}
	return nil
}
