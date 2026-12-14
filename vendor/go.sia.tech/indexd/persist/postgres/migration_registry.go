package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

// assertRecordedMigrations refuses to start when db_version has reached the
// append_ready slot (or anything after it, including the funding controller)
// but schema_migrations does not contain that slot's name. A collided sibling
// migration would otherwise look applied, because the only record used to
// be the integer version.
func assertRecordedMigrations(ctx context.Context, pool *pgxpool.Pool) error {
	if err := validateMigrationSlots(); err != nil {
		return err
	}
	floor, err := migrationSlotByName("append_ready")
	if err != nil {
		return err
	}
	version := getDBVersion(ctx, pool)
	for _, slot := range migrationSlots {
		if slot.version < floor.version || slot.version > version {
			continue
		}
		var name string
		if err := pool.QueryRow(ctx, `SELECT name FROM schema_migrations WHERE version = $1`, slot.version).Scan(&name); err != nil {
			return fmt.Errorf("database version %d has reached migration slot %d (%s) but schema_migrations has no row for it: %w. Refusing to start so a collided migration cannot be skipped. Renumber the other migration before deploying", version, slot.version, slot.name, err)
		}
		if name != slot.name {
			return fmt.Errorf("database migration slot %d is recorded as %q, this binary has %q. Refusing to start. Renumber one side so the slots stay unique and contiguous", slot.version, name, slot.name)
		}
	}
	return nil
}
