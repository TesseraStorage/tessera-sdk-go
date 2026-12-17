package postgres

import (
	"context"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.sia.tech/core/types"
)

// NewPrimaryHostProvider builds the function slabs.WithPrimaryHostProvider
// expects, given a connection to the moneyd/fleet database. It queries
// writable_pairs (tier='primary') MINUS host_sideline (null or expired =
// not sidelined) -- the exact same tier + LEFT JOIN host_sideline +
// NULL/expired predicate dataplane/hostfilter/main.go's refreshL3 already
// uses to compute S for the Primary tier, reused rather than reinvented, with
// the Push-list/host_geo columns it doesn't need dropped. Sonnet packet
// "repair-stays-in-the-family" (2026-11-10).
func (s *Store) NewPrimaryHostProvider(fleetPool *pgxpool.Pool) func(ctx context.Context) (map[types.PublicKey]bool, error) {
	return func(ctx context.Context) (map[types.PublicKey]bool, error) {
		rows, err := fleetPool.Query(ctx, `
			SELECT wp.host_key
			FROM writable_pairs wp
			LEFT JOIN host_sideline hs ON hs.host_key = wp.host_key
			WHERE wp.tier = 'primary'
			  AND (hs.sideline_until IS NULL OR hs.sideline_until <= now())
		`)
		if err != nil {
			return nil, fmt.Errorf("failed to query primary host set: %w", err)
		}
		defer rows.Close()

		primary := make(map[types.PublicKey]bool)
		for rows.Next() {
			var hostKey string
			if err := rows.Scan(&hostKey); err != nil {
				return nil, fmt.Errorf("failed to scan primary host key: %w", err)
			}
			var pk types.PublicKey
			// writable_pairs.host_key is stored as "ed25519:<64 hex chars>";
			// types.PublicKey's own UnmarshalText handles that prefix
			// directly. Same parsing cmd/wrvm/main.go's parseHostKey uses.
			if err := pk.UnmarshalText([]byte(strings.TrimSpace(hostKey))); err != nil {
				return nil, fmt.Errorf("failed to parse primary host key %q: %w", hostKey, err)
			}
			primary[pk] = true
		}
		if err := rows.Err(); err != nil {
			return nil, fmt.Errorf("failed to read primary host set: %w", err)
		}
		return primary, nil
	}
}
