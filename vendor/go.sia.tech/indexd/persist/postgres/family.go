package postgres

import (
	"context"
	"fmt"

	"go.sia.tech/core/types"
	"go.sia.tech/indexd/slabs"
)

// SlabAccounts returns the owning account id(s) for each of the given slabs,
// from account_slabs. A slab absent from the result has no owning account
// recorded. Sonnet packet "repair-stays-in-the-family" (2026-11-10).
//
// digest = ANY($1) follows the same []any-of-sqlHash256 argument shape used
// by the existing slab-locking query in sectors.go (PinSlabs) -- reused, not
// reinvented.
func (s *Store) SlabAccounts(slabIDs []slabs.SlabID) (map[slabs.SlabID][]int64, error) {
	if len(slabIDs) == 0 {
		return nil, nil
	}
	digestArgs := make([]any, len(slabIDs))
	for i, id := range slabIDs {
		digestArgs[i] = sqlHash256(id)
	}

	result := make(map[slabs.SlabID][]int64)
	if err := s.transaction(func(ctx context.Context, tx *txn) error {
		for k := range result {
			delete(result, k) // reuse same map if transaction retries
		}
		rows, err := tx.Query(ctx, `
			SELECT s.digest, acs.account_id
			FROM account_slabs acs
			INNER JOIN slabs s ON s.id = acs.slab_id
			WHERE s.digest = ANY($1)
		`, digestArgs)
		if err != nil {
			return err
		}
		defer rows.Close()

		for rows.Next() {
			var digest slabs.SlabID
			var accountID int64
			if err := rows.Scan((*sqlHash256)(&digest), &accountID); err != nil {
				return fmt.Errorf("failed to scan slab account: %w", err)
			}
			result[digest] = append(result[digest], accountID)
		}
		return rows.Err()
	}); err != nil {
		return nil, err
	}
	return result, nil
}

// AccountFamilyHosts returns each account's "family" -- the UNION of its
// seeded fundable-host set (account_fundable_hosts) and its holding set
// (account_slabs -> slab_sectors -> sectors.host_id), as host public keys.
// This is the EXACT SAME derivation the per-account fundable-hosts funding
// gate uses (newHostAccountsForFunding / existingHostAccountsForFunding in
// funding.go, REPORT-per-account-fundable-hosts-2026-11-09.md) -- reused via
// an identical UNION query, not reinvented. Sonnet packet
// "repair-stays-in-the-family" (2026-11-10).
func (s *Store) AccountFamilyHosts(accountIDs []int64) (map[int64]map[types.PublicKey]bool, error) {
	if len(accountIDs) == 0 {
		return nil, nil
	}

	result := make(map[int64]map[types.PublicKey]bool)
	if err := s.transaction(func(ctx context.Context, tx *txn) error {
		for k := range result {
			delete(result, k) // reuse same map if transaction retries
		}
		rows, err := tx.Query(ctx, `
			SELECT afh.account_id, h.public_key
			FROM account_fundable_hosts afh
			INNER JOIN hosts h ON h.id = afh.host_id
			WHERE afh.account_id = ANY($1)
			UNION
			SELECT acs.account_id, h.public_key
			FROM account_slabs acs
			INNER JOIN slab_sectors ss ON ss.slab_id = acs.slab_id
			INNER JOIN sectors sec ON sec.id = ss.sector_id
			INNER JOIN hosts h ON h.id = sec.host_id
			WHERE acs.account_id = ANY($1)
		`, accountIDs)
		if err != nil {
			return err
		}
		defer rows.Close()

		for rows.Next() {
			var accountID int64
			var pk types.PublicKey
			if err := rows.Scan(&accountID, (*sqlPublicKey)(&pk)); err != nil {
				return fmt.Errorf("failed to scan account family host: %w", err)
			}
			family, ok := result[accountID]
			if !ok {
				family = make(map[types.PublicKey]bool)
				result[accountID] = family
			}
			family[pk] = true
		}
		return rows.Err()
	}); err != nil {
		return nil, err
	}
	return result, nil
}
