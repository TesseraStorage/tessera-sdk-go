package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"

	proto "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/indexd/accounts"
)

// Accounts returns a list of account keys.
func (s *Store) Accounts(offset, limit int, opts ...accounts.QueryAccountsOpt) (accs []accounts.Account, err error) {
	if err := validateOffsetLimit(offset, limit); err != nil {
		return nil, err
	} else if limit == 0 {
		return nil, nil
	}

	var queryOpts accounts.QueryAccountsOptions
	for _, opt := range opts {
		opt(&queryOpts)
	}

	if err := s.transaction(func(ctx context.Context, tx *txn) (err error) {
		accs = accs[:0] // reuse same slice if transaction retries

		var connectKeyID sql.NullInt64
		if queryOpts.ConnectKey != nil {
			if err := tx.QueryRow(ctx, `SELECT id FROM app_connect_keys WHERE app_key = $1`, *queryOpts.ConnectKey).Scan(&connectKeyID); errors.Is(err, sql.ErrNoRows) {
				return accounts.ErrKeyNotFound
			} else if err != nil {
				return fmt.Errorf("failed to get connect key ID: %w", err)
			}
		}

		rows, err := tx.Query(ctx, `
			SELECT a.public_key, ak.app_key, a.max_pinned_data, q.max_pinned_data, ak.pinned_data, a.pinned_data, a.pinned_size, COALESCE(ahr.ready_hosts, 0) >= $4, a.app_id, a.name, a.description, a.logo_url, a.service_url, a.last_used
			FROM accounts a
			INNER JOIN app_connect_keys ak ON ak.id = a.connect_key_id
			INNER JOIN quotas q ON q.name = ak.quota_name
			LEFT JOIN LATERAL (
				SELECT COUNT(*) AS ready_hosts
				FROM (
					SELECT ah.host_id
					FROM account_hosts ah
					WHERE ah.account_id = a.id
					  AND ah.consecutive_failed_funds = 0
					LIMIT $4
				) ready
			) ahr ON TRUE
			WHERE a.deleted_at IS NULL AND
			($1::integer IS NULL OR connect_key_id = $1::integer)
			ORDER BY a.id
			LIMIT $2 OFFSET $3
			`, connectKeyID, limit, offset, accounts.ReadyHostThreshold)
		if err != nil {
			return fmt.Errorf("failed to query accounts: %w", err)
		}
		defer rows.Close()

		for rows.Next() {
			account, err := scanAccount(rows)
			if err != nil {
				return fmt.Errorf("failed to scan account key: %w", err)
			}
			accs = append(accs, account)
		}
		return rows.Err()
	}); err != nil {
		return nil, err
	}

	return accs, nil
}

// Account returns information about the account with the given public key.
func (s *Store) Account(ak types.PublicKey) (accounts.Account, error) {
	var account accounts.Account
	account.AccountKey = proto.Account(ak) // no need to fetch key
	err := s.transaction(func(ctx context.Context, tx *txn) (err error) {
		account, err = scanAccount(tx.QueryRow(ctx, `SELECT a.public_key, ak.app_key, a.max_pinned_data, q.max_pinned_data, ak.pinned_data, a.pinned_data, a.pinned_size, COALESCE(ahr.ready_hosts, 0) >= $2, a.app_id, a.name, a.description, a.logo_url, a.service_url, a.last_used
FROM accounts a
INNER JOIN app_connect_keys ak ON ak.id = a.connect_key_id
INNER JOIN quotas q ON q.name = ak.quota_name
LEFT JOIN LATERAL (
	SELECT COUNT(*) AS ready_hosts
	FROM (
		SELECT ah.host_id
		FROM account_hosts ah
		WHERE ah.account_id = a.id
		  AND ah.consecutive_failed_funds = 0
		LIMIT $2
	) ready
) ahr ON TRUE
WHERE public_key = $1`, sqlPublicKey(ak), accounts.ReadyHostThreshold))
		return err
	})
	return account, err
}

// HasAccount reports whether an account with the given public key exists and
// has not been soft-deleted. As a side effect, when the account exists its
// last_used timestamp is bumped to NOW() so we can track active accounts.
func (s *Store) HasAccount(ak types.PublicKey) (bool, error) {
	var exists bool
	if err := s.transaction(func(ctx context.Context, tx *txn) error {
		err := tx.QueryRow(ctx, `UPDATE accounts SET last_used = NOW() WHERE public_key = $1 AND deleted_at IS NULL RETURNING TRUE`, sqlPublicKey(ak)).Scan(&exists)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		return err
	}); err != nil {
		return false, fmt.Errorf("failed to check if account exists: %w", err)
	}
	return exists, nil
}

// DeleteAccount soft deletes the account in the database with the given account
// key. The account's pinned totals are reclaimed from its connect key
// immediately so freed space is reflected right away; the account's objects,
// slabs and the row itself are cleaned up later by PruneAccounts.
func (s *Store) DeleteAccount(acc proto.Account) error {
	return s.transaction(func(ctx context.Context, tx *txn) error {
		// mark the account deleted and decrement the connect key's pinned totals
		// by the account's current usage
		var deleted bool
		err := tx.QueryRow(ctx, `
WITH deleted AS (
	UPDATE accounts SET deleted_at = NOW()
	WHERE public_key = $1 AND deleted_at IS NULL
	RETURNING connect_key_id, pinned_data, pinned_size
)
UPDATE app_connect_keys ack
SET pinned_data = ack.pinned_data - deleted.pinned_data,
	pinned_size = ack.pinned_size - deleted.pinned_size
FROM deleted
WHERE ack.id = deleted.connect_key_id
RETURNING TRUE`, sqlPublicKey(acc)).Scan(&deleted)
		if errors.Is(err, sql.ErrNoRows) {
			return accounts.ErrNotFound
		} else if err != nil {
			return fmt.Errorf("failed to delete account: %w", err)
		}
		return nil
	})
}

// UpdateAccount updates the given account with any non-null fields provided.
func (s *Store) UpdateAccount(ak types.PublicKey, updates accounts.UpdateAccountRequest) error {
	if updates.MaxPinnedData == nil {
		return nil // no changes
	}
	return s.transaction(func(ctx context.Context, tx *txn) error {
		res, err := tx.Exec(ctx, `UPDATE accounts SET max_pinned_data = $1 WHERE public_key = $2 AND deleted_at IS NULL`, *updates.MaxPinnedData, sqlPublicKey(ak))
		if err != nil {
			return fmt.Errorf("failed to update max pinned data: %w", err)
		} else if res.RowsAffected() != 1 {
			return accounts.ErrNotFound
		}
		return nil
	})
}

// SetFundingPaused sets or clears the funding_paused flag on an account
// (Sonnet packet "standing-gate slice 2 (funder pause)", 2026-09-10). This is
// the soft, reversible per-account funding lever: the shared host contract
// and this account's pins/objects are never touched -- only whether the
// funding queries in funding.go will pick this account up for its next
// top-up. Same deleted_at IS NULL guard as UpdateAccount, so pausing a
// soft-deleted account is a no-op ErrNotFound, not a silent success.
func (s *Store) SetFundingPaused(ak types.PublicKey, paused bool) error {
	return s.transaction(func(ctx context.Context, tx *txn) error {
		res, err := tx.Exec(ctx, `UPDATE accounts SET funding_paused = $1 WHERE public_key = $2 AND deleted_at IS NULL`, paused, sqlPublicKey(ak))
		if err != nil {
			return fmt.Errorf("failed to update funding_paused: %w", err)
		} else if res.RowsAffected() != 1 {
			return accounts.ErrNotFound
		}
		return nil
	})
}

// AddAccountFundingBudget atomically credits deltaUSD to the funding budget of
// the account with the given public key (P3a). The credit is identified by
// creditID, which is globally unique: replaying the same credit is a no-op
// returning the current state, while reusing a credit already applied to a
// different account returns ErrCreditIDReused. The event row and the budget
// update happen in one transaction, so concurrent increments cannot
// double-apply or lose an update. A negative delta returns ErrInvalidDelta
// and an unknown account returns ErrNotFound.
func (s *Store) AddAccountFundingBudget(ctx context.Context, pk types.PublicKey, creditID int64, deltaUSD float64) (accounts.FundingBudget, error) {
	if deltaUSD < 0 {
		return accounts.FundingBudget{}, accounts.ErrInvalidDelta
	}

	var fb accounts.FundingBudget
	err := s.transaction(func(ctx context.Context, tx *txn) error {
		var accountID int64
		if err := tx.QueryRow(ctx, `SELECT id FROM accounts WHERE public_key = $1 AND deleted_at IS NULL`, sqlPublicKey(pk)).Scan(&accountID); errors.Is(err, sql.ErrNoRows) {
			return accounts.ErrNotFound
		} else if err != nil {
			return fmt.Errorf("failed to get account ID: %w", err)
		}

		res, err := tx.Exec(ctx, `INSERT INTO account_funding_budget_events (account_id, credit_id, delta_usd) VALUES ($1, $2, $3) ON CONFLICT (credit_id) DO NOTHING`, accountID, creditID, deltaUSD)
		if err != nil {
			return fmt.Errorf("failed to insert funding budget event: %w", err)
		}

		if res.RowsAffected() == 0 {
			// the credit was already applied: reuse by another account is an
			// error, a replay by this account is a no-op that returns the
			// winner's state
			var winnerID int64
			if err := tx.QueryRow(ctx, `SELECT account_id FROM account_funding_budget_events WHERE credit_id = $1`, creditID).Scan(&winnerID); err != nil {
				return fmt.Errorf("failed to get funding budget event account: %w", err)
			} else if winnerID != accountID {
				return accounts.ErrCreditIDReused
			}
			if err := tx.QueryRow(ctx, `SELECT funding_budget_usd IS NOT NULL, COALESCE(funding_budget_usd, 0)::float8, funding_spent_usd::float8 FROM accounts WHERE id = $1`, accountID).Scan(&fb.Enforced, &fb.BudgetUsd, &fb.SpentUsd); err != nil {
				return fmt.Errorf("failed to get funding budget: %w", err)
			}
			return nil
		}

		if err := tx.QueryRow(ctx, `UPDATE accounts SET funding_budget_usd = COALESCE(funding_budget_usd, 0) + $1 WHERE id = $2 RETURNING funding_budget_usd IS NOT NULL, funding_budget_usd::float8, funding_spent_usd::float8`, deltaUSD, accountID).Scan(&fb.Enforced, &fb.BudgetUsd, &fb.SpentUsd); errors.Is(err, sql.ErrNoRows) {
			return accounts.ErrNotFound
		} else if err != nil {
			return fmt.Errorf("failed to add funding budget: %w", err)
		}
		return nil
	})
	if err != nil {
		return accounts.FundingBudget{}, err
	}
	return fb, nil
}

// addAccountFundingSpendTx atomically adds usd to the account's
// funding_spent_usd. The addition happens in a single UPDATE so concurrent
// funding passes can never lose an update.
func addAccountFundingSpendTx(ctx context.Context, tx *txn, accountID int64, usd float64) error {
	res, err := tx.Exec(ctx, `UPDATE accounts SET funding_spent_usd = funding_spent_usd + $1 WHERE id = $2`, usd, accountID)
	if err != nil {
		return fmt.Errorf("failed to add funding spend: %w", err)
	} else if res.RowsAffected() != 1 {
		return accounts.ErrNotFound
	}
	return nil
}

// AddAccountFundingSpend atomically adds the USD value of a replenishment to
// the given account's funding spend (P3a). A negative usd returns
// ErrInvalidDelta and an unknown (or soft-deleted) account returns
// ErrNotFound.
func (s *Store) AddAccountFundingSpend(ctx context.Context, pk types.PublicKey, usd float64) error {
	if usd < 0 {
		return accounts.ErrInvalidDelta
	}
	return s.fundingTransaction(ctx, func(ctx context.Context, tx *txn) error {
		var accountID int64
		if err := tx.QueryRow(ctx, `SELECT id FROM accounts WHERE public_key = $1 AND deleted_at IS NULL`, sqlPublicKey(pk)).Scan(&accountID); errors.Is(err, sql.ErrNoRows) {
			return accounts.ErrNotFound
		} else if err != nil {
			return fmt.Errorf("failed to get account ID: %w", err)
		}
		return addAccountFundingSpendTx(ctx, tx, accountID, usd)
	})
}

// ReserveAccountFunding atomically reserves up to maxUSD of the remaining
// funding budget (budget - spent) of the enforced account with the given
// public key by adding it to funding_spent_usd before a deposit is made
// (Money-10 balance-capped prepay). It returns the reserved amount; 0 means
// the account is unenforced, unknown, deleted or has no budget left.
// Concurrent reservations serialize on the account row, so together they can
// never exceed the budget.
func (s *Store) ReserveAccountFunding(ctx context.Context, pk types.PublicKey, maxUSD float64) (float64, error) {
	if !(maxUSD > 0) {
		return 0, nil
	}
	var reserved float64
	err := s.transaction(func(ctx context.Context, tx *txn) error {
		err := tx.QueryRow(ctx, `
			WITH c AS (
				SELECT id, LEAST($2::numeric, funding_budget_usd - funding_spent_usd) AS r
				FROM accounts
				WHERE public_key = $1 AND deleted_at IS NULL AND funding_budget_usd IS NOT NULL
				FOR UPDATE
			)
			UPDATE accounts a SET funding_spent_usd = a.funding_spent_usd + c.r
			FROM c WHERE a.id = c.id AND c.r > 0
			RETURNING c.r::float8`, sqlPublicKey(pk), maxUSD).Scan(&reserved)
		if errors.Is(err, sql.ErrNoRows) {
			reserved = 0
			return nil
		} else if err != nil {
			return fmt.Errorf("failed to reserve funding budget: %w", err)
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return reserved, nil
}

// SettleAccountFundingReservation replaces a reservation made by
// ReserveAccountFunding with the USD value that was actually deposited:
// funding_spent_usd moves by actualUSD - reservedUSD (floored at 0). An
// unknown or deleted account is a no-op.
func (s *Store) SettleAccountFundingReservation(ctx context.Context, pk types.PublicKey, reservedUSD, actualUSD float64) error {
	if reservedUSD < 0 || actualUSD < 0 {
		return accounts.ErrInvalidDelta
	}
	delta := actualUSD - reservedUSD
	if delta == 0 {
		return nil
	}
	return s.transaction(func(ctx context.Context, tx *txn) error {
		if _, err := tx.Exec(ctx, `UPDATE accounts SET funding_spent_usd = GREATEST(0, funding_spent_usd + $1) WHERE public_key = $2`, delta, sqlPublicKey(pk)); err != nil {
			return fmt.Errorf("failed to settle funding reservation: %w", err)
		}
		return nil
	})
}

// RecordAccountDeposits adds the hastings deposited into each account's
// ephemeral account on the host with the given public key to the cumulative
// account_host_deposits ledger. Zero deposits and unknown accounts or hosts
// are skipped.
func (s *Store) RecordAccountDeposits(ctx context.Context, hk types.PublicKey, deposits map[types.PublicKey]types.Currency) error {
	return s.fundingTransaction(ctx, func(ctx context.Context, tx *txn) error {
		for pk, amount := range deposits {
			if amount.IsZero() {
				continue
			}
			if _, err := tx.Exec(ctx, `
				INSERT INTO account_host_deposits (account_id, host_id, deposited_hastings, deposits, updated_at)
				SELECT a.id, h.id, $3::numeric, 1, NOW()
				FROM accounts a, hosts h
				WHERE a.public_key = $1 AND h.public_key = $2
				ON CONFLICT (account_id, host_id) DO UPDATE SET
					deposited_hastings = account_host_deposits.deposited_hastings + EXCLUDED.deposited_hastings,
					deposits = account_host_deposits.deposits + 1,
					updated_at = NOW()`, sqlPublicKey(pk), sqlPublicKey(hk), amount.ExactString()); err != nil {
				return fmt.Errorf("failed to record account deposit: %w", err)
			}
		}
		return nil
	})
}

// TouchAccountsLastUsed bumps accounts.last_used to NOW() for every account
// key given. Sonnet packet "WRVM-pattern last_used / fundable durable fix"
// (2026-11-25): called only after a successful fund
// (contracts.AccountManager.TouchAccountsLastUsed's doc has the full
// rationale) -- this lets an account whose real workload never calls
// indexd's signed HTTP API (e.g. cmd/wrvm, direct RHP4 writes) keep itself
// inside the 7-day AccountActivityThreshold forever, once it has had one
// real fund cycle. Soft-deleted accounts are left alone; an empty or
// all-unknown input is a no-op, not an error.
func (s *Store) TouchAccountsLastUsed(ctx context.Context, pks []types.PublicKey) error {
	if len(pks) == 0 {
		return nil
	}
	keys := make([]sqlPublicKey, len(pks))
	for i, pk := range pks {
		keys[i] = sqlPublicKey(pk)
	}
	return s.transaction(func(ctx context.Context, tx *txn) error {
		if _, err := tx.Exec(ctx, `UPDATE accounts SET last_used = NOW() WHERE public_key = ANY($1) AND deleted_at IS NULL`, keys); err != nil {
			return fmt.Errorf("failed to touch accounts last_used: %w", err)
		}
		return nil
	})
}

// AddFundableHosts persists hostKeys as the seeded fundable-host candidate
// set for the account with public key pk (Sonnet packet "per-account
// fundable hosts", 2026-11-09). It is additive and idempotent: a host
// already recorded for this account (same or an earlier call) keeps its
// original added_at/source. This set is one half of the funding loop's
// fundable-set gate in persist/postgres/funding.go -- the other half,
// holding hosts, is always derived from account_slabs/slab_sectors/sectors
// and never written here. Unknown accounts or host keys are skipped rather
// than erroring, since the caller (dataplane/hostfilter) computes the host
// list from its own live l3Store snapshot and a stale/unknown host key is
// not actionable.
func (s *Store) AddFundableHosts(ctx context.Context, pk types.PublicKey, hostKeys []types.PublicKey, source string) error {
	if len(hostKeys) == 0 {
		return nil
	}
	if source == "" {
		source = "seed"
	}
	return s.transaction(func(ctx context.Context, tx *txn) error {
		for _, hk := range hostKeys {
			if _, err := tx.Exec(ctx, `
				INSERT INTO account_fundable_hosts (account_id, host_id, added_at, source)
				SELECT a.id, h.id, NOW(), $3
				FROM accounts a, hosts h
				WHERE a.public_key = $1 AND h.public_key = $2 AND a.deleted_at IS NULL
				ON CONFLICT (account_id, host_id) DO NOTHING`, sqlPublicKey(pk), sqlPublicKey(hk), source); err != nil {
				return fmt.Errorf("failed to add fundable host: %w", err)
			}
		}
		// Packet "fundable-set ceiling is a CPU storm" (2026-11-10): recompute
		// the ceiling flag ONCE per call (not once per hostKeys entry above),
		// in the same transaction as the inserts, so the write that can grow
		// the set is also the write that re-derives whether it crossed the
		// ceiling -- the funding pass never has to run FundableSetSize itself.
		if err := refreshFundableSetCeilingFlagTx(ctx, tx, pk); err != nil {
			return fmt.Errorf("failed to refresh fundable-set ceiling flag: %w", err)
		}
		return nil
	})
}

// FundableSetSize returns the number of distinct hosts in pk's effective
// fundable set (account_fundable_hosts UNION the holding-host derivation),
// mirroring the funding path's gate in persist/postgres/funding.go. Used as
// the basis for the flat, non-balance-derived safety ceiling (Sonnet packet
// "deprecate balance-capped headroom", 2026-11-09) that replaces the
// Money-10 reservation as the only remaining bound on funding. An unknown
// account returns 0, not an error -- the caller treats that the same as "no
// candidates", which is already correct (nothing to fund).
//
// This is the expensive, exact query (COUNT DISTINCT over account_slabs ->
// slab_sectors -> sectors for accounts with a large holding set, e.g. ~220ms
// for a 100k-sector-row account). Sonnet packet "fundable-set ceiling is a
// CPU storm" (2026-11-10) moved the funding pass's PER-HOST, PER-PASS call
// off this query entirely (see FundableSetOverCeiling below) -- this
// function now runs only from the WRITE paths that can grow a set
// (AddFundableHosts, RefreshFundableSetCeilingFlagForSlab) plus any
// diagnostic/admin caller that wants the exact number.
func (s *Store) FundableSetSize(ctx context.Context, pk types.PublicKey) (int, error) {
	var n int
	err := s.transaction(func(ctx context.Context, tx *txn) error {
		return tx.QueryRow(ctx, `
			SELECT COUNT(DISTINCT host_id) FROM (
				SELECT afh.host_id FROM account_fundable_hosts afh
				INNER JOIN accounts a ON a.id = afh.account_id
				WHERE a.public_key = $1
				UNION
				SELECT sec.host_id FROM account_slabs acs
				INNER JOIN accounts a ON a.id = acs.account_id
				INNER JOIN slab_sectors ss ON ss.slab_id = acs.slab_id
				INNER JOIN sectors sec ON sec.id = ss.sector_id
				WHERE a.public_key = $1
			) fundable`, sqlPublicKey(pk)).Scan(&n)
	})
	return n, err
}

// FundableSetOverCeiling reads the cheap, indexed fundable_set_over_ceiling
// flag on pk's own accounts row -- an O(1) primary-key lookup, not the
// ~100k-row DISTINCT scan FundableSetSize runs. Sonnet packet "fundable-set
// ceiling is a CPU storm" (2026-11-10): this is what the funding pass's
// per-host ceiling check (contracts/funding.go's enforceFundableSetCeiling)
// now calls instead of FundableSetSize, since the flag can only change when
// a write actually grows the set (AddFundableHosts,
// RefreshFundableSetCeilingFlagForSlab), never merely by funding a host. An
// unknown account returns false, not an error -- same "no candidates, don't
// defer" semantics FundableSetSize already had for an unknown account
// returning 0.
func (s *Store) FundableSetOverCeiling(ctx context.Context, pk types.PublicKey) (bool, error) {
	var over bool
	err := s.transaction(func(ctx context.Context, tx *txn) error {
		err := tx.QueryRow(ctx, `SELECT fundable_set_over_ceiling FROM accounts WHERE public_key = $1 AND deleted_at IS NULL`, sqlPublicKey(pk)).Scan(&over)
		if errors.Is(err, sql.ErrNoRows) {
			over = false
			return nil
		}
		return err
	})
	return over, err
}

// refreshFundableSetCeilingFlagTx recomputes the exact fundable-set size for
// pk and persists accountFundingSafetyCeilingHosts's verdict into accounts.
// fundable_set_over_ceiling, in a single round trip (a CTE feeding the
// UPDATE), within the caller's own transaction so the write that grew the
// set and the flag it sets land atomically together. A no-op (0 rows
// updated) for an unknown account, same as FundableSetSize's "0, not an
// error" treatment of one.
func refreshFundableSetCeilingFlagTx(ctx context.Context, tx *txn, pk types.PublicKey) error {
	_, err := tx.Exec(ctx, `
		WITH n AS (
			SELECT COUNT(DISTINCT host_id) AS cnt FROM (
				SELECT afh.host_id FROM account_fundable_hosts afh
				INNER JOIN accounts a ON a.id = afh.account_id
				WHERE a.public_key = $1
				UNION
				SELECT sec.host_id FROM account_slabs acs
				INNER JOIN accounts a ON a.id = acs.account_id
				INNER JOIN slab_sectors ss ON ss.slab_id = acs.slab_id
				INNER JOIN sectors sec ON sec.id = ss.sector_id
				WHERE a.public_key = $1
			) fundable
		)
		UPDATE accounts SET fundable_set_over_ceiling = (n.cnt > 2000)
		FROM n WHERE accounts.public_key = $1`, sqlPublicKey(pk))
	return err
}

// SetAccountFundingHeadroom sets the funding budget of the enforced account
// with the given public key to its current spend plus headroomUSD (Money-10
// balance-capped prepay): the funding loop can then deposit at most
// headroomUSD more until the next call. An unenforced (NULL budget) account
// returns ErrFundingNotEnforced, an unknown account ErrNotFound and a negative
// or non-finite headroom ErrInvalidDelta.
func (s *Store) SetAccountFundingHeadroom(ctx context.Context, pk types.PublicKey, headroomUSD float64) (accounts.FundingBudget, error) {
	if !(headroomUSD >= 0) || math.IsInf(headroomUSD, 0) {
		return accounts.FundingBudget{}, accounts.ErrInvalidDelta
	}
	var fb accounts.FundingBudget
	err := s.transaction(func(ctx context.Context, tx *txn) error {
		var accountID int64
		var enforced bool
		if err := tx.QueryRow(ctx, `SELECT id, funding_budget_usd IS NOT NULL FROM accounts WHERE public_key = $1 AND deleted_at IS NULL FOR UPDATE`, sqlPublicKey(pk)).Scan(&accountID, &enforced); errors.Is(err, sql.ErrNoRows) {
			return accounts.ErrNotFound
		} else if err != nil {
			return fmt.Errorf("failed to get account: %w", err)
		} else if !enforced {
			return accounts.ErrFundingNotEnforced
		}
		if err := tx.QueryRow(ctx, `UPDATE accounts SET funding_budget_usd = funding_spent_usd + $1 WHERE id = $2 RETURNING funding_budget_usd::float8, funding_spent_usd::float8`, headroomUSD, accountID).Scan(&fb.BudgetUsd, &fb.SpentUsd); err != nil {
			return fmt.Errorf("failed to set funding headroom: %w", err)
		}
		fb.Enforced = true
		return nil
	})
	if err != nil {
		return accounts.FundingBudget{}, err
	}
	return fb, nil
}

// AddPoolFundingSpend attributes usd to the account(s) that can actually
// consume the pool's funding (P3a). A pool belongs to a connect key; only that
// key's live, fundable, budget-enforced accounts are charged -- never a legacy
// (NULL budget), exhausted, paused, deleted, or plan-pending co-located
// account. v1 pools have a single account, so this is normally one charge; if
// several eligible accounts exist the spend is split equally, since the pool
// has one balance and the host does not attribute deposits per account.
// Returns ErrNotFound when the pool has no eligible account.
func (s *Store) AddPoolFundingSpend(ctx context.Context, poolKey types.PublicKey, usd float64) error {
	if usd < 0 {
		return accounts.ErrInvalidDelta
	}
	return s.fundingTransaction(ctx, func(ctx context.Context, tx *txn) error {
		var connectKeyID int64
		// pools.pool_key is the 64-byte ed25519 private key; its public key is
		// the trailing 32 bytes
		err := tx.QueryRow(ctx, `
			SELECT connect_key_id FROM pools
			WHERE substring(pool_key from 33 for 32) = $1`, sqlPublicKey(poolKey)).Scan(&connectKeyID)
		if errors.Is(err, sql.ErrNoRows) {
			return accounts.ErrNotFound
		} else if err != nil {
			return fmt.Errorf("failed to get pool connect key: %w", err)
		}

		rows, err := tx.Query(ctx, `
			SELECT a.id
			FROM accounts a
			INNER JOIN app_connect_keys ack ON ack.id = a.connect_key_id
			WHERE a.connect_key_id = $1
			  AND a.deleted_at IS NULL
			  AND a.funding_paused = false
			  AND ack.quota_name <> 'plan-pending'
			  AND a.funding_budget_usd IS NOT NULL
			  AND a.funding_spent_usd < a.funding_budget_usd
			ORDER BY a.id`, connectKeyID)
		if err != nil {
			return fmt.Errorf("failed to query fundable accounts: %w", err)
		}
		defer rows.Close()

		var accountIDs []int64
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				return fmt.Errorf("failed to scan account ID: %w", err)
			}
			accountIDs = append(accountIDs, id)
		}
		if err := rows.Err(); err != nil {
			return fmt.Errorf("failed to get fundable accounts: %w", err)
		} else if len(accountIDs) == 0 {
			return accounts.ErrNotFound
		}

		share := usd / float64(len(accountIDs))
		for _, id := range accountIDs {
			if err := addAccountFundingSpendTx(ctx, tx, id, share); err != nil {
				return err
			}
		}
		return nil
	})
}

// PruneAccounts deletes up to `limit` combined objects and slab associations
// from a soft-deleted account. Once no objects remain, the slab associations are
// removed and the slabs queued for background deletion by PruneDeletedSlabs.
// Once no slab associations remain the account is hard deleted. Returns
// accounts.ErrNotFound when no soft-deleted accounts are pending.
func (s *Store) PruneAccounts(limit int) error {
	if limit < 0 {
		return errors.New("limit can not be negative")
	}

	return s.transaction(func(ctx context.Context, tx *txn) error {
		remaining := limit // reset per transaction attempt

		var accountID int64
		err := tx.QueryRow(ctx, `SELECT id FROM accounts WHERE deleted_at IS NOT NULL ORDER by deleted_at LIMIT 1`).Scan(&accountID)
		if errors.Is(err, sql.ErrNoRows) {
			return accounts.ErrNotFound
		} else if err != nil {
			return fmt.Errorf("failed to find an account to delete: %w", err)
		}

		rows, err := tx.Query(ctx, `DELETE FROM objects o
USING (
	SELECT id
	FROM objects
	WHERE account_id = $1
	ORDER BY id
	LIMIT $2
) d
WHERE o.id = d.id
RETURNING o.object_key;`, accountID, remaining)
		if err != nil {
			return fmt.Errorf("failed to delete objects: %w", err)
		}

		var objKeys []sqlHash256
		for rows.Next() {
			var objKey sqlHash256
			if err := rows.Scan(&objKey); err != nil {
				return fmt.Errorf("failed to scan object key: %w", err)
			}
			objKeys = append(objKeys, objKey)
		}
		if err := rows.Err(); err != nil {
			return fmt.Errorf("failed to get rows: %w", err)
		}

		remaining -= len(objKeys)
		if remaining == 0 {
			return nil
		}

		// queue up to `remaining` slab associations for background deletion
		res, err := tx.Exec(ctx, `
			WITH deleted AS (
				DELETE FROM account_slabs
				WHERE account_id = $1 AND slab_id IN (
					SELECT slab_id FROM account_slabs
					WHERE account_id = $1
					ORDER BY slab_id
					LIMIT $2
				)
				RETURNING slab_id
			)
			INSERT INTO slab_deletion_queue (slab_id)
			SELECT slab_id FROM deleted;`, accountID, remaining)
		if err != nil {
			return fmt.Errorf("failed to queue account slabs for deletion: %w", err)
		} else if res.RowsAffected() == int64(remaining) {
			// filled the batch, so more may remain
			return nil
		}

		// no slabs left; hard delete the account. its connect key's pinned
		// totals were already reclaimed when the account was soft deleted
		if _, err := tx.Exec(ctx, `DELETE FROM accounts WHERE id = $1`, accountID); err != nil {
			return fmt.Errorf("failed to delete account: %w", err)
		} else if err := incrementNumAccounts(ctx, tx, -1); err != nil {
			return fmt.Errorf("failed to decrement account count: %w", err)
		}

		return nil
	})
}

// PruneDeletedSlabs processes up to `limit` queued entries, deleting any of
// their slabs that are no longer pinned by an account along with their orphaned
// sectors. It returns the number of entries processed so callers can prune the
// queue until it returns 0.
func (s *Store) PruneDeletedSlabs(limit int) (int, error) {
	if limit < 0 {
		return 0, errors.New("limit can not be negative")
	}

	var processed int
	err := s.transaction(func(ctx context.Context, tx *txn) error {
		processed = 0 // reset per transaction attempt

		// read a batch of queue rows; only the rows we read are deleted (by id),
		// so a row appended after this read waits for a later pass
		rows, err := tx.Query(ctx, `SELECT id, slab_id FROM slab_deletion_queue ORDER BY id LIMIT $1`, limit)
		if err != nil {
			return fmt.Errorf("failed to query slabs for deletion: %w", err)
		}

		var queueIDs []int64
		var slabIDs []int64
		seen := make(map[int64]struct{})
		for rows.Next() {
			var id, slabID int64
			if err := rows.Scan(&id, &slabID); err != nil {
				rows.Close()
				return fmt.Errorf("failed to scan queued slab: %w", err)
			}
			queueIDs = append(queueIDs, id)
			if _, ok := seen[slabID]; !ok {
				seen[slabID] = struct{}{}
				slabIDs = append(slabIDs, slabID)
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return fmt.Errorf("failed to get slabs for deletion: %w", err)
		}

		if len(queueIDs) == 0 {
			return nil
		}

		if err := s.deleteOrphanedSlabs(ctx, tx, slabIDs); err != nil {
			return fmt.Errorf("failed to delete orphaned slabs: %w", err)
		}

		// clear only the rows we read
		if _, err := tx.Exec(ctx, `DELETE FROM slab_deletion_queue WHERE id = ANY($1)`, queueIDs); err != nil {
			return fmt.Errorf("failed to clear queued slabs: %w", err)
		}

		processed = len(queueIDs)
		return nil
	})
	return processed, err
}

func addAccount(ctx context.Context, tx *txn, connectKey string, account types.PublicKey, meta accounts.AppMeta, opts ...accounts.AddAccountOption) error {
	aao := accounts.AddAccountOptions{
		MaxPinnedData: math.MaxInt64, // no limit by default
	}
	for _, opt := range opts {
		opt(&aao)
	}

	var connectKeyID int64
	if err := tx.QueryRow(ctx, `SELECT id FROM app_connect_keys WHERE app_key = $1`, connectKey).Scan(&connectKeyID); errors.Is(err, sql.ErrNoRows) {
		return accounts.ErrKeyNotFound
	} else if err != nil {
		return fmt.Errorf("failed to get app connect key ID: %w", err)
	}

	res, err := tx.Exec(ctx, `INSERT INTO accounts (public_key, connect_key_id, max_pinned_data, app_id, name, description, logo_url, service_url) VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT DO NOTHING`, sqlPublicKey(account), connectKeyID, aao.MaxPinnedData, sqlHash256(meta.ID), meta.Name, meta.Description, meta.LogoURL, meta.ServiceURL)
	if err != nil {
		return fmt.Errorf("failed to add account: %w", err)
	} else if res.RowsAffected() == 0 {
		return accounts.ErrExists
	}
	if err := incrementNumAccounts(ctx, tx, 1); err != nil {
		return fmt.Errorf("failed to increment registered accounts: %w", err)
	}
	return nil
}

func scanAccount(s scanner) (account accounts.Account, err error) {
	err = s.Scan(
		(*sqlPublicKey)(&account.AccountKey),
		&account.ConnectKey,
		&account.MaxPinnedData,
		&account.QuotaMaxPinnedData,
		&account.ConnectKeyPinnedData,
		&account.PinnedData,
		&account.PinnedSize,
		&account.Ready,
		(*sqlHash256)(&account.App.ID),
		&account.App.Name,
		&account.App.Description,
		&account.App.LogoURL,
		&account.App.ServiceURL,
		&account.LastUsed,
	)
	return
}
