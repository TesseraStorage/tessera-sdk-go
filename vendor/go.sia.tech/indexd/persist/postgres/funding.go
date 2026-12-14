package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	proto "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/indexd/accounts"
	"go.sia.tech/indexd/hosts"
)

// UpsertHostFundTargets publishes the current active-account/pool count
// aggregate (TODOs item 1b) for every host in hostKeys, all stamped with
// the same activeCount and a fresh computed_at. activeCount is global --
// the same number ContractFundTarget's direct AccountFundingInfo/
// PoolFundingInfo read would produce for any host today -- not a per-host
// query; it is republished per host_id only because that's how
// ContractFundTarget looks it up (by the specific host being sized).
// Called once per fundingd pass (performAccountFunding); indexd's own
// process never calls this (indexd has no funding loop as of item 1a).
func (s *Store) UpsertHostFundTargets(ctx context.Context, hostKeys []types.PublicKey, activeCount uint64) error {
	if len(hostKeys) == 0 {
		return nil
	}
	return s.fundingTransaction(ctx, func(ctx context.Context, tx *txn) error {
		const query = `
			INSERT INTO host_fund_targets (host_id, active_count, computed_at)
			SELECT h.id, $2, NOW() FROM hosts h WHERE h.public_key = $1
			ON CONFLICT (host_id) DO UPDATE SET active_count = EXCLUDED.active_count, computed_at = EXCLUDED.computed_at
		`
		for _, hk := range hostKeys {
			if _, err := tx.Exec(ctx, query, sqlPublicKey(hk), activeCount); err != nil {
				return fmt.Errorf("failed to upsert host fund target for %s: %w", hk, err)
			}
		}
		return nil
	})
}

// HostFundTarget returns the published active-account/pool count aggregate
// (see UpsertHostFundTargets) for the host with the given public key, and
// when it was computed. Returns sql.ErrNoRows (wrapped) when fundingd has
// never published a row for this host -- callers must treat that the same
// as a stale row (fall back to minAllowance), never as "zero active
// accounts, trust it."
func (s *Store) HostFundTarget(ctx context.Context, hostKey types.PublicKey) (activeCount uint64, computedAt time.Time, err error) {
	err = s.pool.QueryRow(ctx, `
		SELECT hft.active_count, hft.computed_at
		FROM host_fund_targets hft
		INNER JOIN hosts h ON h.id = hft.host_id
		WHERE h.public_key = $1
	`, sqlPublicKey(hostKey)).Scan(&activeCount, &computedAt)
	return activeCount, computedAt, err
}

// AccountFundingInfo returns funding info grouped by quota with
// their fund target bytes.
func (s *Store) AccountFundingInfo(threshold time.Time) ([]accounts.QuotaFundInfo, error) {
	var infos []accounts.QuotaFundInfo
	if err := s.fundingTransaction(context.Background(), func(ctx context.Context, tx *txn) error {
		infos = infos[:0] // reuse same slice if transaction retries

		rows, err := tx.Query(ctx, `
			SELECT q.name, q.fund_target_bytes,
				COUNT(*) as active_count,
				COUNT(*) FILTER (WHERE
					(a.pinned_data >= a.max_pinned_data) OR
					(ack.pinned_data >= q.max_pinned_data)
				) as full_storage_count
			FROM accounts a
			INNER JOIN app_connect_keys ack ON ack.id = a.connect_key_id
			INNER JOIN quotas q ON q.name = ack.quota_name
			WHERE a.last_used >= $1 AND a.deleted_at IS NULL AND a.funding_paused = false
			GROUP BY q.name, q.fund_target_bytes
		`, threshold)
		if err != nil {
			return err
		}
		defer rows.Close()

		for rows.Next() {
			var info accounts.QuotaFundInfo
			if err := rows.Scan(&info.QuotaName, &info.FundTargetBytes, &info.Active, &info.FullStorage); err != nil {
				return fmt.Errorf("failed to scan quota fund info: %w", err)
			}
			infos = append(infos, info)
		}
		return rows.Err()
	}); err != nil {
		return nil, err
	}
	return infos, nil
}

// PoolFundingInfo returns funding info grouped by quota for pools. Active is
// the number of pools with at least one active account after the threshold;
// FullStorage is the subset of those whose connect key has reached its
// storage limit. One active pool counts the same as one active legacy
// account for funding purposes.
func (s *Store) PoolFundingInfo(threshold time.Time) ([]accounts.QuotaFundInfo, error) {
	var infos []accounts.QuotaFundInfo
	if err := s.fundingTransaction(context.Background(), func(ctx context.Context, tx *txn) error {
		infos = infos[:0] // reuse same slice if transaction retries

		rows, err := tx.Query(ctx, `
			SELECT q.name, q.fund_target_bytes,
				COUNT(*) AS active_count,
				COUNT(*) FILTER (WHERE ack.pinned_data >= q.max_pinned_data) AS full_storage_count
			FROM pools p
			INNER JOIN app_connect_keys ack ON ack.id = p.connect_key_id
			INNER JOIN quotas q ON q.name = ack.quota_name
			WHERE EXISTS (
				SELECT 1 FROM accounts a
				WHERE a.connect_key_id = ack.id
				AND a.deleted_at IS NULL
				AND a.funding_paused = false
				AND a.last_used >= $1
			)
			GROUP BY q.name, q.fund_target_bytes
		`, threshold)
		if err != nil {
			return err
		}
		defer rows.Close()

		for rows.Next() {
			var info accounts.QuotaFundInfo
			if err := rows.Scan(&info.QuotaName, &info.FundTargetBytes, &info.Active, &info.FullStorage); err != nil {
				return fmt.Errorf("failed to scan pool fund info: %w", err)
			}
			infos = append(infos, info)
		}
		return rows.Err()
	}); err != nil {
		return nil, err
	}
	return infos, nil
}

// HostAccountsForFunding returns up to `limit` active (after the `threshold`
// time) accounts for the given host key that are due for funding, filtered by
// quota name. Budget-exhausted accounts and accounts under the `plan-pending`
// quota are excluded; returned candidates carry Enforced=true when their
// funding is budget-enforced (non-NULL budget or the `plan-pending` quota).
// excludeKeys additionally excludes accounts already collected on an earlier
// page of the SAME planning pass (see AccountsForFunding) -- without it, two
// calls in a row for the same host/quota made before any account_hosts
// bookkeeping is written back (as the planner-by-account/execute-by-host
// split now does) would return the identical page forever.
func (s *Store) HostAccountsForFunding(hk types.PublicKey, quotaName string, threshold time.Time, limit int, excludeKeys []types.PublicKey) ([]accounts.HostAccount, error) {
	if limit < 0 {
		return nil, errors.New("limit can not be negative")
	} else if limit == 0 {
		return nil, nil
	}

	sqlExcludeKeys := make([]sqlPublicKey, len(excludeKeys))
	for i, k := range excludeKeys {
		sqlExcludeKeys[i] = sqlPublicKey(k)
	}

	accs := make([]accounts.HostAccount, 0, limit)
	if err := s.fundingTransaction(context.Background(), func(ctx context.Context, tx *txn) error {
		accs = accs[:0]    // reuse same slice if transaction retries
		remaining := limit // reset per transaction attempt

		var hostID int64
		err := tx.QueryRow(ctx, `SELECT id FROM hosts WHERE public_key = $1`, sqlPublicKey(hk)).Scan(&hostID)
		if err != nil && errors.Is(err, sql.ErrNoRows) {
			return hosts.ErrNotFound
		} else if err != nil {
			return err
		}

		// PLANNER (by account): compute this host's fundable account set
		// once, instead of re-evaluating fundable-set membership as a
		// correlated EXISTS for every candidate row below. See
		// fundableAccountIDsForHost. Packet "funding planner-by-account /
		// execute-by-host" (2026-11-20).
		fundableIDs, err := fundableAccountIDsForHost(ctx, tx, hostID)
		if err != nil {
			return fmt.Errorf("failed to plan fundable accounts: %w", err)
		} else if len(fundableIDs) == 0 {
			// no account has this host in its fundable set -- nothing to
			// execute, and no need to touch accounts/quotas/account_hosts
			// at all.
			return nil
		}

		// EXECUTE (by host): apply the already-planned fundable account
		// set against the eligibility/quota/budget predicates. Neither
		// helper below re-derives fundable-set membership anymore.
		newAccs, err := newHostAccountsForFunding(ctx, tx, hk, hostID, quotaName, threshold, remaining, fundableIDs, sqlExcludeKeys)
		if err != nil {
			return fmt.Errorf("failed to query new accounts for funding: %w", err)
		} else if len(newAccs) >= remaining {
			accs = newAccs
			return nil
		}

		remaining -= len(newAccs)
		existingAccs, err := existingHostAccountsForFunding(ctx, tx, hk, hostID, quotaName, threshold, remaining, fundableIDs, sqlExcludeKeys)
		if err != nil {
			return fmt.Errorf("failed to query existing accounts for funding: %w", err)
		}

		accs = append(accs, newAccs...)
		accs = append(accs, existingAccs...)
		return nil
	}); err != nil {
		return nil, err
	}

	return accs, nil
}

// HostPoolsForFunding returns up to `limit` active pools for the given host
// key that are due for funding, filtered by quota name. Only pools with at
// least one active account after the threshold are included. A pool whose
// connect key has no fundable account (all budget-exhausted or under the
// `plan-pending` quota) is excluded; returned candidates carry Enforced=true
// when at least one fundable account on the key is budget-enforced.
func (s *Store) HostPoolsForFunding(hk types.PublicKey, quotaName string, threshold time.Time, limit int) ([]accounts.HostPool, error) {
	if limit < 0 {
		return nil, errors.New("limit can not be negative")
	} else if limit == 0 {
		return nil, nil
	}

	pools := make([]accounts.HostPool, 0, limit)
	if err := s.fundingTransaction(context.Background(), func(ctx context.Context, tx *txn) error {
		pools = pools[:0]  // reuse same slice if transaction retries
		remaining := limit // reset per transaction attempt

		var hostID int64
		err := tx.QueryRow(ctx, `SELECT id FROM hosts WHERE public_key = $1`, sqlPublicKey(hk)).Scan(&hostID)
		if err != nil && errors.Is(err, sql.ErrNoRows) {
			return hosts.ErrNotFound
		} else if err != nil {
			return err
		}

		newPools, err := newHostPoolsForFunding(ctx, tx, hk, hostID, quotaName, threshold, remaining)
		if err != nil {
			return fmt.Errorf("failed to query new pools for funding: %w", err)
		} else if len(newPools) >= remaining {
			pools = newPools
			return nil
		}

		remaining -= len(newPools)
		existingPools, err := existingHostPoolsForFunding(ctx, tx, hk, hostID, quotaName, threshold, remaining)
		if err != nil {
			return fmt.Errorf("failed to query existing pools for funding: %w", err)
		}

		pools = append(pools, newPools...)
		pools = append(pools, existingPools...)
		return nil
	}); err != nil {
		return nil, err
	}

	return pools, nil
}

// InsertPoolAttachments records that the given attachments have been made on
// the host.
func (s *Store) InsertPoolAttachments(hk types.PublicKey, attachments []accounts.PendingAttachment) error {
	if len(attachments) > proto.MaxAccountBatchSize {
		return errors.New("too many attachments to insert")
	} else if len(attachments) == 0 {
		return nil
	}
	return s.fundingTransaction(context.Background(), func(ctx context.Context, tx *txn) error {
		vals := make([]string, 0, len(attachments))
		args := make([]any, 0, len(attachments)+1)
		args = append(args, sqlPublicKey(hk))
		for i, a := range attachments {
			vals = append(vals, fmt.Sprintf(`($%d::bytea)`, i+2))
			args = append(args, sqlPublicKey(a.AccountKey))
		}

		query := fmt.Sprintf(`
INSERT INTO pool_attachments (pool_id, host_id, account_id)
SELECT p.id, h.id, a.id
FROM (VALUES %s) AS vals(account_pubkey)
INNER JOIN accounts a ON a.public_key = vals.account_pubkey
INNER JOIN pools p ON p.connect_key_id = a.connect_key_id
INNER JOIN hosts h ON h.public_key = $1
ON CONFLICT DO NOTHING`, strings.Join(vals, ", "))
		_, err := tx.Exec(ctx, query, args...)
		return err
	})
}

// SharingPoolAttachments returns up to `limit` (sharing account, pool)
// attachments for pools funded on the given host that have not yet had their
// sharing account attached.
func (s *Store) SharingPoolAttachments(hk types.PublicKey, limit int) ([]accounts.PendingAttachment, error) {
	if limit <= 0 {
		return nil, nil
	}

	var attachments []accounts.PendingAttachment
	if err := s.fundingTransaction(context.Background(), func(ctx context.Context, tx *txn) error {
		attachments = attachments[:0]

		rows, err := tx.Query(ctx, `
SELECT ack.user_secret, p.pool_key
FROM pool_hosts ph
INNER JOIN pools p ON p.id = ph.pool_id
INNER JOIN app_connect_keys ack ON ack.id = p.connect_key_id
INNER JOIN hosts h ON h.id = ph.host_id
WHERE h.public_key = $1 AND ph.consecutive_failed_funds = 0 AND ph.sharing_attached = FALSE
ORDER BY p.id
LIMIT $2`, sqlPublicKey(hk), limit)
		if err != nil {
			return err
		}
		defer rows.Close()

		for rows.Next() {
			var userSecret types.Hash256
			var pa accounts.PendingAttachment
			if err := rows.Scan((*sqlHash256)(&userSecret), (*[]byte)(&pa.PoolKey)); err != nil {
				return fmt.Errorf("failed to scan sharing pool attachment: %w", err)
			}
			pa.AccountKey = proto.Account(accounts.DeriveSharingAccountKey(userSecret).PublicKey())
			attachments = append(attachments, pa)
		}
		return rows.Err()
	}); err != nil {
		return nil, err
	}

	return attachments, nil
}

// MarkSharingPoolsAttached records that the given pools' sharing accounts have
// been attached on the host, so they are not re-attached on subsequent funding
// cycles. Pools are identified by their pool key.
func (s *Store) MarkSharingPoolsAttached(hk types.PublicKey, attachments []accounts.PendingAttachment) error {
	if len(attachments) == 0 {
		return nil
	} else if len(attachments) > proto.MaxAccountBatchSize {
		return errors.New("too many attachments to mark") // sanity check batch size against max batch size used in attach RPC
	}
	poolKeys := make([][]byte, len(attachments))
	for i, a := range attachments {
		poolKeys[i] = a.PoolKey
	}
	return s.fundingTransaction(context.Background(), func(ctx context.Context, tx *txn) error {
		_, err := tx.Exec(ctx, `
UPDATE pool_hosts
SET sharing_attached = TRUE
WHERE host_id = (SELECT id FROM hosts WHERE public_key = $1)
  AND pool_id IN (SELECT id FROM pools WHERE pool_key = ANY($2::bytea[]))`,
			sqlPublicKey(hk), poolKeys)
		return err
	})
}

// PendingPoolAttachments returns up to `limit` (account, pool, host) tuples
// where the pool has been funded on the host but not yet attached to the
// account.
func (s *Store) PendingPoolAttachments(hk types.PublicKey, limit int) ([]accounts.PendingAttachment, error) {
	if limit <= 0 {
		return nil, nil
	}

	var pending []accounts.PendingAttachment
	if err := s.fundingTransaction(context.Background(), func(ctx context.Context, tx *txn) error {
		pending = pending[:0]

		// NOTE we filter on zero consecutive failed funds because a pool_hosts
		// row can exist for hosts where funding failed and the pool was never
		// actually created. Pools currently in backoff are temporarily skipped
		// and resume once funding succeeds again, which resets the counter.
		rows, err := tx.Query(ctx, `
SELECT a.public_key, p.pool_key
FROM pool_hosts ph
INNER JOIN pools p ON p.id = ph.pool_id
INNER JOIN app_connect_keys ack ON ack.id = p.connect_key_id
INNER JOIN hosts h ON h.id = ph.host_id
INNER JOIN accounts a ON a.connect_key_id = ack.id AND a.deleted_at IS NULL AND a.funding_paused = false
LEFT JOIN pool_attachments pa ON pa.pool_id = p.id AND pa.host_id = ph.host_id AND pa.account_id = a.id
WHERE h.public_key = $1 AND pa.pool_id IS NULL AND ph.consecutive_failed_funds = 0
ORDER BY a.id
LIMIT $2`, sqlPublicKey(hk), limit)
		if err != nil {
			return err
		}
		defer rows.Close()

		for rows.Next() {
			var pa accounts.PendingAttachment
			if err := rows.Scan((*sqlPublicKey)(&pa.AccountKey), (*[]byte)(&pa.PoolKey)); err != nil {
				return fmt.Errorf("failed to scan pending attachment: %w", err)
			}
			pending = append(pending, pa)
		}
		return rows.Err()
	}); err != nil {
		return nil, err
	}

	return pending, nil
}

// ScheduleAccountForFunding marks the given account for the given host key as
// due for funding.
func (s *Store) ScheduleAccountForFunding(hostKey types.PublicKey, account proto.Account) error {
	return s.fundingTransaction(context.Background(), func(ctx context.Context, tx *txn) error {
		_, err := tx.Exec(ctx, `
			UPDATE account_hosts
			SET next_fund = '1970-01-01 00:00:00+00' -- make sure it's at the front of the queue
			WHERE account_id = (SELECT id FROM accounts WHERE public_key = $1)
			AND host_id = (SELECT id FROM hosts WHERE public_key = $2)
		`, sqlPublicKey(account), sqlPublicKey(hostKey))
		return err
	})
}

// UpdateHostAccounts updates the given host accounts in the database.
func (s *Store) UpdateHostAccounts(accounts []accounts.HostAccount) error {
	if len(accounts) == 0 {
		return nil
	} else if len(accounts) > proto.MaxAccountBatchSize {
		return errors.New("too many accounts to update") // sanity check batch size against max batch size used in replenish RPC
	}
	return s.fundingTransaction(context.Background(), func(ctx context.Context, tx *txn) error {
		vals := make([]string, 0, len(accounts))
		args := make([]any, 0, len(accounts)*4)
		for i, account := range accounts {
			ii := i * 4
			vals = append(vals, fmt.Sprintf(`($%d::bytea, $%d::bytea, $%d::int, $%d::timestamptz)`, ii+1, ii+2, ii+3, ii+4))
			args = append(args,
				sqlPublicKey(account.AccountKey),
				sqlPublicKey(account.HostKey),
				account.ConsecutiveFailedFunds,
				account.NextFund,
			)
		}

		query := fmt.Sprintf(`
INSERT INTO account_hosts (account_id, host_id, consecutive_failed_funds, next_fund)
SELECT
	a.id AS account_id,
	h.id AS host_id,
	vals.consecutive_failed_funds,
	vals.next_fund
FROM (VALUES %s) AS vals(account_pubkey, host_pubkey, consecutive_failed_funds, next_fund)
INNER JOIN accounts a ON a.public_key = vals.account_pubkey
INNER JOIN hosts h ON h.public_key = vals.host_pubkey
ON CONFLICT (account_id, host_id)
DO UPDATE SET
	consecutive_failed_funds = EXCLUDED.consecutive_failed_funds,
	next_fund = EXCLUDED.next_fund;`, strings.Join(vals, ", "))
		_, err := tx.Exec(ctx, query, args...)
		return err
	})
}

// UpdateHostPools updates the given host pools in the database.
func (s *Store) UpdateHostPools(pools []accounts.HostPool) error {
	if len(pools) == 0 {
		return nil
	} else if len(pools) > proto.MaxAccountBatchSize {
		return errors.New("too many pools to update") // sanity check batch size against max batch size used in replenish RPC
	}
	return s.fundingTransaction(context.Background(), func(ctx context.Context, tx *txn) error {
		vals := make([]string, 0, len(pools))
		args := make([]any, 0, len(pools)*4)
		for i, pool := range pools {
			ii := i * 4
			vals = append(vals, fmt.Sprintf(`($%d::bytea, $%d::bytea, $%d::int, $%d::timestamptz)`, ii+1, ii+2, ii+3, ii+4))
			args = append(args,
				[]byte(pool.PoolKey),
				sqlPublicKey(pool.HostKey),
				pool.ConsecutiveFailedFunds,
				pool.NextFund,
			)
		}

		query := fmt.Sprintf(`
INSERT INTO pool_hosts (pool_id, host_id, consecutive_failed_funds, next_fund)
SELECT
	p.id AS pool_id,
	h.id AS host_id,
	vals.consecutive_failed_funds,
	vals.next_fund
FROM (VALUES %s) AS vals(pool_pubkey, host_pubkey, consecutive_failed_funds, next_fund)
INNER JOIN pools p ON p.pool_key = vals.pool_pubkey
INNER JOIN hosts h ON h.public_key = vals.host_pubkey
ON CONFLICT (pool_id, host_id)
DO UPDATE SET
	consecutive_failed_funds = EXCLUDED.consecutive_failed_funds,
	next_fund = EXCLUDED.next_fund;`, strings.Join(vals, ", "))
		_, err := tx.Exec(ctx, query, args...)
		return err
	})
}

// fundableAccountIDsForHost is the PLANNER half of the funding pass: it
// computes, once per call (not once per candidate row), the set of account
// IDs for which hostID is in the account's effective fundable set --
// account_fundable_hosts seed rows UNION the account's holding hosts.
//
// Packet "funding planner-by-account / execute-by-host" (2026-11-20): this
// predicate used to be evaluated as a correlated EXISTS subquery per
// candidate account row, inside newHostAccountsForFunding/
// existingHostAccountsForFunding. Computing the account_id set once here
// and passing it into the execute queries via `= ANY($ids)` removes the
// nested EXISTS from that hot path entirely. An empty result lets the
// caller skip the execute queries altogether (a host with no fundable
// accounts touches nothing further).
//
// Packet "funding membership push (Stage 1)" (2026-11-22): the holding-hosts
// half of the UNION used to be a live scan of
// account_slabs -> slab_sectors -> sectors (re-deriving "which accounts
// have data on this host" from the manifest on every funding pass, which
// contends with pin transactions on the same tables). It now reads the
// maintained funding_membership table instead, which the pin/unpin/
// migration paths keep current via a narrow delta queue (see
// funding_membership.go) -- the manifest is never scanned from the funding
// path anymore.
func fundableAccountIDsForHost(ctx context.Context, tx *txn, hostID int64) ([]int64, error) {
	rows, err := tx.Query(ctx, `
		SELECT account_id FROM account_fundable_hosts WHERE host_id = $1
		UNION
		SELECT account_id FROM funding_membership WHERE host_id = $1 AND sector_count > 0
	`, hostID)
	if err != nil {
		return nil, fmt.Errorf("failed to plan fundable account ids: %w", err)
	}
	defer rows.Close()

	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("failed to scan fundable account id: %w", err)
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// newHostAccountsForFunding and existingHostAccountsForFunding both gate on
// a.last_used >= threshold (accounts.AccountActivityThreshold, 7 days). See
// that constant's own comment for the WRVM trap: indexd account 248 (cmd/wrvm,
// direct-RHP4, never calls indexd's API) goes stale on this check every ~7
// days regardless of real activity and silently drops out of funding. Fixed
// operationally twice already -- not a hypothetical.
func newHostAccountsForFunding(ctx context.Context, tx *txn, hk types.PublicKey, hostID int64, quotaName string, threshold time.Time, limit int, fundableIDs []int64, excludeKeys []sqlPublicKey) ([]accounts.HostAccount, error) {
	accs := make([]accounts.HostAccount, 0, limit)

	rows, err := tx.Query(ctx, `
SELECT a.public_key,
	(a.pinned_data >= a.max_pinned_data) OR
	(ack.pinned_data >= q.max_pinned_data),
	(a.funding_budget_usd IS NOT NULL OR ack.quota_name = 'plan-pending') AS enforced
FROM accounts a
INNER JOIN app_connect_keys ack ON ack.id = a.connect_key_id
INNER JOIN quotas q ON q.name = ack.quota_name
LEFT JOIN account_hosts ah ON a.id = ah.account_id AND ah.host_id = $1
WHERE ah.account_id IS NULL AND a.deleted_at IS NULL AND a.funding_paused = false AND (a.last_used >= $2)
AND ack.quota_name = $4
-- TESSERA FORK (2026-11-09) -- Sonnet packet "deprecate balance-capped
-- headroom": funding_budget_usd/funding_spent_usd no longer gate candidacy.
-- Money-10's reservation is bypassed in contracts/funding.go; a leftover
-- non-NULL budget from before this change must not block funding either.
-- plan-pending is excluded for an unrelated reason (no quota assigned yet).
AND ack.quota_name <> 'plan-pending'
-- TESSERA FORK (2026-11-09, restructured by "funding planner-by-account /
-- execute-by-host" 2026-11-20) -- per-account fundable hosts: a NEW
-- account_hosts row is only created when this host is in the PLANNER's
-- already-computed fundable account_id set (fundableAccountIDsForHost) --
-- the account's seeded candidate set (account_fundable_hosts) UNION its
-- holding hosts (account_slabs -> slab_sectors -> sectors), computed once
-- above instead of per row here. An account with no seed row yet (never
-- had a qualifying first deposit) and no data on this host is excluded
-- entirely -- it simply never gets an account_hosts row for this host.
AND a.id = ANY($5)
-- TESSERA FORK (2026-11-25, "funding pass split") -- accounts already
-- collected on an earlier page of this SAME planning pass. PlanAccounts
-- now pages through multiple batches before any account_hosts bookkeeping
-- is written back, so without this, a repeat call with no DB state change
-- in between would return the identical page forever.
AND NOT (a.public_key = ANY($6))
LIMIT $3;`, hostID, threshold, limit, quotaName, fundableIDs, excludeKeys)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	for rows.Next() {
		acc := accounts.HostAccount{HostKey: hk, NextFund: time.Now()}
		if err := rows.Scan((*sqlPublicKey)(&acc.AccountKey), &acc.FullStorage, &acc.Enforced); err != nil {
			return nil, fmt.Errorf("failed to scan account key: %w", err)
		}
		accs = append(accs, acc)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	return accs, nil
}

func newHostPoolsForFunding(ctx context.Context, tx *txn, hk types.PublicKey, hostID int64, quotaName string, threshold time.Time, limit int) ([]accounts.HostPool, error) {
	pools := make([]accounts.HostPool, 0, limit)

	rows, err := tx.Query(ctx, `
SELECT p.pool_key,
	ack.pinned_data >= q.max_pinned_data AS full_storage,
	EXISTS (
		SELECT 1 FROM accounts a2
		WHERE a2.connect_key_id = ack.id
		AND a2.deleted_at IS NULL
		AND a2.funding_paused = false
		AND a2.last_used >= $4
		AND ((a2.funding_budget_usd IS NULL AND ack.quota_name <> 'plan-pending') OR (a2.funding_budget_usd IS NOT NULL AND a2.funding_spent_usd < a2.funding_budget_usd AND ack.quota_name <> 'plan-pending'))
		AND (a2.funding_budget_usd IS NOT NULL OR ack.quota_name = 'plan-pending')
	) AS enforced
FROM pools p
INNER JOIN app_connect_keys ack ON ack.id = p.connect_key_id
INNER JOIN quotas q ON q.name = ack.quota_name
LEFT JOIN pool_hosts ph ON p.id = ph.pool_id AND ph.host_id = $1
WHERE ph.pool_id IS NULL AND ack.quota_name = $3
AND EXISTS (
	SELECT 1 FROM accounts a
	WHERE a.connect_key_id = ack.id
	AND a.deleted_at IS NULL
	AND a.funding_paused = false
	AND a.last_used >= $4
	AND ((a.funding_budget_usd IS NULL AND ack.quota_name <> 'plan-pending') OR (a.funding_budget_usd IS NOT NULL AND a.funding_spent_usd < a.funding_budget_usd AND ack.quota_name <> 'plan-pending'))
)
LIMIT $2;`, hostID, limit, quotaName, threshold)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	for rows.Next() {
		pool := accounts.HostPool{HostKey: hk, NextFund: time.Now()}
		if err := rows.Scan((*[]byte)(&pool.PoolKey), &pool.FullStorage, &pool.Enforced); err != nil {
			return nil, fmt.Errorf("failed to scan pool: %w", err)
		}
		pools = append(pools, pool)
	}
	return pools, rows.Err()
}

func existingHostAccountsForFunding(ctx context.Context, tx *txn, hk types.PublicKey, hostID int64, quotaName string, threshold time.Time, limit int, fundableIDs []int64, excludeKeys []sqlPublicKey) ([]accounts.HostAccount, error) {
	accs := make([]accounts.HostAccount, 0, limit)

	rows, err := tx.Query(ctx, `
SELECT a.public_key, ha.consecutive_failed_funds, ha.next_fund,
	(a.pinned_data >= a.max_pinned_data) OR
	(ack.pinned_data >= q.max_pinned_data),
	(a.funding_budget_usd IS NOT NULL OR ack.quota_name = 'plan-pending') AS enforced
FROM account_hosts ha
INNER JOIN accounts a ON a.id = ha.account_id
INNER JOIN app_connect_keys ack ON ack.id = a.connect_key_id
INNER JOIN quotas q ON q.name = ack.quota_name
WHERE ha.host_id = $1 AND ha.next_fund <= NOW() AND a.deleted_at IS NULL AND a.funding_paused = false AND (a.last_used >= $2)
AND ack.quota_name = $4
-- TESSERA FORK (2026-11-09) -- Sonnet packet "deprecate balance-capped
-- headroom": funding_budget_usd/funding_spent_usd no longer gate funding.
AND ack.quota_name <> 'plan-pending'
-- TESSERA FORK (2026-11-09, restructured by "funding planner-by-account /
-- execute-by-host" 2026-11-20) -- per-account fundable hosts: an EXISTING
-- account_hosts row only receives further deposits while this host remains
-- in the account's fundable set (seed UNION holding), now expressed as
-- membership in the PLANNER's already-computed fundable account_id set
-- (fundableAccountIDsForHost) instead of a correlated EXISTS per row. A row
-- left behind by aging or a narrowed seed stops accumulating deposits here
-- without being deleted (the packet's "may be left in place... cleanup is
-- out of scope").
AND a.id = ANY($5)
-- TESSERA FORK (2026-11-25, "funding pass split") -- see the matching
-- comment in newHostAccountsForFunding: ha.next_fund isn't bumped until
-- the execute-by-host phase now, so a second page within the SAME
-- planning pass must exclude accounts the first page already collected.
AND NOT (a.public_key = ANY($6))
ORDER BY ha.next_fund ASC
LIMIT $3`, hostID, threshold, limit, quotaName, fundableIDs, excludeKeys)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	for rows.Next() {
		acc := accounts.HostAccount{HostKey: hk, Existing: true}
		if err := rows.Scan((*sqlPublicKey)(&acc.AccountKey), &acc.ConsecutiveFailedFunds, &acc.NextFund, &acc.FullStorage, &acc.Enforced); err != nil {
			return nil, fmt.Errorf("failed to scan account: %w", err)
		}
		accs = append(accs, acc)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	return accs, nil
}

func existingHostPoolsForFunding(ctx context.Context, tx *txn, hk types.PublicKey, hostID int64, quotaName string, threshold time.Time, limit int) ([]accounts.HostPool, error) {
	pools := make([]accounts.HostPool, 0, limit)

	rows, err := tx.Query(ctx, `
SELECT p.pool_key, ph.consecutive_failed_funds, ph.next_fund,
	ack.pinned_data >= q.max_pinned_data AS full_storage,
	EXISTS (
		SELECT 1 FROM accounts a2
		WHERE a2.connect_key_id = ack.id
		AND a2.deleted_at IS NULL
		AND a2.funding_paused = false
		AND a2.last_used >= $4
		AND ((a2.funding_budget_usd IS NULL AND ack.quota_name <> 'plan-pending') OR (a2.funding_budget_usd IS NOT NULL AND a2.funding_spent_usd < a2.funding_budget_usd AND ack.quota_name <> 'plan-pending'))
		AND (a2.funding_budget_usd IS NOT NULL OR ack.quota_name = 'plan-pending')
	) AS enforced
FROM pool_hosts ph
INNER JOIN pools p ON p.id = ph.pool_id
INNER JOIN app_connect_keys ack ON ack.id = p.connect_key_id
INNER JOIN quotas q ON q.name = ack.quota_name
WHERE ph.host_id = $1 AND ph.next_fund <= NOW() AND ack.quota_name = $3
AND EXISTS (
	SELECT 1 FROM accounts a
	WHERE a.connect_key_id = ack.id
	AND a.deleted_at IS NULL
	AND a.funding_paused = false
	AND a.last_used >= $4
	AND ((a.funding_budget_usd IS NULL AND ack.quota_name <> 'plan-pending') OR (a.funding_budget_usd IS NOT NULL AND a.funding_spent_usd < a.funding_budget_usd AND ack.quota_name <> 'plan-pending'))
)
ORDER BY ph.next_fund ASC
LIMIT $2`, hostID, limit, quotaName, threshold)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	for rows.Next() {
		pool := accounts.HostPool{HostKey: hk, Existing: true}
		if err := rows.Scan((*[]byte)(&pool.PoolKey), &pool.ConsecutiveFailedFunds, &pool.NextFund, &pool.FullStorage, &pool.Enforced); err != nil {
			return nil, fmt.Errorf("failed to scan pool: %w", err)
		}
		pools = append(pools, pool)
	}
	return pools, rows.Err()
}
