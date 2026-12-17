package postgres

import (
	"context"
	"fmt"

	"go.sia.tech/core/types"
	"go.uber.org/zap"
)

var migrations = []func(context.Context, *txn, *zap.Logger) error{
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `
			CREATE TABLE stats_deltas (
				id BIGSERIAL PRIMARY KEY,
				stat_name TEXT NOT NULL REFERENCES stats(stat_name),
				stat_delta BIGINT NOT NULL
			);
		`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `CREATE INDEX stats_deltas_stat_name_idx ON stats_deltas(stat_name);`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		if _, err := tx.Exec(ctx, `ALTER TABLE hosts ADD COLUMN has_bad_quic_port BOOLEAN NOT NULL DEFAULT FALSE`); err != nil {
			return err
		}
		const query = `
UPDATE hosts SET has_bad_quic_port = TRUE
WHERE EXISTS (
	SELECT 1 FROM host_addresses
	WHERE host_id = hosts.id
	  AND protocol = $1
	  AND (substring(net_address from ':(\d+)$'))::integer IN (
		1, 7, 9, 11, 13, 15, 17, 19, 20, 21, 22, 23,
		25, 37, 42, 43, 53, 69, 77, 79, 87, 95, 101,
		102, 103, 104, 109, 110, 111, 113, 115, 117, 119,
		123, 135, 137, 139, 143, 161, 179, 389, 427, 465,
		512, 513, 514, 515, 526, 530, 531, 532, 540, 548,
		554, 556, 563, 587, 601, 636, 989, 990, 993, 995,
		1719, 1720, 1723, 2049, 3659, 4045, 4190, 5060, 5061,
		6000, 6566, 6665, 6666, 6667, 6668, 6669, 6679, 6697,
		10080
	)
)`
		_, err := tx.Exec(ctx, query, networkProtocolQUIC)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		// AccountFundInterval dropped from 1h to 15m, so accounts refill 4x as
		// often. Divide existing quota targets by 4 to preserve the bytes/hour
		// rate they were sized for.
		_, err := tx.Exec(ctx, `UPDATE quotas SET fund_target_bytes = fund_target_bytes / 4;`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		if _, err := tx.Exec(ctx, `ALTER TABLE hosts ADD COLUMN has_quic BOOLEAN NOT NULL DEFAULT FALSE`); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `ALTER TABLE hosts ADD COLUMN has_siamux BOOLEAN NOT NULL DEFAULT FALSE`); err != nil {
			return err
		}
		const setQUIC = `
UPDATE hosts SET has_quic = EXISTS (
	SELECT 1 FROM host_addresses
	WHERE host_id = hosts.id
	  AND protocol = $1
	  AND (substring(net_address from ':(\d+)$'))::integer NOT IN (
		1, 7, 9, 11, 13, 15, 17, 19, 20, 21, 22, 23,
		25, 37, 42, 43, 53, 69, 77, 79, 87, 95, 101,
		102, 103, 104, 109, 110, 111, 113, 115, 117, 119,
		123, 135, 137, 139, 143, 161, 179, 389, 427, 465,
		512, 513, 514, 515, 526, 530, 531, 532, 540, 548,
		554, 556, 563, 587, 601, 636, 989, 990, 993, 995,
		1719, 1720, 1723, 2049, 3659, 4045, 4190, 5060, 5061,
		6000, 6566, 6665, 6666, 6667, 6668, 6669, 6679, 6697,
		10080
	  )
)`
		if _, err := tx.Exec(ctx, setQUIC, networkProtocolQUIC); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE hosts SET has_siamux = EXISTS (SELECT 1 FROM host_addresses WHERE host_id = hosts.id AND protocol = $1)`, networkProtocolTCPSiaMux); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `ALTER TABLE hosts DROP COLUMN has_bad_quic_port`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `DROP INDEX IF EXISTS sectors_next_integrity_check_idx`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `DROP INDEX IF EXISTS slabs_digest_idx`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		if _, err := tx.Exec(ctx, `
CREATE TABLE pools (
    id SERIAL PRIMARY KEY,
    connect_key_id INTEGER UNIQUE NOT NULL REFERENCES app_connect_keys(id) ON DELETE CASCADE,
    pool_key BYTEA UNIQUE NOT NULL CHECK (LENGTH(pool_key) = 64)
);

CREATE TABLE pool_hosts (
    pool_id INTEGER NOT NULL REFERENCES pools(id) ON DELETE CASCADE,
    host_id INTEGER NOT NULL REFERENCES hosts(id) ON DELETE CASCADE,
    next_fund TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    consecutive_failed_funds INTEGER NOT NULL DEFAULT 0,
    CONSTRAINT pool_hosts_pk PRIMARY KEY (pool_id, host_id)
);
CREATE INDEX pool_hosts_host_id_next_fund_idx ON pool_hosts (host_id, next_fund);

CREATE TABLE pool_attachments (
    pool_id INTEGER NOT NULL,
    host_id INTEGER NOT NULL,
    account_id INTEGER NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    CONSTRAINT pool_attachments_pk PRIMARY KEY (pool_id, host_id, account_id),
    CONSTRAINT pool_attachments_pool_host_fk FOREIGN KEY (pool_id, host_id) REFERENCES pool_hosts(pool_id, host_id) ON DELETE CASCADE
);
CREATE INDEX pool_attachments_account_id_host_id_idx ON pool_attachments (account_id, host_id);
`); err != nil {
			return err
		}

		// backfill a pool for every existing connect key
		rows, err := tx.Query(ctx, `SELECT id FROM app_connect_keys`)
		if err != nil {
			return err
		}
		var ids []int64
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return err
			}
			ids = append(ids, id)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}

		for _, id := range ids {
			poolKey := types.GeneratePrivateKey()
			if _, err := tx.Exec(ctx, `INSERT INTO pools (connect_key_id, pool_key) VALUES ($1, $2)`, id, []byte(poolKey)); err != nil {
				return fmt.Errorf("failed to create pool for connect key %d: %w", id, err)
			}
		}
		return nil
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `CREATE INDEX object_events_object_key_idx ON object_events(object_key);`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		if _, err := tx.Exec(ctx, `ALTER TABLE pool_hosts ADD COLUMN sharing_attached BOOLEAN NOT NULL DEFAULT FALSE`); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `CREATE INDEX pool_hosts_sharing_unattached_idx ON pool_hosts (host_id) WHERE sharing_attached = FALSE`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		if _, err := tx.Exec(ctx, `CREATE INDEX IF NOT EXISTS sectors_lost_idx ON sectors(id) WHERE host_id IS NULL`); err != nil {
			return err
		} else if _, err := tx.Exec(ctx, `CREATE INDEX IF NOT EXISTS sectors_contract_sectors_map_id_id_idx ON sectors(contract_sectors_map_id, id)`); err != nil {
			return err
		} else if _, err := tx.Exec(ctx, `DROP INDEX IF EXISTS slabs_id_next_repair_attempt_idx`); err != nil {
			return err
		}
		return nil
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `
CREATE TABLE slab_deletion_queue (
    id BIGSERIAL PRIMARY KEY,
    slab_id BIGINT NOT NULL
);`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `ALTER TABLE slabs ADD COLUMN version SMALLINT NOT NULL DEFAULT 0 CHECK (version >= 0)`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `
DROP INDEX IF EXISTS contracts_active_host_size_idx;
CREATE INDEX contracts_active_host_size_idx ON contracts(proof_height, host_id) INCLUDE (good, capacity, size, initial_allowance, remaining_allowance) WHERE state IN (0,1) AND renewed_to IS NULL;
`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `
CREATE TABLE preauthorized_keys (
    public_key BYTEA PRIMARY KEY CHECK (LENGTH(public_key) = 32),
    connect_key_id INTEGER NOT NULL REFERENCES app_connect_keys(id) ON DELETE CASCADE,
    expires_at TIMESTAMP WITH TIME ZONE NOT NULL,
    total_uses INTEGER NOT NULL CHECK (total_uses > 0),
    remaining_uses INTEGER NOT NULL CHECK (remaining_uses >= 0 AND remaining_uses <= total_uses),
    allowed_app_id BYTEA CHECK (allowed_app_id IS NULL OR LENGTH(allowed_app_id) = 32),
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    last_used TIMESTAMP WITH TIME ZONE
);
CREATE INDEX preauthorized_keys_connect_key_id_idx ON preauthorized_keys(connect_key_id);
CREATE INDEX preauthorized_keys_expires_at_idx ON preauthorized_keys(expires_at);
`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `
ALTER TABLE object_slabs DROP CONSTRAINT object_slabs_slab_digest_fkey;
ALTER TABLE object_slabs ADD CONSTRAINT object_slabs_slab_digest_fkey FOREIGN KEY (slab_digest) REFERENCES slabs(digest) ON DELETE RESTRICT;
`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `
CREATE TABLE sharing_keys (
    id BIGSERIAL PRIMARY KEY,
    account_id INTEGER NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    public_key BYTEA UNIQUE NOT NULL CHECK(LENGTH(public_key) = 32),
    nonce BYTEA UNIQUE NOT NULL CHECK(LENGTH(nonce) = 32), -- share_key = HKDF(app_key, nonce, "share key")
    use_description TEXT NOT NULL,
    expires_at TIMESTAMP WITH TIME ZONE, -- optional automatic expiration
    object_count BIGINT NOT NULL CHECK(object_count >= 0), -- number of attached objects, maintained by trigger
    size BIGINT NOT NULL CHECK(size >= 0), -- total logical size of attached objects (sum of object.Size())
    pinned_data BIGINT NOT NULL CHECK(pinned_data >= 0), -- total data size of attached objects before redundancy
    pinned_size BIGINT NOT NULL CHECK(pinned_size >= 0), -- total size of attached objects including redundancy
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW() -- allow sorting by update time
);
CREATE INDEX sharing_keys_account_id_idx ON sharing_keys(account_id);
CREATE INDEX sharing_keys_expires_at_idx ON sharing_keys(expires_at);

CREATE TABLE shared_objects (
    object_id BIGINT NOT NULL REFERENCES objects(id) ON DELETE CASCADE,
    sharing_key_id BIGINT NOT NULL REFERENCES sharing_keys(id) ON DELETE CASCADE,
    encrypted_data_key BYTEA UNIQUE NOT NULL CHECK(LENGTH(encrypted_data_key) = 72), -- user provided, data encryption key (xchacha20 nonce + key + tag)
    encrypted_meta_key BYTEA UNIQUE CHECK(LENGTH(encrypted_meta_key) = 72), -- user provided, metadata encryption key (xchacha20 nonce + key + tag)
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(), -- allow sorting by update time
    encrypted_metadata BYTEA, -- user provided, encrypted metadata
    data_signature BYTEA UNIQUE NOT NULL CHECK(LENGTH(data_signature) = 64), -- signature of blake2b(object_key || encrypted_data_key)
    meta_signature BYTEA UNIQUE NOT NULL CHECK(LENGTH(meta_signature) = 64), -- signature of blake2b(object ID || metadata key || encrypted_metadata)
    size BIGINT NOT NULL, -- logical size of the object (object.Size()), captured at attach time
    pinned_data BIGINT NOT NULL, -- data size of the object before redundancy, captured at attach time
    pinned_size BIGINT NOT NULL, -- size of the object including redundancy, captured at attach time
    PRIMARY KEY (object_id, sharing_key_id)
);
CREATE INDEX shared_objects_sharing_key_id_idx ON shared_objects(sharing_key_id);

CREATE FUNCTION shared_objects_maintain_totals() RETURNS TRIGGER AS $$
BEGIN
    IF (TG_OP = 'INSERT') THEN
        UPDATE sharing_keys SET
            object_count = sharing_keys.object_count + agg.object_count,
            size = sharing_keys.size + agg.size,
            pinned_data = sharing_keys.pinned_data + agg.pinned_data,
            pinned_size = sharing_keys.pinned_size + agg.pinned_size,
            updated_at = NOW()
        FROM (
            SELECT sharing_key_id,
                COUNT(*) AS object_count,
                SUM(size) AS size,
                SUM(pinned_data) AS pinned_data,
                SUM(pinned_size) AS pinned_size
            FROM new_rows
            GROUP BY sharing_key_id
        ) agg
        WHERE sharing_keys.id = agg.sharing_key_id;
    ELSIF (TG_OP = 'UPDATE') THEN
        UPDATE sharing_keys SET
            object_count = sharing_keys.object_count + agg.object_count,
            size = sharing_keys.size + agg.size,
            pinned_data = sharing_keys.pinned_data + agg.pinned_data,
            pinned_size = sharing_keys.pinned_size + agg.pinned_size,
            updated_at = NOW()
        FROM (
            SELECT sharing_key_id,
                SUM(object_count) AS object_count,
                SUM(size) AS size,
                SUM(pinned_data) AS pinned_data,
                SUM(pinned_size) AS pinned_size
            FROM (
                SELECT sharing_key_id, 1 AS object_count, size, pinned_data, pinned_size FROM new_rows
                UNION ALL
                SELECT sharing_key_id, -1, -size, -pinned_data, -pinned_size FROM old_rows
            ) deltas
            GROUP BY sharing_key_id
        ) agg
        WHERE sharing_keys.id = agg.sharing_key_id;
    ELSIF (TG_OP = 'DELETE') THEN
        UPDATE sharing_keys SET
            object_count = sharing_keys.object_count - agg.object_count,
            size = sharing_keys.size - agg.size,
            pinned_data = sharing_keys.pinned_data - agg.pinned_data,
            pinned_size = sharing_keys.pinned_size - agg.pinned_size,
            updated_at = NOW()
        FROM (
            SELECT sharing_key_id,
                COUNT(*) AS object_count,
                SUM(size) AS size,
                SUM(pinned_data) AS pinned_data,
                SUM(pinned_size) AS pinned_size
            FROM old_rows
            GROUP BY sharing_key_id
        ) agg
        WHERE sharing_keys.id = agg.sharing_key_id;
    END IF;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER shared_objects_maintain_totals_insert
AFTER INSERT ON shared_objects
REFERENCING NEW TABLE AS new_rows
FOR EACH STATEMENT EXECUTE FUNCTION shared_objects_maintain_totals();

CREATE TRIGGER shared_objects_maintain_totals_update
AFTER UPDATE ON shared_objects
REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
FOR EACH STATEMENT EXECUTE FUNCTION shared_objects_maintain_totals();

CREATE TRIGGER shared_objects_maintain_totals_delete
AFTER DELETE ON shared_objects
REFERENCING OLD TABLE AS old_rows
FOR EACH STATEMENT EXECUTE FUNCTION shared_objects_maintain_totals();
`)
		return err
	},
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		// Inserts took the column default and kept microseconds, so a client
		// cursor, which carries milliseconds, could never advance past such a
		// row. The UPDATE paths already truncate.
		_, err := tx.Exec(ctx, `
			ALTER TABLE object_events
				ALTER COLUMN updated_at SET DEFAULT date_trunc('second', NOW());
		`)
		return err
	},
	// TESSERA FORK (2026-08-16) -- see CONTEXT-INDEXD-FORKS.md
	//
	// Makes the MaxCollateral usability gate's assumed data-per-host
	// configurable instead of a hardcoded 1E12 in the SQL.
	//
	// Upstream hosts.go asked: "could this host collateralise 1 TB of data for
	// the full contract period?" -- `settings_max_collateral >= settings_collateral
	// * one_tb * contracts_period`, where `one_tb` was the literal 1E12. That is
	// an aspirational sizing constant with no relation to how much we actually
	// store. We target 20 GB per contract, so the gate demanded collateral for
	// FIFTY TIMES the data we will ever place, and it scales with
	// contracts_period, so our move to a 179-day period made it ~4.3x stricter.
	// Measured at period 25776: 370 of 501 scan-OK hosts passed at 1 TB versus
	// 497 at 20 GB -- the assumption alone withheld 127 usable hosts.
	//
	// DEFAULT IS 1E12, byte-identical to upstream behaviour: an operator who
	// never touches this sees no change. Tessera sets 20e9.
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `
			ALTER TABLE global_settings
				ADD COLUMN IF NOT EXISTS hosts_collateral_target_bytes NUMERIC NOT NULL DEFAULT 1E12
				CHECK (hosts_collateral_target_bytes > 0);
		`)
		return err
	},
	// TESSERA FORK (2026-09-10) -- Sonnet packet "standing-gate slice 2 (funder pause)".
	//
	// Product law: the shared contract on a host stays up; each customer pubkey has its own
	// tab on that host; lapse = stop refilling THAT tab, not the shared contract, and not
	// via DeleteAccount (which is a different, existing, harder mechanism -- full account
	// close, pin/object loss). This column is the soft, reversible "stop funding" lever:
	// an account can be paused and unpaused any number of times with zero data-loss side
	// effects, unlike DeleteAccount's soft-delete + pinned-total reclaim.
	//
	// funding_paused defaults to false so every existing account (and every future one,
	// until an admin explicitly pauses it) keeps today's behaviour byte-identical --
	// same reasoning as every other additive column in this file (hosts_collateral_target_bytes
	// above, the MV additions elsewhere). Deliberately a boolean, not a paused_at timestamptz:
	// this packet has no need for "how long has it been paused" (no grace/billing-lapse UI
	// yet -- that is later work per the packet's own product-law section), so the simpler
	// type is used. If a future packet needs the timestamp, add paused_at separately then;
	// do not overload this column's meaning.
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `
			ALTER TABLE accounts
				ADD COLUMN IF NOT EXISTS funding_paused BOOLEAN NOT NULL DEFAULT false;
		`)
		return err
	},
	// TESSERA FORK (2026-10-05) -- P3a per-account funding budget.
	//
	// funding_budget_usd is NULL for unenforced (legacy) accounts; once set, the
	// funding loop stops refilling the account when funding_spent_usd reaches it.
	// The defaults keep existing accounts byte-identical to today's behaviour
	// (NULL budget, zero spend), so an operator who never uses this sees no
	// change. The events table records every accepted USD budget increment;
	// credit_id is globally UNIQUE so a credit can never be replayed or moved to
	// another account (a duplicate raises a unique violation, which the
	// increment endpoint maps to a 409).
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		if _, err := tx.Exec(ctx, `
			ALTER TABLE accounts
				ADD COLUMN IF NOT EXISTS funding_budget_usd NUMERIC,
				ADD COLUMN IF NOT EXISTS funding_spent_usd NUMERIC NOT NULL DEFAULT 0;
		`); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `
			CREATE TABLE IF NOT EXISTS account_funding_budget_events (
				id BIGSERIAL PRIMARY KEY,
				account_id INTEGER NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
				credit_id BIGINT NOT NULL UNIQUE,
				delta_usd NUMERIC NOT NULL CHECK (delta_usd >= 0),
				created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now()
			);
		`)
		return err
	},
	// TESSERA FORK (2026-11-03) -- Money-10 stage 5: per-(account, host)
	// cumulative deposit ledger. Every account replenishment the funding loop
	// makes is added here in hastings, so the moneyd download meter can tell a
	// refill from spending (consumed = deposited - balance on the host).
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `
			CREATE TABLE IF NOT EXISTS account_host_deposits (
				account_id INTEGER NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
				host_id INTEGER NOT NULL REFERENCES hosts(id) ON DELETE CASCADE,
				deposited_hastings NUMERIC NOT NULL DEFAULT 0 CHECK (deposited_hastings >= 0),
				deposits BIGINT NOT NULL DEFAULT 0,
				updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
				PRIMARY KEY (account_id, host_id)
			);`)
		return err
	},
	// TESSERA FORK (2026-11-09) -- Sonnet packet "per-account fundable hosts
	// (geo funding)". The per-account seed of candidate hosts (closest live
	// offer_n at first real deposit), UNION'd at query time with the
	// account's holding hosts (account_slabs -> slab_sectors -> sectors,
	// never stored here -- see persist/postgres/funding.go). Rows are
	// written by an external seeder (dataplane/hostfilter has the geo/
	// offer_n logic indexd's own module deliberately does not depend on)
	// via the admin API; indexd itself never computes the seed, only reads
	// and gates on it.
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `
			CREATE TABLE IF NOT EXISTS account_fundable_hosts (
				account_id INTEGER NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
				host_id INTEGER NOT NULL REFERENCES hosts(id) ON DELETE CASCADE,
				added_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
				source TEXT NOT NULL DEFAULT 'seed',
				PRIMARY KEY (account_id, host_id)
			);
			CREATE INDEX IF NOT EXISTS account_fundable_hosts_added_at_idx
				ON account_fundable_hosts (account_id, added_at);`)
		return err
	},
	// TESSERA FORK (2026-11-10) -- Sonnet packet "fundable-set ceiling is a CPU
	// storm". Every funding pass previously called FundableSetSize's 100k-row
	// DISTINCT UNION query once per HOST (contracts/funding.go's
	// enforceFundableSetCeiling, called per accounts.HostAccount row, which is
	// one row per (account, host)) -- not once per account. For an account with
	// hundreds of hosts (e.g. Arnie, 346) that is hundreds of redundant
	// ~220ms-each queries every ~6-minute funding pass, with nothing having
	// changed between them: the ceiling check cannot change who gets paid or how
	// much, only whether a whole account's pass is deferred. This column moves
	// the expensive recompute to the WRITE paths that can actually grow the set
	// (AddFundableHosts; RefreshFundableSetCeilingFlagForSlab, called once per
	// repaired slab, not once per migrated sector or per host) -- the funding
	// pass now reads this single indexed boolean per host instead.
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `ALTER TABLE accounts ADD COLUMN IF NOT EXISTS fundable_set_over_ceiling BOOLEAN NOT NULL DEFAULT FALSE`)
		return err
	},
	// TESSERA FORK (2026-11-22) -- Sonnet packet "funding membership push
	// (Stage 1)". Maintained replacement for the funding planner's live
	// UNION scan against account_slabs -> slab_sectors -> sectors (see
	// fundableAccountIDsForHost in funding.go). Kept current by a narrow
	// delta queue the pin/unpin/migration paths write to -- see
	// funding_membership_deltas below and funding_membership.go.
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `
			CREATE TABLE funding_membership (
				account_id BIGINT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
				host_id BIGINT NOT NULL REFERENCES hosts(id) ON DELETE CASCADE,
				sector_count BIGINT NOT NULL DEFAULT 0,
				updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
				PRIMARY KEY (account_id, host_id)
			);
			CREATE INDEX funding_membership_host_id_idx ON funding_membership(host_id);
		`)
		return err
	},
	// Narrow queue so neither side of the membership update ever waits on
	// the other: the pin/unpin/migration-away transaction enqueues a small
	// delta row here and commits without waiting for it to be applied; the
	// funding side (FlushFundingMembershipDelta) never joins or locks pin
	// tables. Deliberately has no foreign keys -- it must stay cheap to
	// insert from inside a pin transaction and must never block on a
	// concurrent account/host delete.
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `
			CREATE TABLE funding_membership_deltas (
				id BIGSERIAL PRIMARY KEY,
				account_id BIGINT NOT NULL,
				host_id BIGINT NOT NULL,
				membership_delta BIGINT NOT NULL,
				created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
			);
		`)
		return err
	},
	// Host-gates work (2026-11-30, Sonnet packet host-gates-funding-miss): a second
	// reachability signal alongside the scanner's consecutive_failed_scans /
	// last_successful_scan pair, fed by REAL RHP4 traffic that funding already
	// performs (FundAccounts -> ReplenishAccounts). Deliberately the SAME SHAPE as
	// the scan columns (flat counter + success timestamp, no decay) so a future gate
	// can sum consecutive_failed_scans + consecutive_funding_misses directly. Per
	// Skeen's correction: only a TRUE TRANSPORT FAILURE (host never answered at all --
	// rhp.ErrorCode falls through to ErrorCodeTransport because the error isn't a
	// typed *rhp.RPCError) counts as a miss. A host that answers and declines --
	// including ErrNotEnoughStorage, ErrNotAcceptingContracts, insufficient-funds-on-
	// the-host's-books, etc. -- is NOT exclusionary for reachability; it proved it is
	// alive, it just said no for a legitimate reason. See
	// tessera-silos/indexd/artifacts/REPORT-gates-promotion-demotion-inventory-2026-11-30.md.
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `
			ALTER TABLE hosts ADD COLUMN consecutive_funding_misses INTEGER NOT NULL DEFAULT 0;
			ALTER TABLE hosts ADD COLUMN last_successful_funding TIMESTAMP WITH TIME ZONE;
		`)
		return err
	},
	// TODOs item 1b (2026-12-01): fundingd publishes the per-host active
	// account/pool count it already computes (the same sum
	// ContractFundTarget used to read directly via AccountFundingInfo/
	// PoolFundingInfo) so indexd can size contract allowances from this
	// table instead of querying client/quota data directly. Additive only
	// -- no existing table changed. See
	// SPEC-hermes-todos-item1b-fund-count-provider-2026-12-01.md.
	func(ctx context.Context, tx *txn, log *zap.Logger) error {
		_, err := tx.Exec(ctx, `
			CREATE TABLE host_fund_targets (
				host_id      BIGINT PRIMARY KEY REFERENCES hosts(id) ON DELETE CASCADE,
				active_count BIGINT NOT NULL,
				computed_at  TIMESTAMPTZ NOT NULL
			);
		`)
		return err
	},
	// HANDOFF Append-Ready Gate 1 (2026-12-02): persist the result of
	// contracttypes.Contract.GoodForAppend, which performContractFormation
	// already computes per contract every maintenance pass and previously
	// discarded. Fail-closed default (FALSE). Slot 30, named append_ready.
	// The funding controller takes slot 31 after this one.
	// This column is NOT consumed by pair_state, the writable_pairs view,
	// or hostfilter yet. See migrateAppendReady.
	migrateAppendReady,
	// Funding controller. See migrateFundingController. Slot 31.
	migrateFundingController,
	// Funding controller proportional step. See
	// migrateFundingControllerStepPct. Slot 32.
	migrateFundingControllerStepPct,

	// migrateEgressRank. Slot 33.
	migrateEgressRank,

	// Ratio-based funding controller band (distinct-hosts-refused-per-slab
	// / min_shards_per_slab), alongside the existing raw-count band. See
	// migrateFundingControllerRatioBand. Slot 34.
	migrateFundingControllerRatioBand,

	// migrateIngressRank. Slot 35.
	migrateIngressRank,

	// slab_unrecoverable: upstream's give-up for slabs below MinShards for
	// RecoveryWindow. Slot 36.
	migrateSlabUnrecoverable,

	// host_block_events: minimal audit trail for blocklisting decisions. Slot 37.
	migrateHostBlockEvents,

	// funding_controller_per_host: converts every funding-controller column
	// from per-bag USD to USD per host. Slot 38.
	migrateFundingControllerPerHost,
}

// appendReadyMigrationSQL is the upgrade from db_version 29
// (host_fund_targets) to slot 30. The INSERT version and name must match
// migrationSlots' append_ready entry and the same INSERT in init.sql.
// TestMigrationSlots fails if those three drift.
const appendReadyMigrationSQL = `
ALTER TABLE contracts ADD COLUMN append_ready BOOLEAN NOT NULL DEFAULT FALSE;
CREATE TABLE schema_migrations (
    version INTEGER PRIMARY KEY,
    name TEXT NOT NULL UNIQUE
);
INSERT INTO schema_migrations (version, name) VALUES (30, 'append_ready');
`

func migrateAppendReady(ctx context.Context, tx *txn, log *zap.Logger) error {
	slot, err := migrationSlotByName("append_ready")
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, appendReadyMigrationSQL); err != nil {
		return err
	}
	var owner string
	if err := tx.QueryRow(ctx, `SELECT name FROM schema_migrations WHERE version = $1`, slot.version).Scan(&owner); err != nil {
		return fmt.Errorf("append_ready migration did not record slot %d: %w", slot.version, err)
	}
	if owner != slot.name {
		return fmt.Errorf("migration slot %d is recorded as %q, not %q", slot.version, owner, slot.name)
	}
	if log != nil {
		log.Debug("append_ready migration applied", zap.Int64("version", slot.version), zap.String("name", slot.name))
	}
	return nil
}
