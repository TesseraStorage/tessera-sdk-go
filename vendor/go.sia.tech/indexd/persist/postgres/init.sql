CREATE TABLE quotas (
    name TEXT PRIMARY KEY CHECK (LENGTH(name) > 0 AND LENGTH(name) <= 32), -- unique, human-readable key
    description TEXT NOT NULL,
    max_pinned_data BIGINT NOT NULL CHECK (max_pinned_data >= 0), -- max pinned data in bytes
    total_uses INTEGER NOT NULL CHECK (total_uses >= 0),
    fund_target_bytes BIGINT NOT NULL CHECK (fund_target_bytes >= 0) -- funding target in bytes per host (0 means no funding)
);

-- insert default quota: 1TB max data, 5 total uses, 4 GB fund target
INSERT INTO quotas (name, description, max_pinned_data, total_uses, fund_target_bytes)
VALUES ('default', 'Default quota', 1000000000000, 5, 4000000000);

CREATE TABLE app_connect_keys (
    id SERIAL PRIMARY KEY,
    user_secret BYTEA UNIQUE NOT NULL CHECK (LENGTH(user_secret) = 32),
    app_key TEXT UNIQUE NOT NULL,
    use_description TEXT NOT NULL,
    quota_name TEXT NOT NULL REFERENCES quotas(name),
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    last_used TIMESTAMP WITH TIME ZONE,
    pinned_data BIGINT NOT NULL DEFAULT 0 CHECK (pinned_data >= 0), -- total pinned data in bytes before redundancy
    pinned_size BIGINT NOT NULL DEFAULT 0 CHECK (pinned_size >= 0) -- total pinned data in bytes including redundancy
);
CREATE INDEX app_connect_keys_quota_name_idx ON app_connect_keys(quota_name);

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

CREATE TABLE accounts (
    id SERIAL PRIMARY KEY,
    public_key BYTEA UNIQUE NOT NULL CHECK (LENGTH(public_key) = 32),
    connect_key_id INTEGER NOT NULL REFERENCES app_connect_keys(id),

    pinned_data BIGINT NOT NULL DEFAULT 0 CHECK (pinned_data >= 0), -- total pinned data in bytes before redundancy
    pinned_size BIGINT NOT NULL DEFAULT 0 CHECK (pinned_size >= 0), -- total pinned data in bytes including redundancy
    max_pinned_data BIGINT NOT NULL CHECK (max_pinned_data >= 0), -- max pinned data in bytes
    app_id BYTEA NOT NULL DEFAULT '\x0000000000000000000000000000000000000000000000000000000000000000'::bytea CHECK (LENGTH(app_id) = 32), -- app identifier
    name TEXT NOT NULL DEFAULT '',
    description TEXT NOT NULL DEFAULT '',
    logo_url TEXT NOT NULL DEFAULT '',
    service_url TEXT NOT NULL DEFAULT '',
    last_used TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    deleted_at TIMESTAMP WITH TIME ZONE,
    -- TESSERA FORK (2026-09-10) -- Sonnet packet "standing-gate slice 2 (funder pause)".
    -- Soft, reversible per-account funding lever: pausing stops refilling THIS account's
    -- tab on a shared host contract without touching the contract or calling DeleteAccount
    -- (pins/objects stay). See persist/postgres/migrations.go for the upgrade-path column
    -- add on existing databases; kept here too so a fresh install has it at CREATE time.
    funding_paused BOOLEAN NOT NULL DEFAULT false,

    -- TESSERA FORK (2026-10-05) -- P3a per-account funding budget.
    -- NULL funding_budget_usd means the account is unenforced (legacy behaviour);
    -- funding_spent_usd accumulates charges in USD. See persist/postgres/migrations.go
    -- for the upgrade-path adds on existing databases; kept here too so a fresh
    -- install has them at CREATE time.
    funding_budget_usd NUMERIC,
    funding_spent_usd NUMERIC NOT NULL DEFAULT 0,

    -- TESSERA FORK (2026-11-10) -- Sonnet packet "fundable-set ceiling is a
    -- CPU storm". Cheap, indexed flag re-derived by the writes that can grow
    -- an account's fundable set (AddFundableHosts,
    -- RefreshFundableSetCeilingFlagForSlab in persist/postgres), so the
    -- funding pass's per-host ceiling check (contracts/funding.go) never has
    -- to run the ~100k-row FundableSetSize scan itself. See
    -- persist/postgres/migrations.go for the upgrade-path column add on
    -- existing databases; kept here too so a fresh install has it at CREATE
    -- time.
    fundable_set_over_ceiling BOOLEAN NOT NULL DEFAULT FALSE
);
CREATE INDEX accounts_last_used_idx ON accounts(last_used);
CREATE INDEX accounts_deleted_at_idx ON accounts(deleted_at);
CREATE INDEX accounts_connect_key_id_idx ON accounts(connect_key_id);
CREATE INDEX accounts_app_id_idx ON accounts(app_id) WHERE deleted_at IS NULL;

-- One row per accepted budget increment (deposit) credited to an account. credit_id
-- is UNIQUE globally, so a credit can never be counted twice or moved to another
-- account; a duplicate insert raises a unique violation.
CREATE TABLE account_funding_budget_events (
    id BIGSERIAL PRIMARY KEY,
    account_id INTEGER NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    credit_id BIGINT NOT NULL UNIQUE,
    delta_usd NUMERIC NOT NULL CHECK (delta_usd >= 0),
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now()
);

CREATE TABLE hosts (
    id SERIAL PRIMARY KEY,
    public_key BYTEA UNIQUE NOT NULL CHECK (LENGTH(public_key) = 32),
    consecutive_failed_scans INTEGER NOT NULL DEFAULT 0,
    -- consecutive_funding_misses/last_successful_funding: same shape as the scan pair
    -- above, fed by real RHP4 funding traffic instead of the background scanner. Added
    -- 2026-11-30 (host-gates-funding-miss). See persist/postgres/migrations.go for the
    -- rationale (transport-failure-only trigger) and init.sql/migration parity note.
    consecutive_funding_misses INTEGER NOT NULL DEFAULT 0,
    last_successful_funding TIMESTAMP WITH TIME ZONE,
    recent_uptime DOUBLE PRECISION NOT NULL DEFAULT 0.9 CHECK (recent_uptime > 0 AND recent_uptime < 1),
    last_integrity_check TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    last_failed_scan TIMESTAMP WITH TIME ZONE,
    last_successful_scan TIMESTAMP WITH TIME ZONE,
    last_announcement TIMESTAMP WITH TIME ZONE NOT NULL,
    has_quic BOOLEAN NOT NULL DEFAULT FALSE,
    has_siamux BOOLEAN NOT NULL DEFAULT FALSE,
    next_scan TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    country_code TEXT NOT NULL DEFAULT '',
    location POINT NOT NULL DEFAULT POINT(0.0, 0.0),
    lost_sectors INTEGER NOT NULL DEFAULT 0,
    unpinned_sectors INTEGER NOT NULL DEFAULT 0 CHECK (unpinned_sectors >= 0),
    stuck_since TIMESTAMP WITH TIME ZONE,

    scans INTEGER NOT NULL DEFAULT 0 CHECK (scans >= 0),
    scans_failed INTEGER NOT NULL DEFAULT 0 CHECK (scans_failed >= 0),

    usage_account_funding NUMERIC(50,0) NOT NULL DEFAULT 0,
    usage_total_spent NUMERIC(50,0) NOT NULL DEFAULT 0,

    settings_protocol_version BYTEA NOT NULL DEFAULT '\x000000'::bytea CHECK (LENGTH(settings_protocol_version) = 3),
    settings_release TEXT NOT NULL DEFAULT '',
    settings_wallet_address BYTEA NOT NULL DEFAULT '\x0000000000000000000000000000000000000000000000000000000000000000'::bytea CHECK (LENGTH(settings_wallet_address) = 32),
    settings_accepting_contracts BOOLEAN NOT NULL DEFAULT FALSE,
    settings_max_collateral NUMERIC(50,0) NOT NULL DEFAULT 0,
    settings_max_contract_duration BIGINT NOT NULL DEFAULT 0,
    settings_remaining_storage BIGINT NOT NULL DEFAULT 0,
    settings_total_storage BIGINT NOT NULL DEFAULT 0,
    settings_contract_price NUMERIC(50,0) NOT NULL DEFAULT 0,
    settings_collateral NUMERIC(50,0) NOT NULL DEFAULT 0,
    settings_storage_price NUMERIC(50,0) NOT NULL DEFAULT 0,
    settings_ingress_price NUMERIC(50,0) NOT NULL DEFAULT 0,
    settings_egress_price NUMERIC(50,0) NOT NULL DEFAULT 0,
    settings_free_sector_price NUMERIC(50,0) NOT NULL DEFAULT 0,
    settings_tip_height BIGINT NOT NULL DEFAULT 0,
    settings_valid_until TIMESTAMP WITH TIME ZONE,
    settings_signature BYTEA NOT NULL DEFAULT '\x00000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000'::bytea CHECK (LENGTH(settings_signature) = 64),
    -- 1 = cheapest+fastest; NULL = not ranked. Written by wrvm each pass.
    egress_rank INTEGER,
    -- 1 = fastest to write to (speed only); NULL = not ranked. Written by wrvm each pass.
    ingress_rank INTEGER
);
CREATE INDEX hosts_next_scan_idx ON hosts(next_scan);

-- speed up querying for stuck hosts
CREATE INDEX hosts_stuck_since_idx ON hosts(stuck_since) WHERE stuck_since IS NOT NULL;

CREATE INDEX hosts_last_integrity_check_idx ON hosts(last_integrity_check ASC);
CREATE INDEX hosts_lost_sectors_idx ON hosts(lost_sectors);
CREATE INDEX hosts_usage_total_spent_idx ON hosts(usage_total_spent DESC);

-- speed up querying by country
CREATE INDEX hosts_country_code_idx ON hosts(country_code);

-- speed up ordering by distance to a location
CREATE INDEX hosts_location_gist_idx ON hosts USING GIST (location);

CREATE TABLE account_hosts (
    account_id INTEGER NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    host_id INTEGER NOT NULL REFERENCES hosts(id) ON DELETE CASCADE,
    next_fund TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    consecutive_failed_funds INTEGER NOT NULL DEFAULT 0,
    CONSTRAINT account_hosts_pk PRIMARY KEY (account_id, host_id)
);
CREATE INDEX account_hosts_host_id_next_fund_idx ON account_hosts (host_id, next_fund);
CREATE INDEX account_hosts_account_id_consecutive_failed_funds_idx ON account_hosts (account_id, consecutive_failed_funds);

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
    sharing_attached BOOLEAN NOT NULL DEFAULT FALSE, -- whether the pool's derived sharing account has been attached on this host
    CONSTRAINT pool_hosts_pk PRIMARY KEY (pool_id, host_id)
);
CREATE INDEX pool_hosts_host_id_next_fund_idx ON pool_hosts (host_id, next_fund);
-- partial index for SharingPoolAttachments: only indexes pools whose sharing
-- account still needs attaching
CREATE INDEX pool_hosts_sharing_unattached_idx ON pool_hosts (host_id) WHERE sharing_attached = FALSE;

CREATE TABLE pool_attachments (
    pool_id INTEGER NOT NULL,
    host_id INTEGER NOT NULL,
    account_id INTEGER NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    CONSTRAINT pool_attachments_pk PRIMARY KEY (pool_id, host_id, account_id),
    CONSTRAINT pool_attachments_pool_host_fk FOREIGN KEY (pool_id, host_id) REFERENCES pool_hosts(pool_id, host_id) ON DELETE CASCADE
);
CREATE INDEX pool_attachments_account_id_host_id_idx ON pool_attachments (account_id, host_id);

CREATE TABLE hosts_blocklist (
    public_key BYTEA PRIMARY KEY CHECK (LENGTH(public_key) = 32),
    added TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    reasons TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[]
);
CREATE INDEX hosts_blocklist_reasons_gin_idx ON hosts_blocklist USING GIN(reasons);

-- host_block_events (slot 37): one row per blocklisting decision, capturing the
-- host's price settings and the SC/USD rate at that moment so a block can be
-- explained after the fact instead of inferred from current settings.
CREATE TABLE host_block_events (
    id BIGSERIAL PRIMARY KEY,
    observed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    public_key BYTEA NOT NULL CHECK (LENGTH(public_key) = 32),
    reasons TEXT[] NOT NULL,
    health BOOLEAN NOT NULL,
    egress_price NUMERIC(50,0) NOT NULL,
    ingress_price NUMERIC(50,0) NOT NULL,
    storage_price NUMERIC(50,0) NOT NULL,
    collateral NUMERIC(50,0) NOT NULL,
    contract_price NUMERIC(50,0) NOT NULL,
    free_sector_price NUMERIC(50,0) NOT NULL,
    sc_usd_rate NUMERIC
);
CREATE INDEX host_block_events_pk_idx ON host_block_events (public_key, observed_at DESC);

CREATE TABLE host_addresses (
    id SERIAL PRIMARY KEY,
    host_id INTEGER NOT NULL REFERENCES hosts(id) ON DELETE CASCADE,
    net_address TEXT NOT NULL,
    protocol SMALLINT NOT NULL
);
CREATE INDEX host_addresses_host_id_idx ON host_addresses (host_id);

CREATE TABLE syncer_peers (
    ip_address INET NOT NULL,
    port INTEGER NOT NULL CHECK (port BETWEEN 1 AND 65535),
    first_seen TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    last_connect TIMESTAMP WITH TIME ZONE,
    synced_blocks INTEGER NOT NULL DEFAULT 0 CHECK (synced_blocks >= 0),
    sync_duration INTEGER NOT NULL DEFAULT 0 CHECK (sync_duration >= 0),
    PRIMARY KEY (ip_address, port)
);

CREATE TABLE syncer_bans (
    net_cidr CIDR PRIMARY KEY,
    expiration TIMESTAMP WITH TIME ZONE NOT NULL,
    reason TEXT NOT NULL
);
CREATE INDEX syncer_bans_expiration_idx ON syncer_bans (expiration);
CREATE INDEX syncer_bans_net_cidr_idx ON syncer_bans USING gist (net_cidr inet_ops); -- fast subnet matches

CREATE TABLE wallet_broadcasted_sets (
    id SERIAL PRIMARY KEY,
    chain_index BYTEA NOT NULL CHECK (LENGTH(chain_index) = 8+32),
    set_id BYTEA UNIQUE NOT NULL CHECK (LENGTH(set_id) = 32),
    transactions BYTEA NOT NULL,
    broadcasted_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE TABLE wallet_events (
    id SERIAL PRIMARY KEY,
    chain_index BYTEA NOT NULL CHECK (LENGTH(chain_index) = 8+32),
    maturity_height INTEGER NOT NULL,
    event_id BYTEA UNIQUE NOT NULL CHECK (LENGTH(event_id) = 32),
    event_type TEXT NOT NULL,
    event_data BYTEA NOT NULL
);
CREATE INDEX wallet_events_chain_index_idx ON wallet_events(chain_index);
CREATE INDEX wallet_events_maturity_height_id_idx ON wallet_events(maturity_height DESC, id DESC);

CREATE TABLE wallet_siacoin_elements (
    id SERIAL PRIMARY KEY,
    output_id BYTEA UNIQUE NOT NULL CHECK (LENGTH(output_id) = 32),
    value NUMERIC(50,0) NOT NULL,
    address BYTEA NOT NULL CHECK (LENGTH(address) = 32),
    merkle_proof BYTEA NOT NULL,
    leaf_index INTEGER NOT NULL,
    maturity_height INTEGER NOT NULL
);

CREATE TABLE global_settings (
    id INTEGER PRIMARY KEY NOT NULL DEFAULT 0 CHECK (id = 0), -- enforce a single row
    db_version INTEGER NOT NULL, -- used for migrations

    -- chain index of the last scanned block
    scanned_height BIGINT NOT NULL DEFAULT 0 CHECK(scanned_height >= 0),
    scanned_block_id BYTEA NOT NULL DEFAULT '\x0000000000000000000000000000000000000000000000000000000000000000'::bytea CHECK (LENGTH(scanned_block_id) = 32),

    -- wallet info
    wallet_hash BYTEA CHECK(wallet_hash IS NULL OR LENGTH(wallet_hash) = 32), -- used to prevent wallet seed changes

    -- contract manager settings
    contracts_maintenance_enabled BOOLEAN NOT NULL DEFAULT FALSE,
    contracts_wanted INTEGER NOT NULL DEFAULT 50 CHECK(contracts_wanted > 0), -- number of contracts to maintain
    contracts_renew_window INTEGER NOT NULL DEFAULT 144 * 7 * 2 CHECK(contracts_renew_window > 0), -- 2 weeks
    contracts_period INTEGER NOT NULL DEFAULT 144 * 7 * 6 CHECK(contracts_period > contracts_renew_window), -- 6 weeks

    -- host manager settings
    hosts_min_protocol_version BYTEA, -- used for host checks
    hosts_min_collateral NUMERIC(50,0), -- hastings / byte / block
    hosts_max_storage_price NUMERIC(50,0), -- hastings / byte / block
    hosts_max_ingress_price NUMERIC(50,0), -- hastings / byte
    hosts_max_egress_price NUMERIC(50,0), -- hastings / byte

    -- TESSERA FORK (2026-08-16) -- see CONTEXT-INDEXD-FORKS.md.
    -- How much data per host the MaxCollateral usability check assumes we intend
    -- to store: a host passes only if
    --   settings_max_collateral >= settings_collateral * this * contracts_period
    -- Upstream hardcoded this as the literal 1E12 inside the usability SQL
    -- (hosts.go `one_tb`), so it could not be changed. DEFAULT 1E12 keeps
    -- upstream behaviour byte-identical; Tessera runs 20e9 to match the ~20 GB
    -- we actually place per contract. MUST stay in sync with the migration that
    -- adds this column for already-initialized databases.
    hosts_collateral_target_bytes NUMERIC NOT NULL DEFAULT 1E12 CHECK (hosts_collateral_target_bytes > 0),

    -- pin manager settings
    pins_currency VARCHAR(3) NOT NULL DEFAULT '',
    pins_min_collateral DOUBLE PRECISION NOT NULL DEFAULT 0 CHECK (pins_min_collateral >= 0),
    pins_max_storage_price DOUBLE PRECISION NOT NULL DEFAULT 0 CHECK (pins_max_storage_price >= 0),
    pins_max_ingress_price DOUBLE PRECISION NOT NULL DEFAULT 0 CHECK (pins_max_ingress_price >= 0),
    pins_max_egress_price DOUBLE PRECISION NOT NULL DEFAULT 0 CHECK (pins_max_egress_price >= 0),

    -- Funding controller (2026-12-01; units are USD PER HOST since slot 38,
    -- funding_controller_per_host) -- MUST stay in sync with the migrations
    -- that add these columns for already-initialized databases
    -- (persist/postgres/funding_controller_per_host.go). Every value here is
    -- USD per host: a flat prefund deposited to each host in a client's tray.
    -- Bag/tray size decides WHICH hosts are funded, never how much each gets.
    -- See contracts.FundingControllerState for field meaning.
    funding_controller_target_usd NUMERIC NOT NULL DEFAULT 0.001145 CHECK (funding_controller_target_usd > 0),
    funding_controller_fallback_usd NUMERIC NOT NULL DEFAULT 0.012 CHECK (funding_controller_fallback_usd > 0),
    funding_controller_upper_bound INTEGER NOT NULL DEFAULT 11,
    funding_controller_lower_bound INTEGER NOT NULL DEFAULT 9 CHECK (funding_controller_upper_bound > funding_controller_lower_bound),
    funding_controller_step_usd NUMERIC NOT NULL DEFAULT 0.0001145 CHECK (funding_controller_step_usd > 0),
    -- funding_controller_step_pct is the step as a fraction of the
    -- current target (0.01 = 1%); this is what the reducer actually uses
    -- now. step_usd above is legacy/unused by the step calculation, kept
    -- only for display continuity.
    funding_controller_step_pct NUMERIC NOT NULL DEFAULT 0.01 CHECK (funding_controller_step_pct > 0),
    -- Ratio-based band (distinct hosts refused for funds in the worst slab,
    -- divided by min_shards_per_slab), alongside the legacy raw-count band
    -- above. See migrateFundingControllerRatioBand / NOTES-dhfm-ratio-band.
    funding_controller_upper_bound_ratio NUMERIC NOT NULL DEFAULT 0.4,
    funding_controller_lower_bound_ratio NUMERIC NOT NULL DEFAULT 0.0 CHECK (funding_controller_upper_bound_ratio > funding_controller_lower_bound_ratio AND funding_controller_lower_bound_ratio >= 0),
    -- Weight on price in the egress_rank blend (speed gets 1 - this).
    egress_rank_price_weight NUMERIC NOT NULL DEFAULT 0.5 CHECK (egress_rank_price_weight >= 0 AND egress_rank_price_weight <= 1),
    funding_controller_stale_hours INTEGER NOT NULL DEFAULT 36 CHECK (funding_controller_stale_hours > 0),
    funding_controller_last_measurement_peak_refusals INTEGER,
    funding_controller_last_measurement_at TIMESTAMP WITH TIME ZONE,
    -- armed defaults to false: a migrated or fresh database keeps today's
    -- per-host seed target (0.001145) until an operator sets this to true.
    -- fundingcontrol will not write the target or the host-filter file while
    -- it is false.
    funding_controller_armed BOOLEAN NOT NULL DEFAULT false,
    funding_controller_min_target_usd NUMERIC NOT NULL DEFAULT 0.0005725 CHECK (funding_controller_min_target_usd > 0),
    funding_controller_max_target_usd NUMERIC NOT NULL DEFAULT 0.012 CHECK (funding_controller_max_target_usd >= funding_controller_min_target_usd),
    funding_controller_max_step_usd NUMERIC NOT NULL DEFAULT 0.0001145 CHECK (funding_controller_max_step_usd > 0),
    funding_controller_cooldown_hours INTEGER NOT NULL DEFAULT 24 CHECK (funding_controller_cooldown_hours >= 0),
    funding_controller_last_applied_at TIMESTAMP WITH TIME ZONE,
    CONSTRAINT funding_controller_target_within_clamp_check CHECK (
        funding_controller_target_usd >= funding_controller_min_target_usd
        AND funding_controller_target_usd <= funding_controller_max_target_usd
    )
);

CREATE TABLE contracts (
  id SERIAL PRIMARY KEY,
  host_id INTEGER REFERENCES hosts(id) NOT NULL,
  contract_id BYTEA NOT NULL UNIQUE CHECK (LENGTH(contract_id) = 32),

  -- lifetime related columns
  formation TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
  proof_height BIGINT NOT NULL, -- start of proof window
  expiration_height BIGINT NOT NULL, -- end of proof window
  renewed_from BYTEA UNIQUE REFERENCES contracts(contract_id),
  renewed_to BYTEA UNIQUE REFERENCES contracts(contract_id),
  revision_number INTEGER NOT NULL DEFAULT 0 CHECK(revision_number >= 0),
  state SMALLINT NOT NULL DEFAULT 0, -- 0 = 'pending', 1 = 'active', 2 = 'resolved', 3 = 'expired', 4 = 'rejected'

  -- revision broadcast related columns
  last_broadcast_attempt TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),

  -- contract pruning
  next_prune TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW() + INTERVAL '1 day',

  -- metrics for visualization (not ACID)
  capacity BIGINT NOT NULL DEFAULT 0 CHECK(capacity >= size),
  size BIGINT NOT NULL DEFAULT 0 CHECK(size >= 0),

  -- costs
  contract_price DECIMAL(50, 0) NOT NULL, -- used to display cost of forming contract
  initial_allowance DECIMAL(50, 0) NOT NULL, -- used when refreshing contract to increase budget
  remaining_allowance DECIMAL(50, 0) NOT NULL DEFAULT 0 CHECK(remaining_allowance >= 0), -- remaining allowance
  miner_fee DECIMAL(50, 0) NOT NULL, -- miner fee added when forming/renewing contract
  used_collateral DECIMAL(50, 0) NOT NULL DEFAULT 0 CHECK(used_collateral <= total_collateral), -- collateral (allocated)
  total_collateral DECIMAL(50, 0) NOT NULL, -- total collateral (allocated+unallocated)

  -- contract state
  good BOOLEAN NOT NULL DEFAULT TRUE,

  -- append_ready: persisted result of the most recent GoodForAppend
  -- evaluation (contracts/form.go's performContractFormation, run every
  -- maintenance pass). Fail-closed default -- a contract no maintenance
  -- pass has evaluated yet reads as not append-ready. See
  -- persist/postgres/migrations.go for the upgrade-path column add on
  -- existing databases; kept here too so a fresh install has it at CREATE
  -- time.
  append_ready BOOLEAN NOT NULL DEFAULT FALSE,

  -- spending (not ACID)
  append_sector_spending DECIMAL(50, 0) NOT NULL DEFAULT 0,
  free_sector_spending DECIMAL(50, 0) NOT NULL DEFAULT 0,
  fund_account_spending DECIMAL(50, 0) NOT NULL DEFAULT 0,
  sector_roots_spending DECIMAL(50, 0) NOT NULL DEFAULT 0,

  -- raw contract revision data
  raw_revision BYTEA NOT NULL
);

-- foreign key constraint index
CREATE INDEX contracts_host_id_idx ON contracts(host_id);

-- fetching contracts statistics
CREATE INDEX contracts_active_host_size_idx ON contracts(proof_height, host_id) INCLUDE (good, capacity, size, initial_allowance, remaining_allowance) WHERE state IN (0,1) AND renewed_to IS NULL;

 -- listing contracts
CREATE INDEX contracts_host_id_active_good_idx ON contracts(host_id) WHERE state IN (0,1) AND renewed_to IS NULL AND good;
CREATE INDEX contracts_host_id_active_bad_idx ON contracts(host_id) WHERE state IN (0,1) AND renewed_to IS NULL AND NOT good;
CREATE INDEX contracts_host_id_inactive_good_idx ON contracts (host_id) WHERE state IN (2,3,4) AND good;
CREATE INDEX contracts_host_id_inactive_bad_idx ON contracts (host_id) WHERE state IN (2,3,4) AND NOT good;

-- contracts for broadcasting
CREATE INDEX contracts_last_broadcast_attempt_active_idx ON contracts (last_broadcast_attempt ASC, contract_id) WHERE state IN (0,1) AND renewed_to IS NULL;

-- contract elements for broadcasting
CREATE INDEX contracts_expiration_height_contract_id_idx ON contracts (expiration_height, contract_id) WHERE state = 1 AND renewed_to IS NULL;

-- contracts for funding
CREATE INDEX contracts_host_id_remaining_allowance_active_idx ON contracts (host_id, remaining_allowance DESC, contract_id) WHERE state IN (0,1) AND renewed_to IS NULL AND good AND remaining_allowance > 0;

-- contracts for pruning
CREATE INDEX contracts_size_contract_id_idx ON contracts (host_id, size DESC, contract_id) INCLUDE(next_prune) WHERE state IN (0,1) AND renewed_to IS NULL AND good AND remaining_allowance > 0;

-- hosts for pruning
CREATE INDEX contracts_next_prune_host_id_idx ON contracts (next_prune, host_id) WHERE state IN (0,1) AND renewed_to IS NULL AND good;

-- rejecting contracts
CREATE INDEX contracts_formation_pending_idx ON contracts(formation) WHERE state = 0;

CREATE TABLE contract_sectors_map (
    id SERIAL PRIMARY KEY,
    contract_id BYTEA UNIQUE REFERENCES contracts(contract_id) NOT NULL
);
CREATE INDEX contract_sectors_map_contract_id_idx ON contract_sectors_map(contract_id);

CREATE TABLE contract_elements (
    id SERIAL PRIMARY KEY,
    contract_id BYTEA NOT NULL UNIQUE REFERENCES contracts(contract_id) ON DELETE CASCADE,
    contract BYTEA NOT NULL,
    leaf_index INTEGER NOT NULL,
    merkle_proof BYTEA NOT NULL
);

CREATE TABLE slabs (
    id BIGSERIAL PRIMARY KEY, -- internal db id

    pinned_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(), -- allow sorting by pinned time
    digest BYTEA UNIQUE NOT NULL CHECK(LENGTH(digest) = 32), -- unique identifier for the slab derived from sector roots

    encryption_key BYTEA NOT NULL,
    min_shards SMALLINT NOT NULL CHECK(min_shards > 0),
    version SMALLINT NOT NULL DEFAULT 0 CHECK(version >= 0), -- slab encoding version, folded into digest for version > 0

    consecutive_failed_repairs SMALLINT NOT NULL DEFAULT 0 CHECK (consecutive_failed_repairs >= 0),
    next_repair_attempt TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    -- slab_unrecoverable (slot 36): give-up state ported from upstream.
    -- NULL since = never marked; a timestamp = failing since; a non-NULL
    -- reason means the slab is below MinShards and is skipped by repair.
    unrecoverable_since TIMESTAMPTZ,
    unrecoverable_reason TEXT

);
CREATE INDEX slabs_pinned_at_idx ON slabs(pinned_at ASC);

CREATE TABLE objects (
    id BIGSERIAL PRIMARY KEY,
    object_key BYTEA NOT NULL CHECK(LENGTH(object_key) = 32),
    encrypted_data_key BYTEA UNIQUE NOT NULL CHECK(LENGTH(encrypted_data_key) = 72), -- user provided, data encryption key (xchacha20 nonce + key + tag)
    encrypted_meta_key BYTEA UNIQUE CHECK(LENGTH(encrypted_meta_key) = 72), -- user provided, metadata encryption key (xchacha20 nonce + key + tag)
    account_id INTEGER REFERENCES accounts(id) NOT NULL, -- account that owns object
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(), -- allow sorting by update time
    encrypted_metadata BYTEA, -- user provided, encrypted metadata
    data_signature BYTEA UNIQUE NOT NULL CHECK(LENGTH(data_signature) = 64), -- signature of blake2b(object_key || encrypted_data_key)
    meta_signature BYTEA UNIQUE NOT NULL CHECK(LENGTH(meta_signature) = 64) -- signature of blake2b(object ID || metadata key || encrypted_metadata)
);

-- object_key is unique per account
CREATE UNIQUE INDEX objects_account_id_object_key_idx ON objects(account_id, object_key);

CREATE TABLE object_slabs (
    object_id BIGINT REFERENCES objects(id) ON DELETE CASCADE,
    slab_digest BYTEA REFERENCES slabs(digest) ON DELETE RESTRICT, -- don't delete slabs that are still referenced by objects
    slab_index INTEGER NOT NULL, -- index within corresponding object to retrieve slabs in right order
    slab_offset INTEGER NOT NULL, -- offset within slab
    slab_length INTEGER NOT NULL, -- length of object data within slab
    PRIMARY KEY (object_id, slab_digest, slab_index)
);

-- foreign key constraint indices
-- CREATE INDEX object_slabs_object_id_idx ON object_slabs(object_id); -- covered by object_slabs_object_id_slab_index_idx
CREATE INDEX object_slabs_slab_digest_idx ON object_slabs(slab_digest);

-- speed up sorting by slab_index
CREATE INDEX object_slabs_object_id_slab_index_idx ON object_slabs(object_id, slab_index ASC);

CREATE TABLE object_events (
    object_key BYTEA NOT NULL CHECK(LENGTH(object_key) = 32), -- not a FK since deletions need to hang around
    account_id BIGINT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    was_deleted BOOLEAN NOT NULL, -- true if deleted, false otherwise
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT date_trunc('second', NOW()), -- last time the object was created/updated/deleted, truncated to second precision so a client cursor can express it exactly
    PRIMARY KEY (account_id, object_key)
);

-- fast sorting by update time and key
CREATE INDEX object_events_updated_at_object_key_idx ON object_events(updated_at ASC, object_key ASC);

-- probe by object_key alone since the PK leads with account_id
CREATE INDEX object_events_object_key_idx ON object_events(object_key);

CREATE TABLE sharing_keys (
    id BIGSERIAL PRIMARY KEY,
    account_id INTEGER NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    public_key BYTEA UNIQUE NOT NULL CHECK(LENGTH(public_key) = 32),
    nonce BYTEA UNIQUE NOT NULL CHECK(LENGTH(nonce) = 32), -- share_key = HKDF(app_key, nonce, "share key")
    use_description TEXT NOT NULL,
    expires_at TIMESTAMP WITH TIME ZONE, -- optional automatic expiration
    object_count BIGINT NOT NULL CHECK(object_count >= 0), -- number of attached objects, maintained by trigger
    size BIGINT NOT NULL CHECK(size >= 0), -- total logical size of attached objects (sum of object.Size()), maintained by trigger
    pinned_data BIGINT NOT NULL CHECK(pinned_data >= 0), -- total data size of attached objects before redundancy, maintained by trigger
    pinned_size BIGINT NOT NULL CHECK(pinned_size >= 0), -- total size of attached objects including redundancy, maintained by trigger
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
    size BIGINT NOT NULL, -- logical size of the object (object.Size()), captured at attach time for trigger
    pinned_data BIGINT NOT NULL, -- data size of the object before redundancy, captured at attach time for trigger
    pinned_size BIGINT NOT NULL, -- size of the object including redundancy, captured at attach time for trigger
    PRIMARY KEY (object_id, sharing_key_id)
);
CREATE INDEX shared_objects_sharing_key_id_idx ON shared_objects(sharing_key_id);

-- maintain sharing_keys.{object_count, pinned_data, pinned_size} as objects are
-- attached and detached.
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

CREATE TABLE account_slabs (
    account_id INTEGER REFERENCES accounts(id) NOT NULL, -- account that owns slab
    slab_id BIGSERIAL REFERENCES slabs(id) NOT NULL,
    PRIMARY KEY (account_id, slab_id)
);

-- speed up query used when unpinning slabs
CREATE INDEX account_slabs_slab_id_idx ON account_slabs(slab_id);

CREATE TABLE slab_deletion_queue (
    id BIGSERIAL PRIMARY KEY,
    slab_id BIGINT NOT NULL
);

CREATE TABLE sectors (
    id BIGSERIAL PRIMARY KEY,
    sector_root BYTEA UNIQUE NOT NULL,

    -- uploading
    -- NOTE: contract_sectors_map_id should always be NULL when host_id is NULL
    host_id INTEGER REFERENCES hosts(id), -- host that stores sector
    contract_sectors_map_id INTEGER REFERENCES contract_sectors_map(id) DEFAULT NULL CHECK((host_id IS NULL AND contract_sectors_map_id IS NULL) OR host_id IS NOT NULL), -- null if not pinned
    uploaded_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(), -- allow sorting by upload time

    -- data integrity
    next_integrity_check TIMESTAMP WITH TIME ZONE NOT NULL,
    consecutive_failed_checks SMALLINT NOT NULL DEFAULT 0,

    -- statistics
    num_migrated INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE stats (
    stat_name TEXT PRIMARY KEY NOT NULL,
    stat_value BIGINT NOT NULL DEFAULT 0 CHECK (stat_value >= 0)
);

CREATE TABLE stats_deltas (
    id BIGSERIAL PRIMARY KEY,
    stat_name TEXT NOT NULL REFERENCES stats(stat_name),
    stat_delta BIGINT NOT NULL
);

-- speed up summing pending stats deltas for a particular stat
CREATE INDEX stats_deltas_stat_name_idx ON stats_deltas(stat_name);

-- quick lookup of sectors that failed the integrity checks too many times
CREATE INDEX sectors_consecutive_failed_checks_idx ON sectors(host_id, consecutive_failed_checks) WHERE consecutive_failed_checks > 0;

-- quick lookup of sectors to pin prioritized by upload time
CREATE INDEX sectors_contract_sectors_map_id_uploaded_at_idx ON sectors(contract_sectors_map_id, uploaded_at ASC);

-- speed up lookup of unpinned sectors
CREATE INDEX sectors_host_id_uploaded_at_idx ON sectors(host_id, uploaded_at ASC) WHERE contract_sectors_map_id IS NULL;

-- speed up prunable roots check
CREATE INDEX sectors_contract_sectors_map_id_sector_root_idx ON sectors(contract_sectors_map_id, sector_root);

-- foreign key constraint keys
CREATE INDEX sectors_host_id_idx ON sectors(host_id);

-- speeds up the bad contract scan in the unhealthy slabs query
CREATE INDEX sectors_contract_sectors_map_id_id_idx ON sectors(contract_sectors_map_id, id);

-- speed up integrity check query
CREATE INDEX sectors_host_id_next_integrity_check_idx ON sectors(host_id, next_integrity_check ASC);

-- speed up hosts for pinning query
CREATE INDEX sectors_host_id_null_contract_map_idx ON sectors(host_id) WHERE contract_sectors_map_id IS NULL;

-- speed up querying sectors of a host by root
CREATE INDEX sectors_host_id_sector_root_idx ON sectors(host_id, sector_root);

-- for pruning unpinned sectors
CREATE INDEX sectors_uploaded_at_unpinned_idx ON sectors(uploaded_at) WHERE host_id IS NOT NULL AND contract_sectors_map_id IS NULL;

-- speeds up finding sectors that lost their host for the unhealthy slabs query
CREATE INDEX sectors_lost_idx ON sectors(id) WHERE host_id IS NULL;

CREATE TABLE slab_sectors (
    slab_id BIGINT REFERENCES slabs(id) ON DELETE CASCADE,
    sector_id BIGINT REFERENCES sectors(id) ON DELETE CASCADE,
    slab_index SMALLINT NOT NULL, -- index within corresponding slab to retrieve sectors in right order
    PRIMARY KEY (slab_id, sector_id)
);

-- speed up fetching sectors for slab ordered by their position within the slab
CREATE UNIQUE INDEX slab_sectors_slab_id_slab_index_idx ON slab_sectors(slab_id, slab_index ASC);

-- speeds up finding sectors for deletion when unpinning slabs
CREATE UNIQUE INDEX slab_sectors_sector_id_slab_id_idx ON slab_sectors(sector_id, slab_id);

-- TESSERA FORK (2026-11-03) -- Money-10 stage 5: cumulative hastings deposited
-- into each account's ephemeral account on each host by the funding loop. The
-- moneyd download meter reads it to separate refills from spending.
CREATE TABLE account_host_deposits (
    account_id INTEGER NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    host_id INTEGER NOT NULL REFERENCES hosts(id) ON DELETE CASCADE,
    deposited_hastings NUMERIC NOT NULL DEFAULT 0 CHECK (deposited_hastings >= 0),
    deposits BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    PRIMARY KEY (account_id, host_id)
);

-- TESSERA FORK (2026-11-09) -- Sonnet packet "per-account fundable hosts
-- (geo funding)". Seeded candidate hosts for an account (closest live
-- offer_n at first real deposit); UNION'd at query time in
-- persist/postgres/funding.go with holding hosts (always derived from
-- account_slabs -> slab_sectors -> sectors, never stored here). Written by
-- an external seeder via the admin API (/account/:accountkey/fundable-hosts)
-- -- indexd itself never computes the seed.
CREATE TABLE account_fundable_hosts (
    account_id INTEGER NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    host_id INTEGER NOT NULL REFERENCES hosts(id) ON DELETE CASCADE,
    added_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    source TEXT NOT NULL DEFAULT 'seed',
    PRIMARY KEY (account_id, host_id)
);
CREATE INDEX account_fundable_hosts_added_at_idx ON account_fundable_hosts (account_id, added_at);

-- TESSERA FORK (2026-11-22) -- Sonnet packet "funding membership push
-- (Stage 1)". Maintained replacement for the funding planner's live UNION
-- scan against account_slabs -> slab_sectors -> sectors (see
-- fundableAccountIDsForHost in persist/postgres/funding.go). Kept current
-- by a narrow delta queue the pin/unpin/migration paths write to -- see
-- funding_membership_deltas below and persist/postgres/funding_membership.go.
CREATE TABLE funding_membership (
    account_id BIGINT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    host_id BIGINT NOT NULL REFERENCES hosts(id) ON DELETE CASCADE,
    sector_count BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    PRIMARY KEY (account_id, host_id)
);
CREATE INDEX funding_membership_host_id_idx ON funding_membership(host_id);

-- Narrow queue so neither side of the membership update ever waits on the
-- other: the pin/unpin/migration-away transaction enqueues a small delta row
-- here and commits without waiting for it to be applied; the funding side
-- (FlushFundingMembershipDelta) never joins or locks pin tables.
-- Deliberately has no foreign keys -- must stay cheap to insert from inside
-- a pin transaction and must never block on a concurrent account/host
-- delete.
CREATE TABLE funding_membership_deltas (
    id BIGSERIAL PRIMARY KEY,
    account_id BIGINT NOT NULL,
    host_id BIGINT NOT NULL,
    membership_delta BIGINT NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

-- TODOs item 1b (2026-12-01): fundingd publishes the per-host active
-- account/pool count here so indexd can size contract allowances from it.
-- The upgrade path is the host_fund_targets migration in
-- persist/postgres/migrations.go.
-- initNewDatabase applies this file and then sets db_version to the migrated
-- target, so a table that exists only in migrations is missing from every
-- fresh database (tests, new installs) and the migration never runs for them.
-- Keep exactly one copy of this table.
CREATE TABLE host_fund_targets (
    host_id      BIGINT PRIMARY KEY REFERENCES hosts(id) ON DELETE CASCADE,
    active_count BIGINT NOT NULL,
    computed_at  TIMESTAMPTZ NOT NULL
);

-- Names of migrations that have actually run, starting at the append_ready
-- slot. A database version alone cannot tell one migration from another
-- that occupied the same number. NewStore refuses to start when a recorded
-- name does not match. Slot 30 is append_ready (PR #103). Slot 31 is the
-- funding controller.
CREATE TABLE schema_migrations (
    version INTEGER PRIMARY KEY,
    name TEXT NOT NULL UNIQUE
);
-- Versions and names must match migrationSlots. TestMigrationSlots fails
-- when either insert drifts.
INSERT INTO schema_migrations (version, name) VALUES (30, 'append_ready');
INSERT INTO schema_migrations (version, name) VALUES (31, 'funding_controller');
INSERT INTO schema_migrations (version, name) VALUES (32, 'funding_controller_step_pct');
INSERT INTO schema_migrations (version, name) VALUES (33, 'egress_rank');
INSERT INTO schema_migrations (version, name) VALUES (34, 'funding_controller_ratio_band');
INSERT INTO schema_migrations (version, name) VALUES (35, 'ingress_rank');
INSERT INTO schema_migrations (version, name) VALUES (36, 'slab_unrecoverable');
INSERT INTO schema_migrations (version, name) VALUES (37, 'host_block_events');
INSERT INTO schema_migrations (version, name) VALUES (38, 'funding_controller_per_host');

-- One row per fundingcontrol invocation: the inputs, the decision, and
-- whether global_settings was written. applied is false for a dry-run,
-- a disarmed run, and a rejected report. The partial unique index makes
-- a second apply of the same report fail instead of stepping twice.
CREATE TABLE funding_controller_events (
    id BIGSERIAL PRIMARY KEY,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    report_sha256 TEXT NOT NULL,
    report_finished_at TIMESTAMPTZ,
    peak_refusals INTEGER,
    old_target_usd NUMERIC,
    new_target_usd NUMERIC,
    direction TEXT NOT NULL,
    armed BOOLEAN NOT NULL,
    dry_run BOOLEAN NOT NULL,
    applied BOOLEAN NOT NULL,
    accepted BOOLEAN NOT NULL,
    reason TEXT NOT NULL,
    actor TEXT NOT NULL DEFAULT 'fundingcontrol'
);
CREATE UNIQUE INDEX funding_controller_events_accepted_report_idx
    ON funding_controller_events (report_sha256)
    WHERE accepted;
