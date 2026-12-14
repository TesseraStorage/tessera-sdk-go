package testutils

import (
	"context"
	"fmt"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"go.sia.tech/core/consensus"
	proto "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/coreutils/testutil"
	"go.sia.tech/indexd/accounts"
	"go.sia.tech/indexd/contracts"
	"go.uber.org/zap"
)

type (
	clusterCfg struct {
		network     *consensus.Network
		genesis     types.Block
		indexerOpts []IndexerOpt
		logger      *zap.Logger
		hosts       int
	}

	// ClusterOpt is a functional option for configuring a cluster for testing
	ClusterOpt func(*clusterCfg)
)

// Cluster is a test cluster that contains an indexer, hosts and other helper
// types as needed for integration testing.
type Cluster struct {
	ConsensusNode *ConsensusNode
	Hosts         []*Host
	Indexer       *Indexer

	log *zap.Logger
}

var (
	defaultClusterCfg = func(fn func() (*consensus.Network, types.Block)) clusterCfg {
		n, g := fn()
		return clusterCfg{
			network: n,
			genesis: g,
			logger:  zap.NewNop(),
			hosts:   5,
		}
	}

	// deferredConnectKeySeq makes the connect keys used by AddAccountDeferred
	// unique. Each test gets a fresh database, so a process-wide monotonic
	// value is unique per DB.
	deferredConnectKeySeq atomic.Int64
)

// WithLogger allows for attaching a custom logger to the cluster for debugging
// if necessary
func WithLogger(logger *zap.Logger) ClusterOpt {
	return func(cfg *clusterCfg) {
		cfg.logger = logger
	}
}

// WithHosts allows for overriding the default number of hosts in the cluster
func WithHosts(n int) ClusterOpt {
	return func(cfg *clusterCfg) {
		cfg.hosts = n
	}
}

// WithIndexer allows for passing options to the indexer when creating the
// cluster. This is useful for configuring slab options, logger, etc.
func WithIndexer(opts ...IndexerOpt) ClusterOpt {
	return func(cfg *clusterCfg) {
		cfg.indexerOpts = opts
	}
}

// NewCluster creates a cluster for testing. A cluster contains an indexer and
// multiple hosts.
func NewCluster(t testing.TB, opts ...ClusterOpt) *Cluster {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	cfg := defaultClusterCfg(testutil.V2Network)
	for _, opt := range opts {
		opt(&cfg)
	}

	// create indexer and mine until after V2 allowheight
	c := NewConsensusNode(t, cfg.logger)
	indexer := NewIndexer(t, c, cfg.logger.Named("indexer"), cfg.indexerOpts...)
	c.MineBlocks(t, indexer.WalletAddr(), 50)

	// create cluster
	cluster := &Cluster{
		ConsensusNode: c,

		Indexer: indexer,
		log:     cfg.logger,
	}

	// add hosts
	hosts := cluster.NewHosts(t, cfg.hosts)
	cluster.AddHosts(ctx, t, hosts...)
	cluster.FundHosts(ctx, t, hosts...)
	cluster.AnnounceHosts(ctx, t, hosts...)

	// TODO: implement as needed
	// - add volumes to hosts
	// - wait for contracts

	return cluster
}

// AddAccount adds a new account to the indexer and returns the private key.
func (c *Cluster) AddAccount(t testing.TB) types.PrivateKey {
	sk := types.GeneratePrivateKey()
	c.Indexer.Store().AddTestAccount(t, sk.PublicKey())
	return sk
}

// AddAccountDeferred registers a new account with the given USD funding budget
// and returns its private key. Unlike AddAccount / Indexer.AddTestAccount it
// does not trigger a funding pass, so the budget is set before the account is
// ever considered for funding and the caller controls when funding happens.
// The account gets its own connect key so it does not share a balance pool
// with other test accounts.
func (c *Cluster) AddAccountDeferred(t testing.TB, budgetUSD float64) types.PrivateKey {
	t.Helper()

	// make sure the standard testing quota exists before attaching a new
	// connect key to it
	var exists bool
	if err := c.Indexer.store.QueryRow(t.Context(), `SELECT EXISTS (SELECT 1 FROM quotas WHERE name = $1)`, TestQuotaName).Scan(&exists); err != nil {
		t.Fatal(err)
	} else if !exists {
		fundTarget := TestQuotaFundTargetBytes
		if err := c.Indexer.store.PutQuota(TestQuotaName, accounts.PutQuotaRequest{
			Description:     "Testing quota",
			MaxPinnedData:   uint64(1e12),
			TotalUses:       10000,
			FundTargetBytes: &fundTarget,
		}); err != nil {
			t.Fatal(err)
		}
	}

	connectKey := fmt.Sprintf("deferred-%d", deferredConnectKeySeq.Add(1))
	if _, err := c.Indexer.store.AddAppConnectKey(accounts.AppConnectKeyRequest{
		Key:   connectKey,
		Quota: TestQuotaName,
	}); err != nil {
		t.Fatal(err)
	}

	sk := types.GeneratePrivateKey()
	pk := sk.PublicKey()
	// insert the account with its budget in a single statement so the funding
	// loop can never observe the account before its budget is set (a pass that
	// fetched the candidate as legacy would credit the pool without recording
	// spend). max_pinned_data matches the package default in addAccount.
	res, err := c.Indexer.store.Exec(t.Context(), `
		INSERT INTO accounts (public_key, connect_key_id, max_pinned_data, funding_budget_usd)
		SELECT $1, ack.id, $2, $3
		FROM app_connect_keys ack
		WHERE ack.app_key = $4`, pk[:], int64(math.MaxInt64), budgetUSD, connectKey)
	if err != nil {
		t.Fatal(err)
	} else if res.RowsAffected() != 1 {
		t.Fatalf("expected one deferred account to be registered, got %d rows", res.RowsAffected())
	}
	return sk
}

// PoolKey returns the public key of the balance pool belonging to the given
// account's connect key. All accounts under one connect key share a single
// pool on pool-capable hosts.
func (c *Cluster) PoolKey(t testing.TB, account types.PublicKey) types.PublicKey {
	t.Helper()

	var poolKey []byte
	if err := c.Indexer.store.QueryRow(t.Context(), `
		SELECT p.pool_key
		FROM pools p
		INNER JOIN accounts a ON a.connect_key_id = p.connect_key_id
		WHERE a.public_key = $1`, account[:]).Scan(&poolKey); err != nil {
		t.Fatal(err)
	} else if len(poolKey) != 64 {
		t.Fatalf("expected a 64-byte pool key, got %d bytes", len(poolKey))
	}
	// pool_key is the 64-byte ed25519 private key; the pool account is its
	// public half
	return types.PublicKey(poolKey[32:])
}

// AddHosts adds the given hosts to the cluster.
func (c *Cluster) AddHosts(ctx context.Context, t testing.TB, hosts ...*Host) {
	t.Helper()

	for _, h := range hosts {
		err := h.Connect(ctx, c.Indexer.syncer.Addr())
		if err != nil {
			t.Fatal(err)
		}
		c.Hosts = append(c.Hosts, h)
	}
}

// AnnounceHosts announces the hosts and blocks until they are indexed.
func (c *Cluster) AnnounceHosts(ctx context.Context, t testing.TB, hosts ...*Host) {
	t.Helper()

	start := time.Now().Round(time.Second)
	announced := make(map[types.PublicKey]struct{})
	for _, h := range hosts {
		if err := h.Announce(); err != nil {
			t.Fatal(err)
		}
		announced[h.PublicKey()] = struct{}{}
	}

	c.ConsensusNode.MineBlocks(t, types.VoidAddress, 1) // mine attestations
	knownHosts, err := c.Indexer.store.Hosts(0, math.MaxInt)
	if err != nil {
		t.Fatal(err)
	}
	var n int
	for _, h := range knownHosts {
		if _, ok := announced[h.PublicKey]; !ok || h.LastAnnouncement.Before(start) {
			continue
		}
		n++
	}
	if n != len(announced) {
		t.Fatalf("expected %d hosts to be announced, got %d", len(announced), n)
	}
}

// FundHosts funds the hosts with multiple blocks, then waits for the funds to mature.
func (c *Cluster) FundHosts(ctx context.Context, t testing.TB, hosts ...*Host) {
	t.Helper()

	for _, h := range hosts {
		c.ConsensusNode.MineBlocks(t, h.w.Address(), 5)
	}
	c.ConsensusNode.MineBlocks(t, types.Address{}, c.ConsensusNode.network.MaturityDelay)

	for _, h := range hosts {
		if res, err := h.w.Balance(); err != nil {
			t.Fatal(err)
		} else if res.Confirmed.IsZero() {
			t.Fatal("host not funded")
		}
	}
}

// NewHosts creates n new hosts using the cluster's network and genesis block.
func (c *Cluster) NewHosts(t testing.TB, n int) []*Host {
	t.Helper()
	cn := c.ConsensusNode

	var hosts []*Host
	for range n {
		pk := types.GeneratePrivateKey()
		hosts = append(hosts, cn.NewHost(t, pk, c.log.Named("host-"+pk.PublicKey().String())))
	}
	return hosts
}

// WaitForAccountFunding waits until the given account's pool is funded and
// attached on every host in the cluster.
func (c *Cluster) WaitForAccountFunding(t *testing.T, pk proto.Account) {
	t.Helper()

	// Seed this account's fundable-host set against every host in the
	// cluster before waiting on funding -- this is the exact in-process
	// call production's own funding path (cmd/wrvm, the admin API) makes
	// via AccountManager.AddFundableHosts, not a test-only reimplementation.
	// Additive/idempotent (ON CONFLICT DO NOTHING), safe to call every time.
	hostKeys := make([]types.PublicKey, len(c.Hosts))
	for i, h := range c.Hosts {
		hostKeys[i] = h.PublicKey()
	}
	if err := c.Indexer.Accounts().AddFundableHosts(t.Context(), types.PublicKey(pk), hostKeys, "testutils-seed"); err != nil {
		t.Fatal("failed to seed fundable hosts:", err)
	}

	// NOTE (item 1a, 2026-12-01): Indexd no longer runs its own
	// account-funding scheduler -- fundingd owns that in production, and
	// isn't part of this test cluster. Force repeated funding passes
	// directly through the same shared entrypoint fundingd calls, instead
	// of waiting on a background loop that no longer exists here. A
	// single pass can legitimately leave some (account, host) pairs
	// unattached (e.g. a host whose contract only just formed, or a
	// transient per-host dial error) -- re-run the pass alongside the
	// poll, same as the old ticker-driven loop would have on its next
	// tick, rather than failing on one incomplete pass.
	for _, h := range c.Hosts {
		hk := h.PublicKey()
		var funded bool
		for range 100 {
			// A host may be funded via either path depending on this
			// cluster's WithPoolFundingDisabled setting: real per-account
			// deposits (AccountFunded, production's normal path) or the
			// deprecated pool mechanism (PoolAttached, only still live for
			// a test that explicitly re-enables pool funding, e.g.
			// TestHostileSDKBudget). Either is "funded" from this helper's
			// point of view -- it does not know or care which path the
			// caller's cluster is configured for.
			accountOK, err := c.Indexer.Store().AccountFunded(t.Context(), types.PublicKey(pk), hk)
			if err != nil {
				t.Fatal("failed to check account funding:", err)
			}
			poolOK, err := c.Indexer.Store().PoolAttached(t.Context(), types.PublicKey(pk), hk)
			if err != nil {
				t.Fatal("failed to check pool attachment:", err)
			}
			if accountOK || poolOK {
				funded = true
				break
			}

			if err := c.Indexer.Contracts().PerformAccountFunding(t.Context(), c.log.Named("funding")); err != nil {
				t.Fatal("failed to perform account funding:", err)
			}

			time.Sleep(100 * time.Millisecond)
		}
		if !funded {
			t.Fatalf("account not funded on host %v", h.PublicKey())
		}
	}
}

// WaitForContracts waits until all contracts are formed
func (c *Cluster) WaitForContracts(t *testing.T) {
	t.Helper()

	start := time.Now()

	// fetch maintenance settings
	cm := c.Indexer.Contracts()
	ms, err := cm.MaintenanceSettings(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	// calculate how many are required
	numHosts := len(c.Hosts)
	numWanted := ms.WantedContracts
	numRequired := min(numHosts, int(numWanted))

	// wait until contracts get formed
	for {
		contracts, err := cm.Contracts(t.Context(), 0, math.MaxInt, contracts.WithGood(true), contracts.WithRevisable(true))
		if err != nil {
			t.Fatal(err)
		}

		unique := make(map[types.PublicKey]struct{})
		for _, c := range contracts {
			unique[c.HostKey] = struct{}{}
		}

		if len(unique) >= numRequired {
			// mine a block to confirm all pending contracts
			c.ConsensusNode.MineBlocks(t, types.VoidAddress, 1)
			time.Sleep(time.Second) // wait for indexing
			return
		}

		time.Sleep(200 * time.Millisecond)
		if time.Since(start) > time.Minute {
			t.Fatalf("timed out waiting for contracts to form: formed %d/%d", len(unique), numRequired)
		}
	}
}
