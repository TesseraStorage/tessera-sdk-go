package testutils

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"go.sia.tech/core/types"
	"go.sia.tech/coreutils/chain"
	rhp "go.sia.tech/coreutils/rhp/v4"
	"go.sia.tech/coreutils/wallet"
	"go.sia.tech/indexd/accounts"
	"go.sia.tech/indexd/alerts"
	"go.sia.tech/indexd/api/admin"
	"go.sia.tech/indexd/api/app"
	client "go.sia.tech/indexd/client/v2"
	"go.sia.tech/indexd/contracts"
	"go.sia.tech/indexd/geoip"
	"go.sia.tech/indexd/hosts"
	"go.sia.tech/indexd/pins"
	"go.sia.tech/indexd/sharing"
	"go.sia.tech/indexd/slabs"
	"go.sia.tech/indexd/stats"
	"go.sia.tech/indexd/subscriber"
	"go.sia.tech/jape"
	"go.uber.org/zap"
	"lukechampine.com/frand"
)

const (
	// DefaultHostname is the default hostname used for the application API.
	DefaultHostname = "indexer.sia.tech"
)

// clusterSCUSDRate is the SC price in USD that the test cluster reports.
// See the WithSCUSDRate comment in defaultIndexerCfg for why it is 0.001.
const clusterSCUSDRate = 0.001

// ClusterSCUSDRate returns the SC/USD rate installed on every test cluster
// unless a test overrides it with WithSCUSDRate.
func ClusterSCUSDRate() float64 { return clusterSCUSDRate }

var (
	// MaintenanceSettings are the default maintenance settings used in testing.
	MaintenanceSettings = contracts.MaintenanceSettings{
		Enabled:         true,
		Period:          144,
		RenewWindow:     72,
		WantedContracts: 30,
	}
)

type (

	// Indexer is a test utility combining an indexer, an http client for the
	// indexer and useful helpers for testing.
	Indexer struct {
		AdminURL      string
		AdminPassword string
		AppURL        string

		walletKey types.PrivateKey

		Admin *admin.Client
		App   *app.Client

		cm        *chain.Manager
		client    *client.Client
		signer    rhp.FormContractSigner
		accounts  *accounts.AccountManager
		contracts *contracts.ContractManager
		hosts     *hosts.HostManager
		slabMgr   *slabs.SlabManager
		alerter   *alerts.Manager
		store     TestStore
		syncer    *Syncer
		wallet    *wallet.SingleAddressWallet
	}

	// IndexerOpt is a functional option for configuring an indexer for testing
	IndexerOpt func(*indexerCfg)

	indexerCfg struct {
		advertiseURL        string
		maintenanceSettings contracts.MaintenanceSettings
		slabOpts            []slabs.Option
		contractOpts        []contracts.ContractManagerOpt
		adminOpts           []admin.Option
	}
)

func defaultIndexerCfg(log *zap.Logger) *indexerCfg {
	return &indexerCfg{
		maintenanceSettings: MaintenanceSettings,
		contractOpts: []contracts.ContractManagerOpt{
			contracts.WithLogger(log.Named("contracts")),
			contracts.WithMaintenanceFrequency(100 * time.Millisecond),
			contracts.WithMinHostDistance(0), // disable location checks in tests
			contracts.WithSyncPollInterval(500 * time.Millisecond),
			contracts.WithSectorRootsBatchSize(5),     // small batch size for testing
			contracts.WithMaxAccountFundingBackoff(0), // retry immediately
			// Match production (cmd/indexd/run.go, cmd/fundingd/main.go): pool
			// funding is permanently off, Tessera clients are all per_action.
			// A test that specifically exercises the deprecated pool-funding
			// path (e.g. TestHostileSDKBudget) overrides this back to false via
			// its own WithContractOptions -- later options win (see below).
			contracts.WithPoolFundingDisabled(true),
			contracts.WithPruneIntervalSuccess(500 * time.Millisecond),
			// Customer-account funding prices a flat per-host USD prefund
			// (perHostPrefundUSD) into SC with this rate. 0.5 USD/SC
			// turned today's $0.001145/host into 0.00229 SC. A full-sector
			// read at TestHostPrices (500 SC/TB egress) costs ~0.002097 SC,
			// so one read fits and a second does not. TestHostClientParallel
			// issues five concurrent full-sector reads per host and fails
			// every time with "failed to debit account: not enough funds
			// (5)". FundAccounts tops an account up to that target, so
			// retrying the pass cannot grow the balance past one read.
			//
			// 0.001 USD/SC yields ~1.145 SC per host: hundreds of full-sector
			// reads, and still under the 10 SC minimum contract allowance, so
			// the deposit fits in the contract maintenance already formed.
			// A test that covers rate unavailability passes its own
			// WithSCUSDRate and overrides this (later options win).
			contracts.WithSCUSDRate(func() (float64, bool) { return clusterSCUSDRate, true }),
		},
		slabOpts: []slabs.Option{
			slabs.WithLogger(log.Named("slabs")),
			slabs.WithHealthCheckInterval(500 * time.Millisecond),
			slabs.WithMinHostDistance(0), // disable location checks in tests
		},
	}
}

// WithAdvertiseURL sets the advertise URL for the indexer.
func WithAdvertiseURL(url string) IndexerOpt {
	return func(cfg *indexerCfg) {
		cfg.advertiseURL = url
	}
}

// WithMaintenanceSettings allows for passing maintenance settings to the indexer
func WithMaintenanceSettings(ms contracts.MaintenanceSettings) IndexerOpt {
	return func(cfg *indexerCfg) {
		cfg.maintenanceSettings = ms
	}
}

// WithContractOptions allows for passing contract options to the indexer
func WithContractOptions(opts ...contracts.ContractManagerOpt) IndexerOpt {
	return func(cfg *indexerCfg) {
		cfg.contractOpts = append(cfg.contractOpts, opts...)
	}
}

// WithSlabOptions allows for passing slab options to the indexer
func WithSlabOptions(opts ...slabs.Option) IndexerOpt {
	return func(cfg *indexerCfg) {
		cfg.slabOpts = append(cfg.slabOpts, opts...)
	}
}

// WithAdminOptions allows for passing admin API options to the indexer
// (Sonnet packet "indexd-repair-extraction", 2026-11-20 -- added so a test
// can arm admin.WithRepairRecorder and prove a RemoteMigrator's reported
// repair events reach it).
func WithAdminOptions(opts ...admin.Option) IndexerOpt {
	return func(cfg *indexerCfg) {
		cfg.adminOpts = append(cfg.adminOpts, opts...)
	}
}

// Accounts returns the account manager for the indexer.
func (i *Indexer) Accounts() *accounts.AccountManager {
	return i.accounts
}

// Contracts returns the contract manager for the indexer.
func (i *Indexer) Contracts() *contracts.ContractManager {
	return i.contracts
}

// Hosts returns the host manager for the indexer.
func (i *Indexer) Hosts() *hosts.HostManager {
	return i.hosts
}

// NewIndexer creates a new indexer for testing that is automatically closed up
// after the test is finished.
func NewIndexer(t testing.TB, c *ConsensusNode, log *zap.Logger, opts ...IndexerOpt) *Indexer {
	cfg := defaultIndexerCfg(log)
	for _, opt := range opts {
		opt(cfg)
	}

	// prepare store
	store := NewDB(t, cfg.maintenanceSettings, log)

	s := NewSyncer(t, c.genesis.ID(), c.cm)

	walletKey := types.GeneratePrivateKey()
	wm := NewWallet(t, c, walletKey)

	locator, err := geoip.NewMaxMindLocator(moduleRootDir(), log.Named("geoip"))
	if err != nil {
		t.Fatal(err)
	}
	syncer := NewSyncer(t, c.genesis.ID(), c.cm)

	client := client.New(client.NewProvider(hosts.NewHostStore(store)), log.Named("client"))

	alerter := alerts.NewManager()

	hm, err := hosts.NewManager(syncer, locator, client, store, alerter, hosts.WithLogger(log.Named("hosts")), hosts.WithScanFrequency(200*time.Millisecond), hosts.WithScanInterval(time.Second), hosts.WithScanner(insecureScanner{}))
	if err != nil {
		t.Fatalf("failed to create host manager: %v", err)
	}

	signer := contracts.NewFormContractSigner(wm, walletKey)
	am, err := accounts.NewManager(store, accounts.WithPruneAccountsInterval(100*time.Millisecond), accounts.WithLogger(log.Named("accounts")))
	if err != nil {
		t.Fatalf("failed to create accounts manager: %v", err)
	}

	rev := contracts.NewRevisionManager(client, c.cm, store, 1, log.Named("revision"))
	cl := contracts.NewContractLocker()
	f := contracts.NewFunder(client, cl, rev, signer, c.cm, hm, log.Named("funder"))
	contracts, err := contracts.NewManager(walletKey, am, f, c.cm, store, client, signer, rev, cl, hm, s, wm, cfg.contractOpts...)
	if err != nil {
		t.Fatalf("failed to create contract manager: %v", err)
	}

	slabOpts := append([]slabs.Option{slabs.WithPruneDeletedSlabsInterval(100 * time.Millisecond)}, cfg.slabOpts...)
	migrationKey, integrityKey := slabs.DeriveAccountKeys(walletKey)
	slabs, err := slabs.NewManager(am, contracts, hm, store, client, alerter, migrationKey, integrityKey, slabOpts...)
	if err != nil {
		t.Fatalf("failed to create slab manager: %v", err)
	}

	sharing, err := sharing.NewManager(store, sharing.WithLogger(log.Named("sharing")))
	if err != nil {
		t.Fatalf("failed to create sharing manager: %v", err)
	}

	subscriber, err := subscriber.New(c.cm, hm, contracts, wm, store, subscriber.WithLogger(log.Named("subscriber")))
	if err != nil {
		t.Fatalf("failed to create subscriber: %v", err)
	}

	sm, err := stats.NewManager(store, stats.WithLogger(log.Named("stats")))
	if err != nil {
		t.Fatalf("failed to create stats manager: %v", err)
	}

	explorer := NewExplorer()
	pm, err := pins.NewManager(explorer, hm, store)
	if err != nil {
		t.Fatalf("failed to create pin manager: %v", err)
	}

	// sync subscriber
	syncFn := func() {
		t.Helper()
		if err := subscriber.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	c.addSyncFn(syncFn)

	adminAPIOpts := []admin.Option{
		admin.WithDebug(),
		admin.WithLogger(log.Named("api.admin")),
		admin.WithExplorer(explorer),
	}
	adminAPIOpts = append(adminAPIOpts, cfg.adminOpts...)

	password := hex.EncodeToString(frand.Bytes(16))
	adminAPI := http.Server{
		Handler: jape.BasicAuth(password)(admin.NewAPI(c.cm, am, contracts, hm, pm, slabs, subscriber, syncer, wm, alerter, adminAPIOpts...)),
	}

	adminListener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to start admin API listener: %v", err)
	}
	adminAPIAddr := fmt.Sprintf("http://%s", adminListener.Addr().String())

	go func() {
		if err := adminAPI.Serve(adminListener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("failed to serve admin API", zap.Error(err))
		}
	}()

	appAPIOpts := []app.Option{
		app.WithLogger(log.Named("api.application")),
	}

	appListener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen on application address: %v", err)
	}
	appAPIAddr := fmt.Sprintf("http://%s", appListener.Addr().String())
	if cfg.advertiseURL == "" {
		cfg.advertiseURL = appAPIAddr
	}
	appHandler, err := app.NewAPI(cfg.advertiseURL, hm, am, contracts, slabs, sharing, appAPIOpts...)
	if err != nil {
		t.Fatalf("failed to create application API: %v", err)
	}

	appAPI := http.Server{
		Handler: appHandler,
	}

	go func() {
		if err := appAPI.Serve(appListener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("failed to serve application API", zap.Error(err))
		}
	}()

	t.Cleanup(func() {
		if err := shutdownWithTimeout(appAPI.Shutdown); err != nil {
			t.Errorf("failed to shutdown application API: %v", err)
		}
		if err := shutdownWithTimeout(adminAPI.Shutdown); err != nil {
			t.Errorf("failed to shutdown admin API: %v", err)
		}
		if err := closeWithTimeout(syncer.Close); err != nil {
			t.Errorf("failed to close syncer: %v", err)
		}
		if err := closeWithTimeout(wm.Close); err != nil {
			t.Errorf("failed to close wallet: %v", err)
		}
		if err := closeWithTimeout(hm.Close); err != nil {
			t.Errorf("failed to close host manager: %v", err)
		}
		if err := closeWithTimeout(contracts.Close); err != nil {
			t.Errorf("failed to close contract manager: %v", err)
		}
		if err := closeWithTimeout(client.Close); err != nil {
			t.Errorf("failed to close client: %v", err)
		}
		if err := closeWithTimeout(am.Close); err != nil {
			t.Errorf("failed to close account manager: %v", err)
		}
		if err := closeWithTimeout(slabs.Close); err != nil {
			t.Errorf("failed to close slab manager: %v", err)
		}
		if err := closeWithTimeout(sharing.Close); err != nil {
			t.Errorf("failed to close sharing manager: %v", err)
		}
		if err := closeWithTimeout(subscriber.Close); err != nil {
			t.Errorf("failed to close subscriber: %v", err)
		}
		if err := closeWithTimeout(pm.Close); err != nil {
			t.Errorf("failed to close pin manager: %v", err)
		}
		if err := closeWithTimeout(sm.Close); err != nil {
			t.Errorf("failed to close stats manager: %v", err)
		}
		if err := closeWithTimeout(store.Close); err != nil {
			t.Errorf("failed to close store: %v", err)
		}
		time.Sleep(time.Second) // pgx does not properly clean up its background goroutines triggering goleak
	})

	return &Indexer{
		AdminURL:      adminAPIAddr,
		AdminPassword: password,
		AppURL:        appAPIAddr,

		walletKey: walletKey,

		Admin: admin.NewClient(adminAPIAddr, password),
		App:   app.NewClient(appAPIAddr),

		cm:        c.cm,
		client:    client,
		signer:    signer,
		accounts:  am,
		hosts:     hm,
		contracts: contracts,
		slabMgr:   slabs,
		alerter:   alerter,
		store:     store,
		syncer:    syncer,
		wallet:    wm,
	}
}

// AddTestAccount adds a test account to the indexer and funds it.
func (idx *Indexer) AddTestAccount(t *testing.T, pk types.PublicKey) {
	t.Helper()
	idx.store.AddTestAccount(t, pk)
	// NOTE (item 1a, 2026-12-01): Indexd no longer runs its own
	// account-funding scheduler/trigger -- fundingd owns that in
	// production. For tests, force one funding pass directly through the
	// same shared entrypoint fundingd calls.
	if err := idx.contracts.PerformAccountFunding(context.Background(), zap.NewNop()); err != nil {
		t.Fatalf("failed to perform account funding: %v", err)
	}
}

// Client returns the underlying client/v2 client.
func (idx *Indexer) Client() *client.Client {
	return idx.client
}

// Signer returns the contract signer.
func (idx *Indexer) Signer() rhp.FormContractSigner {
	return idx.signer
}

// ChainManager returns the underlying chain manager.
func (idx *Indexer) ChainManager() *chain.Manager {
	return idx.cm
}

// Alerter returns the underlying alert manager.
func (idx *Indexer) Alerter() *alerts.Manager {
	return idx.alerter
}

// RepairSlabNow runs one local repair pass for id and returns when that pass
// has finished. The maintenance ticker is not involved.
func (idx *Indexer) RepairSlabNow(ctx context.Context, id slabs.SlabID) error {
	return idx.slabMgr.RepairSlabNow(ctx, id)
}

// Store returns the underlying store.
func (idx *Indexer) Store() TestStore {
	return idx.store
}

// Tip returns the current tip of the chain.
func (idx *Indexer) Tip() (types.ChainIndex, error) {
	return idx.cm.Tip(), nil
}

// WalletAddr returns the address of the wallet.
func (idx *Indexer) WalletAddr() types.Address {
	return idx.wallet.Address()
}

// WalletKey returns the indexer's wallet private key. Remote migration
// workers derive their service-account keys from it.
func (idx *Indexer) WalletKey() types.PrivateKey {
	return idx.walletKey
}

// moduleRootDir walks up from the current working directory to find the
// directory containing go.mod. Stops after 10 levels to avoid runaway
// traversal.
func moduleRootDir() string {
	dir, err := os.Getwd()
	if err != nil {
		return "."
	}
	for range 10 {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "."
		}
		dir = parent
	}
	return "."
}

// closeWithTimeout is a helper which closes a resource and panics if it takes
// longer than 30 seconds.
func closeWithTimeout(closeFn func() error) error {
	closed := make(chan struct{})
	defer close(closed)

	time.AfterFunc(30*time.Second, func() {
		select {
		case <-closed:
		default:
			panic("timeout")
		}
	})

	return closeFn()
}

// shutdownWithTimeout is a wrapper around closeWithTimeout to handle shutdown
// functions.
// NOTE: We pass a background context here since we want to be notified if the
// graceful shutdown times out during testing rather than forcing a shutdown by
// closing the ctx.
func shutdownWithTimeout(shutdownFn func(context.Context) error) error {
	return closeWithTimeout(func() error {
		return shutdownFn(context.Background())
	})
}
