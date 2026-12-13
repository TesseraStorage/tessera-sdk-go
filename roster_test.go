package siastorage

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	proto4 "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/indexd/api/app"
	"go.sia.tech/indexd/hosts"
	"go.sia.tech/indexd/slabs"
	"go.uber.org/zap/zaptest"
)

// retryApp fails the next fail calls, then delegates.
type retryApp struct {
	appClient
	fail  int
	err   error
	calls atomic.Int32
}

func (a *retryApp) PinObject(ctx context.Context, key types.PrivateKey, obj slabs.SealedObject) error {
	n := a.calls.Add(1)
	if int(n) <= a.fail {
		return a.err
	}
	return a.appClient.PinObject(ctx, key, obj)
}

func TestRosterCooldownReturnsHost(t *testing.T) {
	now := time.Unix(0, 0)
	r := newHostRoster(nil, nil)
	r.now = func() time.Time { return now }
	r.backoffBase = time.Second
	host := types.PublicKey{1}
	r.seed([]hosts.HostInfo{{PublicKey: host, GoodForUpload: true}})

	d := r.penalize(host, 3, errors.New("timeout"))
	if d.Fatal || d.Kind != ShardFailureTransport || d.Backoff != time.Second {
		t.Fatalf("dropout = %+v", d)
	}
	if got := r.allow([]types.PublicKey{host}); len(got) != 0 {
		t.Fatalf("cooled host still allowed: %v", got)
	}
	now = now.Add(time.Second)
	added, wait, err := r.replenish(context.Background(), 1)
	if err != nil || wait != 0 || len(added) != 1 || added[0] != host {
		t.Fatalf("reclaim added=%v wait=%v err=%v", added, wait, err)
	}
	if got := r.allow([]types.PublicKey{host}); len(got) != 1 {
		t.Fatalf("host not back: %v", got)
	}
}

func TestRosterBackoffDoublesAndCaps(t *testing.T) {
	if got := backoffDuration(2*time.Second, 2*time.Minute, 1); got != 2*time.Second {
		t.Fatal(got)
	}
	if got := backoffDuration(2*time.Second, 2*time.Minute, 2); got != 4*time.Second {
		t.Fatal(got)
	}
	if got := backoffDuration(2*time.Second, 2*time.Minute, 3); got != 8*time.Second {
		t.Fatal(got)
	}
	if got := backoffDuration(2*time.Second, 2*time.Minute, 20); got != 2*time.Minute {
		t.Fatal(got)
	}
}

func TestRosterFundsAreNotRetried(t *testing.T) {
	r := newHostRoster(nil, nil)
	host := types.PublicKey{2}
	r.seed([]hosts.HostInfo{{PublicKey: host, GoodForUpload: true}})
	d := r.penalize(host, 0, proto4.ErrNotEnoughFunds)
	if !d.Fatal || d.Kind != ShardFailureOutOfFunds || d.Backoff != 0 {
		t.Fatalf("dropout = %+v", d)
	}
	added, wait, err := r.replenish(context.Background(), 1)
	if err != nil || wait != 0 || len(added) != 0 {
		t.Fatalf("funds host returned added=%v wait=%v err=%v", added, wait, err)
	}
	if !errors.Is(r.giveUpErr(1), ErrHostFunds) {
		t.Fatalf("give up = %v", r.giveUpErr(1))
	}
}

func TestRosterRefetchMergesAndRespectsGap(t *testing.T) {
	now := time.Unix(1_000, 0)
	var fetches int
	first := hosts.HostInfo{PublicKey: types.PublicKey{1}, GoodForUpload: true}
	extra := hosts.HostInfo{PublicKey: types.PublicKey{9}, GoodForUpload: true}
	r := newHostRoster(nil, func(context.Context) ([]hosts.HostInfo, error) {
		fetches++
		return []hosts.HostInfo{first, extra}, nil
	})
	r.now = func() time.Time { return now }
	r.minGap = 10 * time.Second
	r.seed([]hosts.HostInfo{first})

	// One known host is below the requested margin of 2, so the first
	// replenish fetches and merges the new host.
	added, _, err := r.replenish(context.Background(), 2)
	if err != nil {
		t.Fatal(err)
	}
	if fetches != 1 || len(added) != 1 || added[0] != extra.PublicKey {
		t.Fatalf("fetches=%d added=%v", fetches, added)
	}
	// The original host is still known. A second call inside the gap does
	// not hit the indexer again.
	if _, ok := r.known[first.PublicKey]; !ok {
		t.Fatal("merge dropped the original host")
	}
	if _, _, err := r.replenish(context.Background(), 3); err != nil {
		t.Fatal(err)
	}
	if fetches != 1 {
		t.Fatalf("fetches = %d, want 1 inside the gap", fetches)
	}
	now = now.Add(10 * time.Second)
	if _, _, err := r.replenish(context.Background(), 3); err != nil {
		t.Fatal(err)
	}
	if fetches != 2 {
		t.Fatalf("fetches = %d, want 2 after the gap", fetches)
	}
}

func TestRosterRateLimitPushesNextFetch(t *testing.T) {
	now := time.Unix(0, 0)
	fetches := 0
	r := newHostRoster(nil, func(context.Context) ([]hosts.HostInfo, error) {
		fetches++
		return nil, &app.HTTPError{StatusCode: http.StatusTooManyRequests, Body: "slow down"}
	})
	r.now = func() time.Time { return now }
	r.minGap = time.Second
	if _, _, err := r.replenish(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	now = now.Add(10 * time.Second)
	if _, _, err := r.replenish(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	if fetches != 1 {
		t.Fatalf("fetches = %d, want the 429 to hold off the next list", fetches)
	}
	now = now.Add(hostListRateLimitWait)
	if _, _, err := r.replenish(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	if fetches != 2 {
		t.Fatalf("fetches = %d, want a retry after the rate-limit wait", fetches)
	}
}

func TestPinRetriesThroughIndexerOutage(t *testing.T) {
	orig := pinRetryBase
	pinRetryBase = time.Millisecond
	t.Cleanup(func() { pinRetryBase = orig })

	sdk, _ := newTestSDK(t, 1, zaptest.NewLogger(t))
	defer sdk.Close()
	inner := sdk.app
	flaky := &retryApp{appClient: inner, fail: 2, err: errors.New("dial tcp 10.0.0.1:9984: connection refused")}
	sdk.app = flaky
	if err := sdk.PinObject(t.Context(), NewEmptyObject()); err != nil {
		t.Fatal(err)
	}
	if flaky.calls.Load() != 3 {
		t.Fatalf("PinObject calls = %d, want 3 (two refused, then saved)", flaky.calls.Load())
	}

	refused := &retryApp{appClient: inner, fail: 5, err: &app.HTTPError{StatusCode: http.StatusPaymentRequired}}
	sdk.app = refused
	err := sdk.PinObject(t.Context(), NewEmptyObject())
	if err == nil || refused.calls.Load() != 1 {
		t.Fatalf("402 calls = %d err = %v, want a single attempt", refused.calls.Load(), err)
	}
}

func TestTransientIndexerRetry(t *testing.T) {
	ctx := context.Background()
	if transientIndexerErr(ctx, &app.HTTPError{StatusCode: http.StatusBadGateway}) != true {
		t.Fatal("502 should retry")
	}
	if transientIndexerErr(ctx, &app.HTTPError{StatusCode: http.StatusPaymentRequired}) {
		t.Fatal("402 must not retry")
	}
	if transientIndexerErr(ctx, errors.New("indexer unavailable")) {
		t.Fatal("a plain failure must not retry")
	}
	if !transientIndexerErr(ctx, errors.New("dial tcp 127.0.0.1:443: connection refused")) {
		t.Fatal("connection refused should retry")
	}
}
