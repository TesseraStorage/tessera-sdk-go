package siastorage

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	proto4 "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/indexd/api/app"
	"go.sia.tech/indexd/hosts"
)

const (
	// uploadHostMargin is how many spare hosts an upload keeps above the
	// shards in one slab. Production slabs use 30 shards, so the upload
	// refetches once fewer than 30+uploadHostMargin hosts are usable.
	// The indexer is still asked for the same host list it already returns.
	uploadHostMargin = 5

	// hostListMinGap is the shortest time between GET /hosts refetches
	// inside one upload. The application API does not publish a per-route
	// limiter; the edge in front of the indexer answers 429 when a client
	// polls the list. A 429 waits hostListRateLimitWait instead.
	hostListMinGap = 10 * time.Second

	// hostListRateLimitWait is how long a refetch waits after HTTP 429.
	// The client does not receive a Retry-After header from the indexer
	// client, so the wait is fixed.
	hostListRateLimitWait = 30 * time.Second

	// pinRetryWindow is how long PinSlabs and the final PinObject keep
	// retrying through an indexer restart. Autodeploys bounce indexd for
	// a couple of minutes; the save has to outlast that.
	pinRetryWindow = 3 * time.Minute

	hostBackoffCap = 2 * time.Minute
)

// hostBackoffBase is the first cooldown after a host exhausts its immediate
// attempts. Later cooldowns double until hostBackoffCap. Tests shorten it.
var hostBackoffBase = 2 * time.Second

// pinRetryBase is the first pause between indexer save retries. Later
// pauses double until 30s, and the whole sequence stops at pinRetryWindow.
var pinRetryBase = time.Second

// HostDropout is one host taken out of an upload's usable set.
type HostDropout struct {
	HostKey   types.PublicKey
	SlabIndex int
	Kind      ShardFailureKind
	// Reason is the underlying error text.
	Reason  string
	Backoff time.Duration
	// Fatal is set when the host failed for lack of funds or account
	// balance. Those hosts are not cooled back in.
	Fatal bool
}

type coolState struct {
	until time.Time
}

// hostRoster is the upload-wide set of hosts. A transient failure cools a
// host; it comes back after an exponential backoff. A payment failure removes
// it for the rest of the upload. When usable hosts fall below the slab's
// shard count plus uploadHostMargin, the roster refetches and merges.
type hostRoster struct {
	mu          sync.Mutex
	now         func() time.Time
	onDrop      func(HostDropout)
	fetch       func(context.Context) ([]hosts.HostInfo, error)
	backoffBase time.Duration
	backoffCap  time.Duration
	minGap      time.Duration

	known  map[types.PublicKey]struct{}
	handed map[types.PublicKey]struct{}
	cooled map[types.PublicKey]coolState
	fails  map[types.PublicKey]int
	fatal  map[types.PublicKey]error

	nextFetch time.Time
}

func newHostRoster(onDrop func(HostDropout), fetch func(context.Context) ([]hosts.HostInfo, error)) *hostRoster {
	return &hostRoster{
		now:         time.Now,
		onDrop:      onDrop,
		fetch:       fetch,
		backoffBase: hostBackoffBase,
		backoffCap:  hostBackoffCap,
		minGap:      hostListMinGap,
		known:       make(map[types.PublicKey]struct{}),
		handed:      make(map[types.PublicKey]struct{}),
		cooled:      make(map[types.PublicKey]coolState),
		fails:       make(map[types.PublicKey]int),
		fatal:       make(map[types.PublicKey]error),
	}
}

func (s *SDK) newUploadRoster(onDrop func(HostDropout)) *hostRoster {
	r := newHostRoster(onDrop, func(ctx context.Context) ([]hosts.HostInfo, error) {
		list, err := s.fetchHosts(ctx)
		if err != nil {
			return nil, err
		}
		added := s.hostsCache.mergeHosts(list)
		if len(added) > 0 {
			keys := make([]types.PublicKey, len(added))
			for i, h := range added {
				keys[i] = h.PublicKey
			}
			// A new host that cannot be warmed is still usable. The write
			// path dials it itself.
			_ = s.warmConnections(ctx, keys)
		}
		return list, nil
	})
	if all, err := s.hostsCache.UsableHosts(); err == nil {
		r.seed(all)
	}
	return r
}

// seed records the hosts already fetched for this upload. They are marked
// handed so a refetch does not feed the same hosts back as if they were new.
func (r *hostRoster) seed(list []hosts.HostInfo) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, hi := range list {
		if !hi.GoodForUpload {
			continue
		}
		r.known[hi.PublicKey] = struct{}{}
		r.handed[hi.PublicKey] = struct{}{}
	}
}

// allow drops hosts that are fatal or still cooling. The order of the rest
// is preserved.
func (r *hostRoster) allow(keys []types.PublicKey) []types.PublicKey {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.now()
	out := make([]types.PublicKey, 0, len(keys))
	for _, h := range keys {
		if r.blockedLocked(h, now) {
			continue
		}
		out = append(out, h)
	}
	return out
}

func (r *hostRoster) blockedLocked(h types.PublicKey, now time.Time) bool {
	if _, ok := r.fatal[h]; ok {
		return true
	}
	if st, ok := r.cooled[h]; ok && now.Before(st.until) {
		return true
	}
	return false
}

// penalize records a dropout. A funds error is fatal for this upload. Any
// other error cools the host and hands it back after backoff.
func (r *hostRoster) penalize(host types.PublicKey, slab int, err error) HostDropout {
	kind, fatal := classifyHostErr(err)
	d := HostDropout{
		HostKey:   host,
		SlabIndex: slab,
		Kind:      kind,
		Reason:    errString(err),
		Fatal:     fatal,
	}
	r.mu.Lock()
	if fatal {
		r.fatal[host] = err
		delete(r.cooled, host)
		delete(r.known, host)
	} else {
		n := r.fails[host] + 1
		r.fails[host] = n
		d.Backoff = backoffDuration(r.backoffBase, r.backoffCap, n)
		r.cooled[host] = coolState{until: r.now().Add(d.Backoff)}
		delete(r.handed, host)
	}
	fn := r.onDrop
	r.mu.Unlock()
	if fn != nil {
		fn(d)
	}
	return d
}

// replenish returns hosts the slab pool does not have yet: cooldowns that
// have expired, and hosts merged from a refetch. need is the shard count
// plus uploadHostMargin. A refetch runs only while usable hosts are below
// need and the gap since the previous list has elapsed.
func (r *hostRoster) replenish(ctx context.Context, need int) (added []types.PublicKey, wait time.Duration, err error) {
	r.mu.Lock()
	added = r.reclaimLocked()
	usable := r.usableLocked()
	canFetch := r.fetch != nil && !r.now().Before(r.nextFetch)
	r.mu.Unlock()

	if usable >= need {
		return added, 0, nil
	}
	if canFetch {
		list, ferr := r.fetch(ctx)
		if ferr != nil {
			if fatalHostErr(ferr) {
				return added, 0, ferr
			}
			gap := r.minGap
			if rateLimited(ferr) {
				gap = hostListRateLimitWait
			}
			r.mu.Lock()
			r.nextFetch = r.now().Add(gap)
			r.mu.Unlock()
		} else {
			r.mu.Lock()
			r.nextFetch = r.now().Add(r.minGap)
			added = append(added, r.mergeLocked(list)...)
			added = append(added, r.reclaimLocked()...)
			r.mu.Unlock()
		}
	}
	if len(added) > 0 {
		return added, 0, nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	wait = r.nextWaitLocked()
	if wait > 0 {
		return nil, wait, nil
	}
	return nil, 0, nil
}

// giveUpErr is the error to return when a slab cannot place another shard
// and nothing is coming back from cooldown.
func (r *hostRoster) giveUpErr(total int) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.cooled) > 0 {
		return ErrNoMoreHosts
	}
	funds := false
	for _, err := range r.fatal {
		if fatalHostErr(err) {
			funds = true
			break
		}
	}
	if funds && r.usableLocked() < total {
		return ErrHostFunds
	}
	return ErrNoMoreHosts
}

func (r *hostRoster) usableLocked() int {
	now := r.now()
	n := 0
	for h := range r.known {
		if r.blockedLocked(h, now) {
			continue
		}
		n++
	}
	return n
}

func (r *hostRoster) reclaimLocked() []types.PublicKey {
	now := r.now()
	var out []types.PublicKey
	for h, st := range r.cooled {
		if now.Before(st.until) {
			continue
		}
		if _, ok := r.fatal[h]; ok {
			continue
		}
		delete(r.cooled, h)
		if _, handed := r.handed[h]; handed {
			continue
		}
		r.handed[h] = struct{}{}
		r.known[h] = struct{}{}
		out = append(out, h)
	}
	return out
}

func (r *hostRoster) mergeLocked(list []hosts.HostInfo) []types.PublicKey {
	var extra []types.PublicKey
	for _, hi := range list {
		if !hi.GoodForUpload {
			delete(r.known, hi.PublicKey)
			continue
		}
		if _, ok := r.known[hi.PublicKey]; ok {
			continue
		}
		r.known[hi.PublicKey] = struct{}{}
		if _, ok := r.fatal[hi.PublicKey]; ok {
			continue
		}
		if _, handed := r.handed[hi.PublicKey]; handed {
			continue
		}
		r.handed[hi.PublicKey] = struct{}{}
		extra = append(extra, hi.PublicKey)
	}
	return extra
}

func (r *hostRoster) nextWait() time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.nextWaitLocked()
}

func (r *hostRoster) nextWaitLocked() time.Duration {
	now := r.now()
	var soon time.Time
	for _, st := range r.cooled {
		if !now.Before(st.until) {
			return 0
		}
		if soon.IsZero() || st.until.Before(soon) {
			soon = st.until
		}
	}
	if soon.IsZero() {
		return 0
	}
	d := soon.Sub(now)
	if d < 0 {
		return 0
	}
	return d
}

func backoffDuration(base, ceiling time.Duration, fails int) time.Duration {
	if base <= 0 {
		base = time.Millisecond
	}
	if ceiling < base {
		ceiling = base
	}
	if fails < 1 {
		fails = 1
	}
	d := base
	for i := 1; i < fails; i++ {
		if d >= ceiling/2 {
			return ceiling
		}
		d *= 2
	}
	if d > ceiling {
		return ceiling
	}
	return d
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// classifyHostErr classifies an upload failure the same way a download
// classifies a read, and reports whether the host must not be retried.
func classifyHostErr(err error) (ShardFailureKind, bool) {
	if err == nil {
		return ShardFailureUnknown, false
	}
	if fatalHostErr(err) {
		return ShardFailureOutOfFunds, true
	}
	return classifyReadErr(err), false
}

// fatalHostErr reports a failure caused by funds or account balance.
// Timeouts, dial errors, and other host refusals are not fatal.
func fatalHostErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, proto4.ErrNotEnoughFunds) || errors.Is(err, ErrHostFunds) {
		return true
	}
	var rpcErr *proto4.RPCError
	if errors.As(err, &rpcErr) && rpcErr.Code == proto4.ErrorCodePayment {
		return true
	}
	var he *app.HTTPError
	if errors.As(err, &he) && he.StatusCode == http.StatusPaymentRequired {
		return true
	}
	s := strings.ToLower(err.Error())
	if strings.Contains(s, "not enough funds") {
		return true
	}
	if strings.Contains(s, "insufficient") && strings.Contains(s, "balance") {
		return true
	}
	if strings.Contains(s, "http 402") {
		return true
	}
	return false
}

func rateLimited(err error) bool {
	var he *app.HTTPError
	if errors.As(err, &he) && he.StatusCode == http.StatusTooManyRequests {
		return true
	}
	return strings.Contains(err.Error(), "HTTP 429")
}

// transientIndexerErr reports an indexer save that is worth retrying through
// a restart: the connection failed, or the server was briefly unavailable.
// Payment, validation, and not-found responses are not retried.
func transientIndexerErr(ctx context.Context, err error) bool {
	if err == nil || ctx.Err() != nil {
		return false
	}
	if fatalHostErr(err) {
		return false
	}
	var he *app.HTTPError
	if errors.As(err, &he) {
		switch he.StatusCode {
		case http.StatusTooManyRequests, http.StatusInternalServerError,
			http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
			return true
		default:
			return false
		}
	}
	if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
		return true
	}
	var ne net.Error
	if errors.As(err, &ne) {
		return true
	}
	s := strings.ToLower(err.Error())
	for _, needle := range []string{
		"connection refused",
		"connection reset",
		"broken pipe",
		"i/o timeout",
		"no such host",
		"server misbehaving",
		"tls handshake",
		"eof",
	} {
		if strings.Contains(s, needle) {
			return true
		}
	}
	return false
}
