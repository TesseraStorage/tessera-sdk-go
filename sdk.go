package siastorage

import (
	"bytes"
	"context"
	"crypto/cipher"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/klauspost/reedsolomon"
	proto4 "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/coreutils/rhp/v4"
	"go.sia.tech/coreutils/threadgroup"
	"go.sia.tech/indexd/api"
	"go.sia.tech/indexd/api/app"
	"go.sia.tech/indexd/client/v2"
	"go.sia.tech/indexd/hosts"
	"go.sia.tech/indexd/slabs"
	"go.uber.org/zap"
	"golang.org/x/crypto/chacha20"
)

// pinBatchSize is the maximum number of slabs sent to the indexer in a
// single PinSlabs request.
//
// Lowered from 50 to 10 on 2026-12-13. The live indexer's application API runs
// an http.Server with WriteTimeout=30s (cmd/indexd/run.go, appAPI), and a
// 50-slab PinSlabs batch measured 42-66s against the live fleet for a 640-slab
// object, so every large upload died with "failed to pin slabs: HTTP 502"
// after the connection was cut mid-response. At the observed ~1.3s/slab this
// keeps each batch well under the server's write deadline; total pin time is
// unchanged.
const pinBatchSize = 10

type (
	// A HostClient talks to storage hosts.
	//
	// PickWrite reports that a shard write is about to start on a chosen host.
	// AddFailedRPC reports that a host RPC failed. Upload progress does not
	// include either event: it fires once per successful shard and names only
	// the host that finished it.
	//
	// A client may also implement AddTimedOutRPC:
	//
	//	AddTimedOutRPC(hostKey types.PublicKey, write bool, bytes uint64, elapsed time.Duration)
	//
	// The SDK calls that method when an attempt reaches its own deadline, so
	// the host is demoted with a throughput sample. Clients that do not
	// implement it are demoted through AddFailedRPC instead. The method is
	// not part of this interface, so existing implementations keep compiling.
	HostClient interface {
		Prices(ctx context.Context, hostKey types.PublicKey) (prices proto4.HostPrices, err error)
		ReadSector(ctx context.Context, accountKey types.PrivateKey, hostKey types.PublicKey, root types.Hash256, w io.Writer, offset, length uint64) (rhp.RPCReadSectorResult, error)
		WriteSector(ctx context.Context, accountKey types.PrivateKey, hostKey types.PublicKey, data []byte) (rhp.RPCWriteSectorResult, error)

		AddFailedRPC(hostKey types.PublicKey)
		Prioritize(hosts []types.PublicKey) []types.PublicKey
		ReadEstimate(bytes uint64) time.Duration
		WriteEstimate(bytes uint64) time.Duration
		PickWrite(candidates []types.PublicKey) (host types.PublicKey, release func(), remaining []types.PublicKey, ok bool)
		TrackInflightRead(hostKey types.PublicKey) func()
		UploadQueue() (*client.HostQueue, error)
		Close() error
	}

	// hostClient is the in-package name for HostClient.
	hostClient = HostClient

	// An appClient is an interface for the application API of the indexer.
	appClient interface {
		Account(ctx context.Context, appKey types.PrivateKey) (resp app.AccountResponse, err error)

		Hosts(context.Context, types.PrivateKey, ...api.URLQueryParameterOption) ([]hosts.HostInfo, error)

		// ObjectHosts returns the hosts storing the object's shards
		// (GET /objects/:key/hosts), including hosts that are not currently
		// usable for new uploads. Downloads call this instead of Hosts.
		ObjectHosts(ctx context.Context, appKey types.PrivateKey, key types.Hash256) ([]hosts.HostInfo, error)

		CreateSharedObjectURL(ctx context.Context, appKey types.PrivateKey, objectID types.Hash256, encryptionKey []byte, validUntil time.Time) (string, error)
		SharedObject(ctx context.Context, sharedURL string) (slabs.SharedObject, []byte, error)

		ListObjects(ctx context.Context, appKey types.PrivateKey, cursor slabs.Cursor, limit int) ([]slabs.ObjectEvent, error)
		Object(ctx context.Context, appKey types.PrivateKey, key types.Hash256) (slabs.SealedObject, error)
		PinObject(ctx context.Context, appKey types.PrivateKey, obj slabs.SealedObject) error
		DeleteObject(ctx context.Context, appKey types.PrivateKey, key types.Hash256) error

		Slab(context.Context, types.PrivateKey, slabs.SlabID) (slabs.PinnedSlab, error)
		PinSlabs(context.Context, types.PrivateKey, ...slabs.SlabPinParams) ([]slabs.SlabID, error)
		UnpinSlab(context.Context, types.PrivateKey, slabs.SlabID) error
		PruneSlabs(context.Context, types.PrivateKey, ...api.URLQueryParameterOption) error
	}

	downloadOption struct {
		hostTimeout time.Duration
		// maxBufferedChunks is the memory ceiling for the download, in chunks.
		// Zero derives it from the memory budget.
		maxBufferedChunks int
		offset            uint64
		length            uint64
		onProgress        func(ShardProgress)
		onFailure         func(ShardFailure)
	}

	// A ShardProgress reports the result of a successfully completed
	// shard upload or download.
	ShardProgress struct {
		HostKey    types.PublicKey
		SlabIndex  int
		ShardIndex int
		ShardSize  uint64
		Elapsed    time.Duration
	}

	// ShardFailureKind classifies why one shard read failed.
	//
	// TESSERA FORK: mirrors tessera-sdk's (Rust) ShardFailureKind exactly, so a
	// funding-refusal probe gets the same classification regardless of which
	// client (this Go SDK or the Rust SDK) ran the download. Only OutOfFunds
	// means the renter account on that host could not pay for the read; a
	// funding decision must ignore the other kinds (they are connectivity, a
	// different host rejection, or an error this classifier does not
	// recognize).
	ShardFailureKind int

	// A ShardFailure reports one failed shard read, classified by cause.
	ShardFailure struct {
		HostKey   types.PublicKey
		SlabIndex int
		Kind      ShardFailureKind
		Err       error
	}

	// An UploadOption configures the upload behavior
	UploadOption func(*uploadOption)

	// A DownloadOption configures the download behavior
	DownloadOption func(*downloadOption)

	// An SDK is a client for the indexd service.
	SDK struct {
		app   appClient
		hosts hostClient
		// wrapHosts, when set by WithHostClient, decorates `hosts` once the real client exists.
		wrapHosts  func(HostClient) HostClient
		hostsCache *hostCache

		// rankHosts turns on the client's use of indexd's published host ranks
		// (R1 egress for reads, R2 ingress for writes) when ordering hosts.
		// Off by default: it changes host ordering for every existing user of
		// the library. See WithHostRanking.
		rankHosts bool

		// newHosts builds a host client over a host store. Production builds a
		// real client. Tests override it so every download uses the same mock,
		// which records RPCs by public key rather than by store.
		newHosts func(*hostCache) hostClient

		appKey types.PrivateKey

		tg  *threadgroup.ThreadGroup
		log *zap.Logger

		// hooks are the optional callbacks set by WithAgentHooks.
		hooks AgentHooks
	}
)

// ShardFailureKind values. Mirrors tessera-sdk's Rust classification 1:1.
const (
	// ShardFailureUnknown is a failure that did not match a known read error.
	ShardFailureUnknown ShardFailureKind = iota
	// ShardFailureOutOfFunds is the host rejecting a read because the renter
	// account could not pay (RHP4 ErrorCodePayment, "not enough funds").
	ShardFailureOutOfFunds
	// ShardFailureTransport is a read that never got a host application
	// response: no endpoint, a connection failure, or a timeout (RHP4
	// ErrorCodeTransport, or no RPCError at all).
	ShardFailureTransport
	// ShardFailureHostRefusedOther is the host answering with an RPC error
	// that is not account exhaustion (sector problems, the host's own
	// wallet, etc).
	ShardFailureHostRefusedOther
)

// String renders a ShardFailureKind using the same lowercase_snake_case
// tokens tessera-sdk (Rust) uses in its probe JSON, so a probe's report is
// directly comparable regardless of which client produced it.
func (k ShardFailureKind) String() string {
	switch k {
	case ShardFailureOutOfFunds:
		return "out_of_funds"
	case ShardFailureTransport:
		return "transport"
	case ShardFailureHostRefusedOther:
		return "host_refused_other"
	default:
		return "unknown"
	}
}

// classifyReadErr classifies a failed ReadSector call the same way
// tessera-sdk's (Rust) classify_rpc_error does: an RPCError with
// ErrorCodePayment is OutOfFunds, ErrorCodeTransport (or no RPCError at all,
// e.g. a dial/timeout error) is Transport, any other RPCError is
// HostRefusedOther.
func classifyReadErr(err error) ShardFailureKind {
	if err == nil {
		return ShardFailureUnknown
	}
	var rpcErr *proto4.RPCError
	if errors.As(err, &rpcErr) {
		switch rpcErr.Code {
		case proto4.ErrorCodePayment:
			return ShardFailureOutOfFunds
		case proto4.ErrorCodeTransport:
			return ShardFailureTransport
		default:
			return ShardFailureHostRefusedOther
		}
	}
	// No RPCError at all (dial failure, context deadline, stream reset,
	// etc) is a transport-layer failure, same as the Rust classifier's
	// RPCError::UnknownHost/RPCError::Elapsed arms.
	return ShardFailureTransport
}

var (
	// ErrNotEnoughShards is returned when not enough shards were
	// uploaded or downloaded to satisfy the minimum required shards.
	ErrNotEnoughShards = errors.New("not enough shards")

	// ErrNoMoreHosts is returned when there are no more hosts
	// available to attempt to upload a shard
	ErrNoMoreHosts = errors.New("no more hosts available")

	// ErrHostFunds is returned when an upload cannot place a slab because
	// hosts rejected the write for lack of funds or the account balance.
	// It is not a transient shortage: cooling a host and trying it again
	// will not pay for the sector.
	ErrHostFunds = errors.New("not enough funds")
)

type sectorDownload struct {
	index  int
	sector slabs.PinnedSector
}

func (s *SDK) downloadSlab(ctx context.Context, hc hostClient, slab slabs.SlabSlice, slabIndex, seq int, popped *changeCounter, limiter *inflightLimiter, timeout time.Duration, onProgress func(ShardProgress), onFailure func(ShardFailure)) ([][]byte, error) {
	if slab.MinShards == 0 {
		return nil, errors.New("invalid slab: min shards cannot be 0")
	} else if int(slab.MinShards) > len(slab.Sectors) {
		return nil, fmt.Errorf("invalid slab: min shards %d exceeds sector count %d", slab.MinShards, len(slab.Sectors))
	}

	slabSectors := make(map[types.PublicKey]sectorDownload)
	slabHosts := make([]types.PublicKey, 0, len(slab.Sectors))
	for i, sector := range slab.Sectors {
		if _, ok := slabSectors[sector.HostKey]; ok {
			// a host should never hold two sectors of the same slab; the
			// indexer rejects such a slab at pin time. Skipping keeps
			// slabHosts and slabSectors the same length, so the usable-host
			// check below and the initial batch agree on how many sectors
			// are actually reachable.
			continue
		}
		slabSectors[sector.HostKey] = sectorDownload{
			index:  i,
			sector: sector,
		}
		slabHosts = append(slabHosts, sector.HostKey)
	}

	var wg sync.WaitGroup
	ctx, cancel := context.WithCancel(ctx)
	defer func() {
		cancel()
		wg.Wait()
	}()

	// calculate offset and length that's required from each sector to recover
	// the data referenced by the slab slice
	offset, length := sectorRegion(slab)

	// prioritize hosts, dropping any that are no longer usable
	slabHosts = hc.Prioritize(slabHosts)
	// check after prioritizing since it removes unusable hosts, leaving
	// potentially fewer than the initial batch below consumes
	if len(slabHosts) < int(slab.MinShards) {
		return nil, fmt.Errorf("slab has %d usable hosts, minimum required: %d: %w", len(slabHosts), slab.MinShards, ErrNotEnoughShards)
	}

	// helper to launch download
	type result struct {
		index   int
		buf     []byte
		err     error
		hostKey types.PublicKey
		elapsed time.Duration
	}
	responseCh := make(chan result, len(slab.Sectors))
	var outstanding int
	tryDownloadSector := func(d sectorDownload) {
		outstanding++
		release := hc.TrackInflightRead(d.sector.HostKey)
		wg.Go(func() {
			defer release()
			permit := limiter.sample()
			buf := bytes.NewBuffer(make([]byte, 0, length))
			elapsed, timedOut, err := timedAttempt(ctx, timeout, func(ctx context.Context) error {
				_, err := hc.ReadSector(ctx, s.appKey, d.sector.HostKey, d.sector.Root, buf, offset, length)
				return err
			})
			// a read aborted because the chunk already had enough shards
			// measured the cancellation, not the network, so it is not a
			// congestion signal
			if ctx.Err() == nil {
				limiter.record(permit, elapsed, err == nil)
			}
			// the bytes that landed are the worst-case throughput sample; the
			// whole region over a short timeout would score a stall as fast
			if timedOut {
				reportHostTimeout(hc, d.sector.HostKey, false, uint64(buf.Len()), elapsed)
			}
			select {
			case <-ctx.Done():
			case responseCh <- result{
				index:   d.index,
				buf:     buf.Bytes(),
				err:     err,
				hostKey: d.sector.HostKey,
				elapsed: elapsed,
			}:
			}
		})
	}

	// overprovision the initial reads to avoid waiting on the slowest of
	// exactly minShards hosts; the chunk completes on the first minShards
	// successes and the leftover reads are cancelled
	initial := min(int(slab.MinShards)*3/2, len(slabHosts))
	for range initial {
		tryDownloadSector(slabSectors[slabHosts[0]])
		slabHosts = slabHosts[1:]
	}

	// only race a host once it is clearly slower than normal. the first chunk
	// keeps its own estimate to optimize for TTFB. later chunks use a full
	// size read for a more conservative estimate, since a small ramp read
	// estimates below a single round trip and would fire the timer instantly.
	raceLength := length
	if seq != 0 {
		raceLength = max(length, maxChunkSize/uint64(slab.MinShards))
	}
	raceTimeout := time.Duration(float64(hc.ReadEstimate(raceLength)) * raceFactor)
	lastEvent := time.Now()

	var successful int
	shards := make([][]byte, len(slab.Sectors))
	for {
		// snapshot the read head once so the eligibility test and the wakeup
		// channel stay consistent. only race while this chunk is near the read
		// head and a spare host is free. the spare check stops a tiny estimate
		// from spinning the timer.
		head, windowCh := popped.snapshot()
		eligible := len(slabHosts) > 0 && seq < head+raceWindow
		var raceCh <-chan time.Time
		if eligible {
			// Go cleans up this timer even if we never read the channel
			raceCh = time.After(time.Until(lastEvent.Add(raceTimeout)))
			// while racing we wait on the timer, not read-head moves
			windowCh = nil
		}

		select {
		case res := <-responseCh:
			lastEvent = time.Now()
			outstanding--
			if res.err == nil {
				// successful download
				shards[res.index] = res.buf
				successful++
				if successful <= int(slab.MinShards) && onProgress != nil {
					onProgress(ShardProgress{
						HostKey:    res.hostKey,
						SlabIndex:  slabIndex,
						ShardIndex: res.index,
						ShardSize:  uint64(len(res.buf)),
						Elapsed:    res.elapsed,
					})
				}
				if successful >= int(slab.MinShards) {
					// enough shards downloaded
					return shards, nil
				}
			}
			// check if enough potential successes remain
			rem := int(slab.MinShards) - successful
			if res.err != nil && onFailure != nil {
				// report every failure, including the one that may push
				// us below rem (and therefore return before the retry
				// branch below ever runs) — a funding probe must see the
				// read that actually broke the slab, not just the ones
				// that happened to have a spare host left over.
				onFailure(ShardFailure{
					HostKey:   res.hostKey,
					SlabIndex: slabIndex,
					Kind:      classifyReadErr(res.err),
					Err:       res.err,
				})
			}
			if outstanding+len(slabHosts) < rem {
				return nil, ErrNotEnoughShards
			}
			if res.err != nil && len(slabHosts) > 0 {
				tryDownloadSector(slabSectors[slabHosts[0]])
				slabHosts = slabHosts[1:]
			}

		case <-raceCh:
			lastEvent = time.Now()
			// periodically launch an extra download to race slow hosts
			if len(slabHosts) > 0 {
				tryDownloadSector(slabSectors[slabHosts[0]])
				slabHosts = slabHosts[1:]
			}

		case <-windowCh:
			// the read head moved, loop around and check again

		case <-ctx.Done():
			// download got interrupted before it could finish
			return nil, ctx.Err()
		}
	}
}

// AppKey returns the app key used by the SDK.
//
// It should be kept secret. Applications
// should store it securely to authenticate with
// the indexer.
func (s *SDK) AppKey() types.PrivateKey {
	return s.appKey
}

// Account retrieves account information for the current app key.
func (s *SDK) Account(ctx context.Context) (app.AccountResponse, error) {
	return s.app.Account(ctx, s.appKey)
}

// PruneSlabs removes all slabs on the account that are not associated with
// an object.
//
// The indexer only considers slabs that were pinned more than
// [api.DefaultSlabPruneCutoff] ago. Pass [api.WithBefore] to override that
// cutoff.
func (s *SDK) PruneSlabs(ctx context.Context, opts ...api.URLQueryParameterOption) error {
	return s.app.PruneSlabs(ctx, s.appKey, opts...)
}

// DeleteObject deletes the object with the given key from the indexer.
func (s *SDK) DeleteObject(ctx context.Context, key types.Hash256) error {
	return s.app.DeleteObject(ctx, s.appKey, key)
}

// Upload uploads the data to hosts.
//
// Appends the metadata of the slabs that were uploaded to the given object.
// After uploading the object, the caller must call PinObject to pin the
// slabs and save the object metadata to the indexer.
//
// Upload fetches the write host list (GET /hosts) at the start of the call.
// It fetches that list again, and merges it into the hosts already in hand,
// when a slab has fewer usable hosts than its shard count plus
// uploadHostMargin. Refetches stay a hostListMinGap apart, and a 429 pushes
// the next one out by hostListRateLimitWait. The number of hosts requested
// from the indexer is unchanged.
func (s *SDK) Upload(ctx context.Context, obj *Object, r io.Reader, opts ...UploadOption) error {
	if s.hooks.OnUploadComplete == nil && s.hooks.OnWriteFailed == nil {
		return s.uploadObject(ctx, obj, r, opts...)
	}

	start := time.Now()
	var counters uploadCounters
	opts = append(opts[:len(opts):len(opts)], counters.option())
	err := s.uploadObject(ctx, obj, r, opts...)
	elapsed := time.Since(start)
	attempts, acks := int(counters.attempts.Load()), int(counters.acks.Load())

	if err != nil {
		if fn := s.hooks.OnWriteFailed; fn != nil {
			stage := WriteNotSent
			if attempts > 0 {
				stage = WriteSentNotRegistered
			}
			ev := WriteFailedEvent{
				Stage:                stage,
				Err:                  err,
				WriteAttemptsStarted: attempts,
				ShardsAcknowledged:   acks,
				Elapsed:              elapsed,
			}
			s.fireHook("OnWriteFailed", func() { fn(ev) })
		}
		return err
	}

	if fn := s.hooks.OnUploadComplete; fn != nil {
		ev := UploadCompleteEvent{
			ObjectID:           obj.ID(),
			Size:               obj.Size(),
			Slabs:              len(obj.slabs),
			ShardsAcknowledged: acks,
			Elapsed:            elapsed,
		}
		s.fireHook("OnUploadComplete", func() { fn(ev) })
	}
	return nil
}

func (s *SDK) uploadObject(ctx context.Context, obj *Object, r io.Reader, opts ...UploadOption) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	if err := s.refreshHosts(ctx, true); err != nil {
		return fmt.Errorf("failed to refresh hosts at write start: %w", err)
	}

	// create upload options
	uo, enc, err := newUploadOption(opts...)
	if err != nil {
		return err
	}

	if len(obj.dataKey) != 32 {
		return fmt.Errorf("invalid data key length: %d", len(obj.dataKey))
	}

	// the object data is encrypted with a distinct nonce for each slab; the same
	// slab key is then used to encrypt the individual shards
	slabKeys := &slabKeySource{}

	// start uploading slabs; the workers encrypt each slab in place
	slabsCh := make(chan slabUpload, uo.maxBufferedSlabs)
	go func() {
		defer close(slabsCh)
		s.uploadPlaintextSlabs(ctx, slabsCh, r, obj.UnsafeDataKey(), slabKeys, enc, uo)
	}()

	// collect uploaded slabs
	uploaded, err := collectSlabs(ctx, slabsCh, uo)
	if err != nil {
		return err
	}

	obj.slabs = append(obj.slabs, uploaded...)
	return nil
}

// Download returns an [io.ReadCloser] streaming the object's data. Closing the
// reader cancels the underlying download. Callers must always Close the
// returned reader to release resources.
//
// Download fetches the hosts storing this object (GET /objects/:key/hosts)
// once, into a host client used only for this download and closed when the
// returned reader is closed. Downloads do not call GET /hosts and do not use
// the host list Upload fills.
//
// The map response carries an advisory freshness deadline (Cache-Control/
// Expires): a download is handed its host map, and the hosts on a fresh map
// are topped up in advance of the reads it is expected to make. Reading with
// a map after the deadline still works.
func (s *SDK) Download(obj Object, opts ...DownloadOption) (io.ReadCloser, error) {
	fn := s.hooks.OnDownloadComplete
	if fn == nil {
		return s.downloadObject(obj, opts...)
	}

	start := time.Now()
	rc, err := s.downloadObject(obj, opts...)
	if err != nil {
		return nil, err
	}
	objectID := obj.ID()
	return &completionReader{rc: rc, done: func(n uint64) {
		ev := DownloadCompleteEvent{ObjectID: objectID, Bytes: n, Elapsed: time.Since(start)}
		s.fireHook("OnDownloadComplete", func() { fn(ev) })
	}}, nil
}

func (s *SDK) downloadObject(obj Object, opts ...DownloadOption) (io.ReadCloser, error) {
	do, err := newDownloadOption(obj.Size(), opts...)
	if err != nil {
		return nil, err
	}

	if !do.normalizeRange(obj.Size()) {
		return io.NopCloser(bytes.NewReader(nil)), nil
	}

	if len(obj.dataKey) != 32 {
		return nil, fmt.Errorf("invalid data key length: %d", len(obj.dataKey))
	} else if err := validateSlabVersions((*[32]byte)(obj.dataKey), obj.slabs); err != nil {
		return nil, err
	}

	mapHosts, err := s.app.ObjectHosts(context.Background(), s.appKey, obj.ID())
	if err != nil {
		return nil, fmt.Errorf("failed to fetch object host map: %w", err)
	}
	scoped := newHostCache()
	scoped.updateHosts(mapHosts)
	hc := s.newHosts(scoped)

	return s.downloadReader(hc, (*[32]byte)(obj.dataKey), obj.slabs, do)
}

// DownloadSharedObject returns an [io.ReadCloser] streaming a shared object's
// data. Closing the reader cancels the underlying download. Callers must always
// Close the returned reader to release resources.
//
// A shared object belongs to another account, so GET /objects/:key/hosts
// (which returns only the caller's objects) is not used. This download reads
// the SDK host cache that Upload and UploadPacked fill. A process that never
// uploads starts that cache empty, so before downloading this path refreshes
// the cache from GET /hosts whenever the cached hosts cannot serve every slab
// (see [SDK.hostsCovered]), the same refresh Upload uses.
func (s *SDK) DownloadSharedObject(ctx context.Context, sharedURL string, opts ...DownloadOption) (io.ReadCloser, error) {
	obj, encryptionKey, err := s.app.SharedObject(ctx, sharedURL)
	if err != nil {
		return nil, err
	}

	do, err := newDownloadOption(obj.Size(), opts...)
	if err != nil {
		return nil, err
	}

	if !do.normalizeRange(obj.Size()) {
		return io.NopCloser(bytes.NewReader(nil)), nil
	}

	if len(encryptionKey) != 32 {
		return nil, fmt.Errorf("invalid encryption key length: %d", len(encryptionKey))
	}
	if err := validateSlabVersions((*[32]byte)(encryptionKey), obj.Slabs); err != nil {
		return nil, err
	}

	if !s.hostsCovered(obj.Slabs) {
		if err := s.refreshHosts(ctx, false); err != nil {
			return nil, fmt.Errorf("failed to refresh hosts for shared object: %w", err)
		}
	}

	return s.downloadReader(s.hosts, (*[32]byte)(encryptionKey), obj.Slabs, do)
}

// hostsCovered reports whether the SDK host cache can serve every slab in ss:
// each slab needs at least its MinShards hosts cached, which is what
// [SDK.downloadSlab] checks after prioritizing. Duplicate hosts count once,
// matching downloadSlab's behaviour.
func (s *SDK) hostsCovered(ss []slabs.SlabSlice) bool {
	for _, slab := range ss {
		usable := 0
		seen := make(map[types.PublicKey]struct{}, len(slab.Sectors))
		for _, sector := range slab.Sectors {
			if _, dup := seen[sector.HostKey]; dup {
				continue
			}
			seen[sector.HostKey] = struct{}{}
			if ok, _ := s.hostsCache.Usable(sector.HostKey); ok {
				usable++
			}
		}
		if uint(usable) < slab.MinShards {
			return false
		}
	}
	return true
}

// downloadReader starts recovering chunks immediately and streams them to the
// reader, so the first bytes are ready as early as possible. Closing the
// returned reader cancels any chunk downloads in flight.
func (s *SDK) downloadReader(hc hostClient, key *[32]byte, ss []slabs.SlabSlice, do downloadOption) (io.ReadCloser, error) {
	ctx, cancel := context.WithCancelCause(context.Background())
	chunks := newChunkDownloader(ctx, cancel, s, hc, key, ss, do)
	chunks.start()
	return &downloadStream{chunks: chunks}, nil
}

// downloadStream is an [io.ReadCloser] over the recovered, decrypted plaintext
// produced by a [chunkDownloader]; it only tracks its position within the
// current chunk.
type downloadStream struct {
	chunks *chunkDownloader

	closed atomic.Bool // set by Close, possibly on a different goroutine than Read

	cur []byte // current chunk's plaintext (pooled), nil if drained
	off int    // bytes of cur already consumed
}

// release returns cur to the pool once it is fully consumed.
func (d *downloadStream) release() {
	d.chunks.bufs.put(d.cur)
	d.cur = nil
	d.off = 0
}

// fill ensures d.cur holds an unconsumed chunk, fetching the next one only once
// the current is drained so a large read gets whatever is available rather than
// blocking until it is full. It reports io.ErrClosedPipe if the stream was
// closed, io.EOF once every chunk has been yielded, or any download error.
func (d *downloadStream) fill() error {
	if d.closed.Load() {
		return io.ErrClosedPipe
	}
	if d.cur != nil {
		return nil
	}
	buf, err := d.chunks.nextChunk()
	if d.closed.Load() {
		if err == nil {
			d.chunks.bufs.put(buf)
		}
		return io.ErrClosedPipe
	}
	if err != nil {
		return err
	}
	d.cur, d.off = buf, 0
	return nil
}

func (d *downloadStream) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if err := d.fill(); err != nil {
		return 0, err
	}
	n := copy(p, d.cur[d.off:])
	d.off += n
	if d.off == len(d.cur) {
		d.release()
	}
	return n, nil
}

func (d *downloadStream) WriteTo(w io.Writer) (int64, error) {
	var total int64
	for {
		if err := d.fill(); err != nil {
			if errors.Is(err, io.EOF) {
				return total, nil
			}
			return total, err
		}
		for d.off < len(d.cur) {
			p := d.cur[d.off:]
			n, err := w.Write(p)
			if n < 0 || n > len(p) {
				return total, fmt.Errorf("invalid Write count %d", n)
			}

			d.off += n
			total += int64(n)
			if d.off == len(d.cur) {
				d.release()
			}
			if err != nil {
				return total, err
			} else if n == 0 {
				return total, io.ErrShortWrite
			}
		}
	}
}

func (d *downloadStream) Close() error {
	if d.closed.Swap(true) {
		return nil // already closed
	}
	d.chunks.close()
	return nil
}

// newDownloadOption creates a downloadOption for an object of the given size
// with defaults, applies the given options, and validates them.
func newDownloadOption(objectSize uint64, opts ...DownloadOption) (downloadOption, error) {
	do := downloadOption{
		hostTimeout: 60 * time.Second, // long to handle slow hosts; racing routes around stragglers
		length:      objectSize,
	}
	for _, opt := range opts {
		opt(&do)
	}

	if do.maxBufferedChunks < 0 {
		return do, fmt.Errorf("max buffered chunks must not be negative, got %d", do.maxBufferedChunks)
	} else if do.maxBufferedChunks == 0 {
		do.maxBufferedChunks = defaultChunksInMemory()
	}
	// a chunk holds a single permit, so the budget is already a capacity
	do.maxBufferedChunks = clampBufferBudget(do.maxBufferedChunks, 1)

	return do, nil
}

// normalizeRange clamps the download range to the object size. Returns
// false if the range is empty (nothing to download).
func (do *downloadOption) normalizeRange(maxLength uint64) bool {
	if do.offset >= maxLength || do.length == 0 {
		return false
	}
	do.length = min(do.length, maxLength-do.offset)
	return true
}

// Close closes the SDK and releases all resources.
func (s *SDK) Close() error {
	s.tg.Stop()
	return s.hosts.Close()
}

// PinObject pins the object's slabs and saves the object metadata to the
// indexer.
func (s *SDK) PinObject(ctx context.Context, obj Object) error {
	fn := s.hooks.OnWriteFailed
	if fn == nil {
		_, err := s.pinObjectSlabs(ctx, obj)
		return err
	}

	start := time.Now()
	pinned, err := s.pinObjectSlabs(ctx, obj)
	if err != nil {
		ev := WriteFailedEvent{
			Stage:       WritePinFailed,
			Err:         err,
			ObjectID:    obj.ID(),
			SlabsPinned: pinned,
			Elapsed:     time.Since(start),
		}
		s.fireHook("OnWriteFailed", func() { fn(ev) })
	}
	return err
}

// pinObjectSlabs pins the object and reports how many slabs the indexer
// confirmed as pinned, which is less than len(obj.slabs) on error.
func (s *SDK) pinObjectSlabs(ctx context.Context, obj Object) (pinned int, _ error) {
	params := make([]slabs.SlabPinParams, len(obj.slabs))
	for i, slab := range obj.slabs {
		params[i] = slabs.SlabPinParams{
			Version:       slab.Version,
			EncryptionKey: slab.EncryptionKey,
			MinShards:     slab.MinShards,
			Sectors:       slab.Sectors,
		}
		if err := params[i].Validate(); err != nil {
			return 0, fmt.Errorf("slab %d invalid: %w", i, err)
		}
	}

	for i := 0; i < len(params); i += pinBatchSize {
		end := min(i+pinBatchSize, len(params))

		var slabIDs []slabs.SlabID
		err := retryIndexer(ctx, func() error {
			var err error
			slabIDs, err = s.app.PinSlabs(ctx, s.appKey, params[i:end]...)
			return err
		})
		if err != nil {
			return pinned, fmt.Errorf("failed to pin slabs: %w", err)
		}

		for j, slab := range obj.slabs[i:end] {
			if expected := slab.Digest(); slabIDs[j] != expected {
				return pinned, fmt.Errorf("slab %d: pinned id %s does not match expected id %s", i+j, slabIDs[j], expected)
			}
		}
		pinned = end
	}

	err := retryIndexer(ctx, func() error {
		return s.app.PinObject(ctx, s.appKey, obj.Seal(s.appKey).SealedObject)
	})
	return pinned, err
}

// retryIndexer repeats fn through a short indexer outage. A refused payment,
// a validation error, or a missing object is returned immediately. The wait
// is capped at pinRetryWindow so a restart of a couple of minutes can finish
// and a permanent failure cannot sit there.
func retryIndexer(ctx context.Context, fn func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	deadline := time.Now().Add(pinRetryWindow)
	delay := pinRetryBase
	for {
		err := fn()
		if err == nil || !transientIndexerErr(ctx, err) {
			return err
		}
		if !time.Now().Add(delay).Before(deadline) {
			return err
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		if delay < 30*time.Second {
			delay *= 2
		}
	}
}

const (
	// initialDownloadInflight is the number of chunk recoveries allowed in
	// flight before the controller has measured anything, and
	// minDownloadInflight is the floor it may back off to.
	initialDownloadInflight = 8
	minDownloadInflight     = 1

	// initialChunkSize is the size of a download's first chunk. Starting
	// small keeps the time to first byte low, since the first chunk only
	// needs a tiny read from each host.
	initialChunkSize = 1 << 15 // 32 KiB

	// maxChunkSize caps the per-chunk doubling. Larger chunks amortize the
	// fixed cost of a read RPC over more bytes.
	maxChunkSize = 1 << 20 // 1 MiB
)

// chunkIter splits slabs into chunks for parallel recovery. Chunks start at
// initialChunkSize for a fast first byte and double per chunk up to
// maxChunkSize. It handles byte-range selection internally: offset is a byte
// offset into the logical stream of all slabs and length limits total output.
type chunkIter struct {
	slabs        []slabs.SlabSlice
	slabIdx      int
	offset       uint64 // position within current slab
	objectOffset uint64 // position within the object's logical stream
	remaining    uint64 // total bytes left to yield
	chunkSize    uint64 // doubles per chunk up to maxChunkSize
}

type chunkSlab struct {
	slab         slabs.SlabSlice
	slabIdx      int
	objectOffset uint64
}

func newChunkIter(ss []slabs.SlabSlice, offset, length uint64) *chunkIter {
	ci := &chunkIter{
		slabs:        ss,
		objectOffset: offset,
		remaining:    length,
		chunkSize:    initialChunkSize,
	}
	for ci.slabIdx < len(ci.slabs) {
		slabLength := uint64(ci.slabs[ci.slabIdx].Length)
		if offset < slabLength {
			break
		}
		offset -= slabLength
		ci.slabIdx++
	}
	ci.offset = offset
	return ci
}

func (ci *chunkIter) next() (chunkSlab, bool) {
	for ci.remaining > 0 && ci.slabIdx < len(ci.slabs) {
		slab := ci.slabs[ci.slabIdx]
		available := uint64(slab.Length) - ci.offset
		if available == 0 {
			ci.slabIdx++
			ci.offset = 0
			continue
		}
		chunkLen := min(available, ci.remaining, ci.chunkSize)
		chunk := slab
		chunk.Offset = slab.Offset + uint32(ci.offset)
		chunk.Length = uint32(chunkLen)
		result := chunkSlab{
			slab:         chunk,
			slabIdx:      ci.slabIdx,
			objectOffset: ci.objectOffset,
		}
		ci.offset += chunkLen
		ci.objectOffset += chunkLen
		if ci.offset >= uint64(slab.Length) {
			ci.offset = 0
			ci.slabIdx++
		}
		ci.remaining -= chunkLen
		ci.chunkSize = min(ci.chunkSize*2, maxChunkSize)
		return result, true
	}
	return chunkSlab{}, false
}

type recoveredChunk struct {
	shards   [][]byte
	skip     int
	writeLen int
}

func (s *SDK) recoverChunk(ctx context.Context, hc hostClient, chunk slabs.SlabSlice, slabIndex, seq int, popped *changeCounter, limiter *inflightLimiter, hostTimeout time.Duration, onProgress func(ShardProgress), onFailure func(ShardFailure)) (recoveredChunk, error) {
	shards, err := s.downloadSlab(ctx, hc, chunk, slabIndex, seq, popped, limiter, hostTimeout, onProgress, onFailure)
	if err != nil {
		return recoveredChunk{}, fmt.Errorf("failed to download slab: %w", err)
	}

	// decrypt shards
	counter := chunk.Offset / (proto4.LeafSize * uint32(chunk.MinShards))
	var nonce [24]byte
	for i, shard := range shards {
		if shard == nil {
			continue
		}
		nonce[0] = byte(i)
		c, _ := chacha20.NewUnauthenticatedCipher(chunk.EncryptionKey[:], nonce[:])
		c.SetCounter(counter)
		c.XORKeyStream(shard, shard)
	}

	// reconstruct data shards
	enc, err := reedsolomon.New(int(chunk.MinShards), len(shards)-int(chunk.MinShards))
	if err != nil {
		return recoveredChunk{}, fmt.Errorf("failed to create reedsolomon coder: %w", err)
	}
	if err := enc.ReconstructData(shards); err != nil {
		return recoveredChunk{}, fmt.Errorf("failed to reconstruct data shards: %w", err)
	}

	return recoveredChunk{
		shards:   shards[:int(chunk.MinShards)],
		skip:     int(chunk.Offset) % (proto4.LeafSize * int(chunk.MinShards)),
		writeLen: int(chunk.Length),
	}, nil
}

// slabCipherStream returns the cipher stream that decrypts the given chunk's
// data, returning ErrUnsupportedSlabVersion for versions this SDK cannot
// decrypt. It is the single source of truth for which slab versions are
// supported.
func slabCipherStream(dataKey *[32]byte, chunk chunkSlab) (cipher.Stream, error) {
	switch chunk.slab.Version {
	case 0:
		return newV0CipherStream(dataKey, chunk.objectOffset), nil
	case 1:
		return newV1CipherStream(dataKey, (*[32]byte)(&chunk.slab.EncryptionKey), uint64(chunk.slab.Offset)), nil
	default:
		return nil, fmt.Errorf("%w: %d", slabs.ErrUnsupportedSlabVersion, chunk.slab.Version)
	}
}

// validateSlabVersions rejects slabs this SDK cannot decrypt so downloads fail
// fast, before any sectors are fetched.
func validateSlabVersions(dataKey *[32]byte, ss []slabs.SlabSlice) error {
	for i, slab := range ss {
		if _, err := slabCipherStream(dataKey, chunkSlab{slab: slab}); err != nil {
			return fmt.Errorf("slab %d: %w", i, err)
		}
	}
	return nil
}

// chunkResult is the decrypted plaintext of a chunk, or the error that
// prevented recovery.
type chunkResult struct {
	index   int
	data    []byte // pooled; returned via bufs.put once consumed
	err     error
	release func() // frees the chunk's limiter permit once consumed
}

// chunkDownloader recovers and decrypts chunks concurrently and yields their
// plaintext in order via nextChunk. Each chunk recovers in its own goroutine
// (chacha20 is seekable, so decryption parallelizes); nextChunk reorders the
// results, buffering ready chunks so a straggler never idles the other slots.
// A recovery error cancels the context but is reported as context.Cause, not a
// bare context.Canceled.
type chunkDownloader struct {
	s           *SDK
	ctx         context.Context
	cancel      context.CancelCauseFunc
	key         *[32]byte
	hc          hostClient // host client for this download
	hostTimeout time.Duration
	onProgress  func(ShardProgress)
	onFailure   func(ShardFailure)
	bufs        *chunkBufPool
	chunks      *chunkIter

	// popped counts how many chunks the reader has taken. each chunk task uses
	// it to tell how close it is to the read head.
	popped *changeCounter

	limiter *inflightLimiter // adapts the number of concurrent chunk recoveries
	results chan chunkResult // recovered chunks, in completion order

	once sync.Once
	done chan struct{} // closed once the dispatcher and all chunk goroutines exit

	// consumer state, owned by the nextChunk caller
	next      int                 // index of the next chunk to yield
	completed map[int]chunkResult // out-of-order results awaiting their turn
	err       error               // terminal error, cached for repeat nextChunk calls
}

// chunkBufPool pools full-size plaintext buffers reused across chunk downloads,
// hiding the [maxChunkSize]byte-array/slice conversion behind get and put.
type chunkBufPool struct {
	pool sync.Pool
}

func newChunkBufPool() *chunkBufPool {
	return &chunkBufPool{pool: sync.Pool{New: func() any { return new([maxChunkSize]byte) }}}
}

// get returns a buffer of length n backed by a full [maxChunkSize]byte array.
func (p *chunkBufPool) get(n int) []byte {
	return p.pool.Get().(*[maxChunkSize]byte)[:n]
}

// put returns a buffer previously obtained from get to the pool.
func (p *chunkBufPool) put(buf []byte) {
	p.pool.Put((*[maxChunkSize]byte)(buf[:maxChunkSize]))
}

// newChunkDownloader builds a chunkDownloader; the caller launches its
// dispatcher via start.
func newChunkDownloader(ctx context.Context, cancel context.CancelCauseFunc, s *SDK, hc hostClient, key *[32]byte, ss []slabs.SlabSlice, do downloadOption) *chunkDownloader {
	// the controller samples sector reads but limits chunk recoveries, and each
	// recovery issues about MinShards reads, so scale its window accordingly
	scale := 1
	if len(ss) > 0 {
		scale = int(ss[0].MinShards)
	}
	return &chunkDownloader{
		s:           s,
		ctx:         ctx,
		cancel:      cancel,
		key:         key,
		hc:          hc,
		hostTimeout: do.hostTimeout,
		onProgress:  do.onProgress,
		onFailure:   do.onFailure,
		bufs:        newChunkBufPool(),
		chunks:      newChunkIter(ss, do.offset, do.length),
		popped:      newChangeCounter(0),
		limiter:     newInflightLimiter(initialDownloadInflight, minDownloadInflight, do.maxBufferedChunks, scale, s.log),
		results:     make(chan chunkResult, do.maxBufferedChunks),
		done:        make(chan struct{}),
		completed:   make(map[int]chunkResult),
	}
}

func (c *chunkDownloader) start() {
	c.once.Do(func() { go c.run() })
}

// run walks chunks in order and admits each at the controller's current limit.
// The permit is held until the reader consumes the result, bounding buffered
// memory as well as active recovery. The first chunk is recovered synchronously
// for fast TTFB, so its host reads never queue behind later chunks.
func (c *chunkDownloader) run() {
	var wg sync.WaitGroup
	defer close(c.done)
	defer close(c.results)
	defer wg.Wait()
	for index := 0; ; index++ {
		// bail out promptly if the download was cancelled
		if c.ctx.Err() != nil {
			return
		}
		chunk, ok := c.chunks.next()
		if !ok {
			return
		}
		release, ok := c.limiter.acquire(c.ctx)
		if !ok {
			return
		}
		if index == 0 {
			c.deliverChunk(index, chunk, release)
			continue
		}
		wg.Go(func() {
			c.deliverChunk(index, chunk, release)
		})
	}
}

// deliverChunk recovers and decrypts one chunk and hands its result off along
// with the permit the reader releases once it consumes it. If the download was
// cancelled first, the permit and the pooled buffer are released here instead.
func (c *chunkDownloader) deliverChunk(index int, chunk chunkSlab, release func()) {
	data, err := c.recoverAndDecrypt(index, chunk)
	if err != nil {
		// surface the error promptly via the cause instead of
		// waiting behind slower in-order chunks; first cause wins.
		c.cancel(err)
	}
	select {
	case c.results <- chunkResult{index: index, data: data, err: err, release: release}:
	case <-c.ctx.Done():
		release()
		if data != nil {
			c.bufs.put(data)
		}
	}
}

// recoverAndDecrypt recovers a chunk into a pooled buffer and decrypts it in
// place with the cipher stream for its slab version, so chunks decrypt
// independently.
func (c *chunkDownloader) recoverAndDecrypt(seq int, chunk chunkSlab) ([]byte, error) {
	stream, err := slabCipherStream(c.key, chunk)
	if err != nil {
		return nil, err
	}
	rc, err := c.s.recoverChunk(c.ctx, c.hc, chunk.slab, chunk.slabIdx, seq, c.popped, c.limiter, c.hostTimeout, c.onProgress, c.onFailure)
	if err != nil {
		return nil, err
	}
	out := c.bufs.get(rc.writeLen)
	if err := stripedJoin(out, rc.shards, rc.skip); err != nil {
		c.bufs.put(out)
		return nil, err
	}
	stream.XORKeyStream(out, out)
	return out, nil
}

// nextChunk blocks until the next chunk's plaintext is ready and returns it in
// order, io.EOF once all chunks are yielded. Hand the buffer to c.bufs.put when done.
func (c *chunkDownloader) nextChunk() ([]byte, error) {
	if c.err != nil {
		return nil, c.err
	}
	c.start()
	c.popped.add(1) // the chunk being awaited is now the read head
	for {
		if r, ok := c.completed[c.next]; ok {
			delete(c.completed, c.next)
			r.release()
			if r.err != nil {
				return nil, c.fail(r.err)
			}
			c.next++
			return r.data, nil
		}
		r, ok := <-c.results
		if !ok {
			// dispatcher exited: nil cause means it finished cleanly, else cancelled
			if c.err = context.Cause(c.ctx); c.err == nil {
				c.err = io.EOF
				c.cancel(nil)
			}
			return nil, c.err
		}
		c.completed[r.index] = r
	}
}

// fail records the download's terminal error, preferring the cancellation
// cause over a bare context.Canceled, and reaps the download goroutines.
func (c *chunkDownloader) fail(err error) error {
	c.err = err
	if errors.Is(err, context.Canceled) {
		if cause := context.Cause(c.ctx); cause != nil {
			c.err = cause
		}
	}
	c.close()
	return c.err
}

// close cancels the download and waits for its goroutines to exit. Outstanding
// result buffers and limiter permits become unreachable with the downloader.
func (c *chunkDownloader) close() {
	c.cancel(nil)
	// ensure the dispatcher was launched so done is guaranteed to close; if it
	// never ran, run observes the cancelled context and exits immediately.
	c.start()
	<-c.done
}

func (s *SDK) fetchHosts(ctx context.Context) (all []hosts.HostInfo, _ error) {
	const batchSize = 100

	var exhausted bool
	for offset := 0; !exhausted; offset += batchSize {
		batch, err := s.app.Hosts(ctx, s.appKey, api.WithOffset(offset), api.WithLimit(batchSize))
		if err != nil {
			return nil, fmt.Errorf("failed to fetch hosts from indexer: %w", err)
		} else if len(batch) < batchSize {
			exhausted = true
		}
		all = append(all, batch...)
	}

	return all, nil
}

func (s *SDK) refreshHosts(ctx context.Context, forceWarmup bool) error {
	// fetch all hosts
	allHosts, err := s.fetchHosts(ctx)
	if err != nil {
		return err
	}

	// count GFU hosts for logging
	var gfuCount int
	for _, host := range allHosts {
		if host.GoodForUpload {
			gfuCount++
		}
	}

	// update the hosts cache
	added := s.hostsCache.updateHosts(allHosts)
	s.log.Debug("hosts refreshed", zap.Int("hosts", len(allHosts)), zap.Int("new", len(added)), zap.Int("goodForUpload", gfuCount))

	// warmup all hosts if force is set
	if forceWarmup {
		hks := make([]types.PublicKey, len(allHosts))
		for i, host := range allHosts {
			hks[i] = host.PublicKey
		}
		return s.warmConnections(ctx, hks)
	}

	// otherwise warm up newly added GFU hosts if there are any
	if len(added) > 0 {
		gfu := make([]types.PublicKey, 0, len(added))
		for _, host := range added {
			if host.GoodForUpload {
				gfu = append(gfu, host.PublicKey)
			}
		}
		if len(gfu) > 0 {
			return s.warmConnections(ctx, gfu)
		}
	}

	return nil
}

func (s *SDK) warmConnections(ctx context.Context, hks []types.PublicKey) error {
	var warmed atomic.Uint64

	var wg sync.WaitGroup
	sema := make(chan struct{}, 15)
	for _, hk := range hks {
		select {
		case <-ctx.Done():
			return nil
		case sema <- struct{}{}:
		}

		tCtx, tCancel, err := s.tg.AddContext(ctx)
		if err != nil {
			return err
		}

		wg.Add(1)
		go func(ctx context.Context, hk types.PublicKey) {
			defer func() {
				tCancel()
				wg.Done()
				<-sema
			}()
			_, timedOut, err := timedAttempt(ctx, time.Second, func(ctx context.Context) error {
				_, err := s.hosts.Prices(ctx, hk)
				return err
			})

			if err == nil {
				warmed.Add(1)
			} else if timedOut {
				// a prices RPC carries no bulk data, so a stalled one says
				// nothing about throughput. only the failure rate, which
				// decays, holds the warmup against the host
				s.hosts.AddFailedRPC(hk)
			}
		}(tCtx, hk)
	}

	// wait for all warmups to complete
	wg.Wait()

	s.log.Debug("warmed up hosts", zap.Uint64("n", warmed.Load()))
	return nil
}

// sectorRegion returns the offset and length of the sector region that must be
// downloaded in order to recover the data referenced by the slice.
func sectorRegion(ss slabs.SlabSlice) (offset, length uint64) {
	minChunkSize := proto4.LeafSize * uint32(ss.MinShards)
	start := (ss.Offset / minChunkSize) * proto4.LeafSize
	end := ((ss.Offset + ss.Length) / minChunkSize) * proto4.LeafSize
	if (ss.Offset+ss.Length)%minChunkSize != 0 {
		end += proto4.LeafSize
	}
	return uint64(start), uint64(end - start)
}

// timeoutReporter is the optional method the production host client uses to
// demote a host and record the worst-case throughput a deadline implies. It
// is not part of [HostClient]: adding it there would break existing
// implementers. A wrapper that does not declare the method is demoted through
// AddFailedRPC instead, which records no throughput sample.
type timeoutReporter interface {
	AddTimedOutRPC(hostKey types.PublicKey, write bool, bytes uint64, elapsed time.Duration)
}

// reportHostTimeout records a deadline the attempt reached on its own. The
// production client gets a throughput sample; any other HostClient is demoted
// through AddFailedRPC so existing wrappers keep observing the failure.
func reportHostTimeout(client hostClient, hostKey types.PublicKey, write bool, n uint64, elapsed time.Duration) {
	if r, ok := client.(timeoutReporter); ok {
		r.AddTimedOutRPC(hostKey, write, n, elapsed)
		return
	}
	client.AddFailedRPC(hostKey)
}

// timedAttempt runs fn against a single host under its own timeout, reporting
// how long fn took and whether it reached that deadline rather than one
// inherited from ctx. Only the caller that owns the deadline can tell a host
// that stalled from a caller that cancelled, so the verdict is taken here,
// while the attempt context is still the freshest thing that cancelled.
func timedAttempt(ctx context.Context, timeout time.Duration, fn func(ctx context.Context) error) (time.Duration, bool, error) {
	attemptCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	start := time.Now()
	err := fn(attemptCtx)
	elapsed := time.Since(start)
	timedOut := err != nil && errors.Is(attemptCtx.Err(), context.DeadlineExceeded) && ctx.Err() == nil
	return elapsed, timedOut, err
}

// writeSector uploads a single sector to a host with the given timeout, also
// reporting whether the write reached that deadline. See [timedAttempt].
func writeSector(ctx context.Context, client hostClient, accountKey types.PrivateKey, hostKey types.PublicKey, data []byte, timeout time.Duration) (types.Hash256, bool, error) {
	var root types.Hash256
	_, timedOut, err := timedAttempt(ctx, timeout, func(ctx context.Context) error {
		result, err := client.WriteSector(ctx, accountKey, hostKey, data)
		root = result.Root
		return err
	})
	return root, timedOut, err
}

// WithRedundancy sets the number of data and parity shards for the upload.
// The number of shards must be at least 2x redundancy:
// `(dataShards + parityShards) / dataShards >= 2`.
func WithRedundancy(dataShards, parityShards uint8) UploadOption {
	return func(uo *uploadOption) {
		uo.dataShards = dataShards
		uo.parityShards = parityShards
	}
}

// WithUploadMaxBufferedSlabs sets the maximum number of fully encoded slabs
// held in memory. Upload concurrency adapts to network conditions up to that
// ceiling. Each slab uses (dataShards+parityShards) * 4 MiB; zero uses the
// default, roughly 10% of the memory available to the process.
func WithUploadMaxBufferedSlabs(maxBufferedSlabs int) UploadOption {
	return func(uo *uploadOption) {
		uo.maxBufferedSlabs = maxBufferedSlabs
	}
}

// WithUploadHostDropouts reports each host removed from the usable set for
// an upload, including the classified reason. The callback may run
// concurrently and must return quickly.
func WithUploadHostDropouts(fn func(HostDropout)) UploadOption {
	return func(uo *uploadOption) {
		uo.onHostDropout = fn
	}
}

// WithUploadProgress sets a callback that is invoked for each shard that
// completes uploading successfully. Callers should keep the callback short or
// hand off work to a goroutine. The callback may be called concurrently.
func WithUploadProgress(fn func(ShardProgress)) UploadOption {
	return func(uo *uploadOption) {
		uo.onProgress = fn
	}
}

// WithDownloadHostTimeout sets the timeout for reading sectors
// from individual hosts. The default is 60 seconds.
func WithDownloadHostTimeout(timeout time.Duration) DownloadOption {
	return func(do *downloadOption) {
		do.hostTimeout = timeout
	}
}

// WithDownloadMaxBufferedChunks sets the maximum number of chunks held in
// memory. Download concurrency adapts to network conditions up to that ceiling.
// Each chunk uses up to 1 MiB; zero uses the default, roughly 10% of the memory
// available to the process.
func WithDownloadMaxBufferedChunks(maxBufferedChunks int) DownloadOption {
	return func(do *downloadOption) {
		do.maxBufferedChunks = maxBufferedChunks
	}
}

// WithDownloadProgress sets a callback that is invoked for shard downloads
// that complete successfully before the chunk download finishes, i.e. for up
// to MinShards successful shard downloads per chunk. Callers should keep the
// callback short or hand off work to a goroutine. The callback may be called
// concurrently.
func WithDownloadProgress(fn func(ShardProgress)) DownloadOption {
	return func(do *downloadOption) {
		do.onProgress = fn
	}
}

// WithDownloadShardFailures sets a callback invoked for every failed shard
// read, classified by [ShardFailureKind]. Unlike WithDownloadProgress this
// fires for every failure, including the one that finally exhausts a slab's
// candidate hosts. Callers should keep the callback short or hand off work
// to a goroutine. The callback may be called concurrently.
func WithDownloadShardFailures(fn func(ShardFailure)) DownloadOption {
	return func(do *downloadOption) {
		do.onFailure = fn
	}
}

// WithDownloadRange sets the byte range to download from the object. The range
// is clamped to the object size: if offset+length exceeds the object size, only
// the available bytes are returned. If offset is at or beyond the end, or
// length is zero, the returned reader yields no data.
func WithDownloadRange(offset, length uint64) DownloadOption {
	return func(do *downloadOption) {
		do.offset = offset
		do.length = length
	}
}

// An Option configures the SDK.
type Option func(*SDK)

// WithHostClient wraps the SDK's host transport. The wrapper can observe a
// write starting on a host (PickWrite), a failed host RPC (AddFailedRPC), and
// the release of a write slot. Upload progress reports only successful shard
// transfers and names only the host that finished each shard, so a host that
// failed and was replaced does not appear there.
//
// fn receives the SDK's host client and must return a client that delegates
// to it. Returning the argument unchanged leaves the transport as it is. The
// wrapper is applied after the client is built, so it observes writes and
// does not choose how hosts are reached. A wrapper that also implements
// AddTimedOutRPC receives deadline samples; otherwise those attempts are
// reported through AddFailedRPC.
func WithHostClient(fn func(HostClient) HostClient) Option {
	return func(s *SDK) {
		if fn == nil {
			return
		}
		s.wrapHosts = fn
	}
}

// WithLogger sets the logger for the SDK. The default is to not log anything.
func WithLogger(log *zap.Logger) Option {
	return func(s *SDK) {
		s.log = log
	}
}

// WithHostRanking enables ordering hosts by the ranks indexd publishes for them:
// R1 (egress: cheapest + fastest) for downloads, R2 (ingress: fastest to write)
// for uploads. Failure rate still sorts first; ranks only break ties among hosts
// with the same failure history, and hosts with no published rank fall through to
// the throughput ordering.
//
// The rank ordering exists in client/v2 behind the Provider.Q1/Q2 switches,
// which default off. Nothing in this SDK ever set them, so the ranks the server
// publishes were fetched and ignored. This option is how a caller opts in.
func WithHostRanking() Option {
	return func(s *SDK) {
		s.rankHosts = true
	}
}

func initSDK(appKey types.PrivateKey, app appClient, opts ...Option) (*SDK, error) {
	sdk := &SDK{
		appKey:     appKey,
		app:        app,
		hostsCache: newHostCache(),

		tg:  threadgroup.New(),
		log: zap.NewNop(), // no logging by default
	}
	for _, opt := range opts {
		opt(sdk)
	}

	// create the host client
	prov := client.NewProvider(sdk.hostsCache)
	if sdk.rankHosts {
		prov.Q1, prov.Q2 = true, true
	}
	sdk.hosts = client.New(prov, sdk.log.Named("client"))
	// Apply WithHostClient after the transport exists, so the wrapper receives
	// a fully configured client.
	if sdk.wrapHosts != nil {
		if wrapped := sdk.wrapHosts(sdk.hosts); wrapped != nil {
			sdk.hosts = wrapped
		}
	}

	// newHosts builds the host client Download uses for one object's hosts.
	// It defaults to a real client over that store, wrapped the same way as
	// the write client above.
	if sdk.newHosts == nil {
		sdk.newHosts = func(store *hostCache) hostClient {
			prov := client.NewProvider(store)
			if sdk.rankHosts {
				prov.Q1, prov.Q2 = true, true
			}
			hc := hostClient(client.New(prov, sdk.log.Named("client")))
			if sdk.wrapHosts != nil {
				if wrapped := sdk.wrapHosts(hc); wrapped != nil {
					hc = wrapped
				}
			}
			return hc
		}
	}

	// Hosts are not fetched here, and nothing refreshes them in the background.
	// The cache starts empty. Upload and UploadPacked fill it at the start of
	// each write. Download does not read it.

	return sdk, nil
}
