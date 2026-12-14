package slabs

import (
	"sync"
	"time"

	proto "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
)

// Sonnet packet "indexd-repair-extraction" (2026-11-20): RepairEvent and
// RepairRecorder used to live in package repairmeter. They moved here so a
// RemoteMigrator (this package) can buffer and report them to the primary
// without creating an import cycle -- repairmeter already imports slabs (it
// decorates slabs.HostClient), so slabs cannot import repairmeter back.
// repairmeter keeps `type RepairEvent = slabs.RepairEvent` and
// `type RepairRecorder = slabs.RepairRecorder` aliases so every existing
// caller (repaircost.Sink, cmd/indexd/run.go) keeps compiling unchanged --
// this is a pure relocation, the field set and semantics are identical to
// before.

// RepairEvent is one priced RPC in a repair sequence. Currencies stay as
// types.Currency here and are converted to exact decimal strings at the sink
// -- never through a float.
type RepairEvent struct {
	SequenceID string
	// Cause is the comma-joined set of causes (lost, bad_host, bad_contract)
	// among the current sequence's required shards -- a SET because egress
	// RPCs can serve reconstruction of multiple shards with different causes
	// at once.
	Cause     string
	Direction string // "egress" (ReadSector) or "ingress" (WriteSector)
	HostKey   types.PublicKey
	ShardRoot string
	Usage     proto.Usage
	Bytes     uint64
	Elapsed   time.Duration
	OK        bool
	Err       string
	// Note records HOW the figure was obtained when it was not the client's
	// own: on a failed RPC the client returns an empty Usage even though the
	// host already debited, so the amount is reconstructed from the host's
	// price schedule and said so here.
	Note string
}

// RepairRecorder receives one event per priced RPC.
//
// IT MUST NOT BLOCK. Recording is subordinate to the repair, always: a full
// buffer must drop the event and count the drop, never slow a migration
// down.
type RepairRecorder interface {
	RecordRepair(RepairEvent)
}

// RepairEventBuffer is a RepairRecorder that holds events in memory instead
// of persisting them. A RemoteMigrator has no database connection (that is
// the point of the remote worker: it never touches the primary's Postgres),
// so it cannot write repair-cost rows itself. Instead its HostClient is
// wrapped with this buffer (via repairmeter.WithRepairRecorder, supplied by
// the caller through WithRemoteHostWrapper) and RemoteMigrator periodically
// drains it and reports the events to the primary's admin API
// (ReportRepairEvents), which forwards them into its own repaircost.Sink --
// the same sink, same fleet.repair_events rows, a local migration produces.
//
// Never blocks: Record appends under a mutex, which is held only for the
// append itself (no I/O), so it cannot stall the ReadSector/WriteSector call
// it is observing.
type RepairEventBuffer struct {
	mu     sync.Mutex
	events []RepairEvent
}

// NewRepairEventBuffer returns an empty RepairEventBuffer.
func NewRepairEventBuffer() *RepairEventBuffer {
	return &RepairEventBuffer{}
}

// RecordRepair implements RepairRecorder.
func (b *RepairEventBuffer) RecordRepair(ev RepairEvent) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.events = append(b.events, ev)
}

// Drain returns every buffered event and empties the buffer.
func (b *RepairEventBuffer) Drain() []RepairEvent {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.events) == 0 {
		return nil
	}
	events := b.events
	b.events = nil
	return events
}
