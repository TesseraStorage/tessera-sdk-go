package postgres

import (
	"context"
	"encoding/binary"
	"fmt"

	"go.sia.tech/core/types"
)

// TryAdvisoryLockContract attempts to acquire a session-level Postgres
// advisory lock keyed by contractID. This is the cross-process fence
// between Indexd's formation/renewal/pin/prune paths and fundingd's
// account-funding path (customer and, per the 2026-11-29 decision, service
// accounts) ever touching the same contract's revision concurrently.
// Neither side's in-process ContractLocker/TryLockContract is visible to
// the other process -- this lock is.
//
// Non-blocking (uses pg_try_advisory_lock, not pg_advisory_lock): ok=false
// means some other locker already holds it right now. Callers should treat
// that exactly like an in-process lock miss -- skip this contract and let
// the next maintenance pass try again, never block/wait on it, to avoid a
// cross-process stall.
//
// Session-level advisory locks are tied to the physical connection that
// took them, so a dedicated connection is held (not returned to the pool)
// for the lock's entire lifetime -- which, for callers like pruneContract,
// spans that whole function's other store calls, not just the lock moment.
// Acquired from Store.advisoryLockPool, a small pool dedicated to exactly
// this: sharing the general "api" pool here deadlocked in testing
// (TestContractPruning) once a held advisory-lock connection and that same
// function's own other queries both wanted a connection from the same
// small pool at once.
//
// unlock must be called exactly once when the caller is done, regardless
// of ok -- callers should always use the pattern:
//
//	unlock, ok, err := s.TryAdvisoryLockContract(ctx, id)
//	if err != nil { ... }
//	if !ok { /* skip */ }
//	defer unlock(ctx)
func (s *Store) TryAdvisoryLockContract(ctx context.Context, contractID types.FileContractID) (unlock func(context.Context) error, ok bool, err error) {
	conn, err := s.advisoryLockPool.Acquire(ctx)
	if err != nil {
		return nil, false, fmt.Errorf("failed to acquire connection for advisory lock: %w", err)
	}

	key1, key2 := advisoryLockKeys(contractID)
	if err := conn.QueryRow(ctx, "SELECT pg_try_advisory_lock($1, $2)", key1, key2).Scan(&ok); err != nil {
		conn.Release()
		return nil, false, fmt.Errorf("failed to acquire advisory lock: %w", err)
	}
	if !ok {
		conn.Release()
		return func(context.Context) error { return nil }, false, nil
	}

	unlocked := false
	return func(ctx context.Context) error {
		defer conn.Release()
		if unlocked {
			return nil
		}
		unlocked = true
		var released bool
		if err := conn.QueryRow(ctx, "SELECT pg_advisory_unlock($1, $2)", key1, key2).Scan(&released); err != nil {
			return fmt.Errorf("failed to release advisory lock: %w", err)
		}
		return nil
	}, true, nil
}

// advisoryLockKeys derives the two int32 keys pg_advisory_lock/
// pg_try_advisory_lock(key1, key2) need from a contract ID, by splitting
// its first 8 bytes. types.FileContractID is a content hash, not a
// sequential ID, so this is effectively a 64-bit truncation of the ID
// rather than a real hash -- collisions are possible in principle but the
// cost of a false-positive "contract busy" (skip, retry next pass) is low,
// and a false negative (two different contracts sharing a lock) is not
// possible since both key1 and key2 must match.
func advisoryLockKeys(contractID types.FileContractID) (key1, key2 int32) {
	return int32(binary.BigEndian.Uint32(contractID[:4])), int32(binary.BigEndian.Uint32(contractID[4:8]))
}
