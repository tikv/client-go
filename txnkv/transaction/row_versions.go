// Copyright 2026 TiKV Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package transaction

import (
	"context"
	"maps"
	"slices"
	"sync"

	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	tikverr "github.com/tikv/client-go/v2/error"
	"github.com/tikv/client-go/v2/internal/unionstore"
	"github.com/tikv/client-go/v2/metrics"
)

// RowVersions tracks the row versions SQL used to compute mutations.
// The statement map holds inputs for the current attempt. The committed map
// holds inputs from successful statements for later statements and prewrite.
// A pipelined flush owns the inputs for its batch across RPC retries.
type RowVersions struct {
	startTS              uint64
	mu                   sync.Mutex
	committed, statement versionMap
	undo                 []string // keys first committed after the first savepoint
	// Only the immutable batch is visible to Flush RPCs and their retries.
	flushing  flushVersions
	isRowKey  func([]byte) bool
	locks     map[string]rowLockAttempt
	lockBytes uint64
	onChange  func()
}

// Estimate map storage at half occupancy, plus the owned key bytes. Go maps
// do not expose their actual allocation size.
const (
	versionEntryBytes = 2 * (16 + 8)  // string header and timestamp
	lockEntryBytes    = 2 * (16 + 16) // string header and rowLockAttempt
)

type versionMap struct {
	entries map[string]uint64
	bytes   uint64
}

// When a flush takes the whole version map, pending points to the map that
// should receive inputs SQL read ahead for a later batch.
type flushVersions struct {
	versionMap
	db      *unionstore.MemDB
	pending *versionMap
	unused  int // owned by the worker until Flush or FlushWait joins it
}

func (f *flushVersions) hasWrite(key []byte) bool {
	if _, err := f.db.GetLocal(context.Background(), key); err == nil {
		return true
	}
	flags, _ := f.db.GetFlags(key)
	return flags.HasLocked()
}

// The worker may still be counting inputs when SQL finishes a statement.
// Read only the immutable buffer and map here.
func (f *flushVersions) restoreReadAhead() {
	for key, ts := range f.entries {
		if !f.hasWrite([]byte(key)) {
			f.pending.add(key, ts)
		}
	}
	f.pending = nil
}

func (v *versionMap) add(key string, ts uint64) {
	if v.entries == nil {
		v.entries = make(map[string]uint64)
	}
	v.entries[key] = ts
	v.bytes += uint64(len(key) + versionEntryBytes)
}

func (v *versionMap) remove(key string) {
	delete(v.entries, key)
	v.bytes -= uint64(len(key) + versionEntryBytes)
	if len(v.entries) == 0 {
		*v = versionMap{}
	}
}

func (r *RowVersions) mem() uint64 {
	if r == nil {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.statement.bytes + r.committed.bytes + r.flushing.bytes + r.lockBytes + uint64(cap(r.undo))*16
}

// Only notify the session from the foreground, outside the version mutex.
func (r *RowVersions) unlockAndNotify() {
	r.mu.Unlock()
	if r.onChange != nil {
		r.onChange()
	}
}

type rowLockState uint8

const (
	lockSent rowLockState = iota
	lockVersionKnown
	lockAmbiguous
)

// Lock attempts survive SQL rollback because TiKV may still hold the lock.
type rowLockAttempt struct {
	state    rowLockState
	commitTS uint64
}

func (r *RowVersions) lookup(key []byte) (uint64, bool) {
	if ts, ok := r.statement.entries[string(key)]; ok {
		return ts, true
	}
	// A read-ahead input still belongs to SQL while the buffer is in flight.
	if f := &r.flushing; f.pending != nil {
		if ts, ok := f.entries[string(key)]; ok && !f.hasWrite(key) {
			return ts, true
		}
	}
	ts, ok := r.committed.entries[string(key)]
	return ts, ok
}

// Observe records the version read by SQL. A missing entry requests no check.
// An entry with timestamp zero requires the row to be absent.
func (r *RowVersions) Observe(key []byte, ts uint64) error {
	r.mu.Lock()
	if prev, ok := r.lookup(key); ok {
		r.mu.Unlock()
		if prev != ts {
			metrics.RowVersionLocalMismatch.Inc()
			return tikverr.NewErrWriteConflictWithArgs(r.startTS, 0, ts, key, kvrpcpb.WriteConflict_ExpectedCommitTsMismatch)
		}
		return nil
	}
	r.statement.add(string(key), ts)
	r.unlockAndNotify()
	return nil
}

// FinishStatement discards a failed statement's inputs. On success, a non-nil
// participates filter keeps only rows written or locked by the transaction.
// Pipelined DML moves inputs to their flush batch separately.
func (r *RowVersions) FinishStatement(commit bool, participates func([]byte) bool) {
	r.mu.Lock()
	if f := &r.flushing; f.pending == &r.statement {
		// A flush that finishes later must not restore read-ahead inputs
		// into r.statement after the next statement has reused it.
		switch {
		case !commit:
			f.pending = nil
		case participates != nil:
			f.restoreReadAhead()
		default:
			f.pending = &r.committed
		}
	}
	if len(r.statement.entries) == 0 {
		r.mu.Unlock()
		return
	}
	defer r.unlockAndNotify()
	stmt := r.statement
	r.statement = versionMap{}
	if !commit {
		return
	}
	n := len(stmt.entries)
	if participates != nil {
		for k := range stmt.entries {
			if !participates([]byte(k)) {
				stmt.remove(k)
			}
		}
	}
	if r.undo != nil {
		r.undo = slices.Grow(r.undo, len(stmt.entries))
		r.undo = slices.AppendSeq(r.undo, maps.Keys(stmt.entries))
	}
	if r.committed.entries == nil {
		stmt.compact(n)
		r.committed = stmt
	} else {
		maps.Copy(r.committed.entries, stmt.entries)
		r.committed.bytes += stmt.bytes
	}
}

// Savepoint records a position in the append-only history. Observe never
// replaces a committed input, so rollback only needs the newly added keys.
func (r *RowVersions) Savepoint() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.undo == nil {
		r.undo = []string{}
	}
	return len(r.undo)
}

// ReleaseSavepoints discards rollback history once no saved position is live.
// Committed inputs and lock attempts still belong to the transaction.
func (r *RowVersions) ReleaseSavepoints() {
	r.mu.Lock()
	r.undo = nil
	r.unlockAndNotify()
}

// Restore discards later inputs without forgetting lock attempts.
func (r *RowVersions) Restore(pos int) {
	r.mu.Lock()
	defer r.unlockAndNotify()
	n := len(r.committed.entries)
	for _, k := range r.undo[pos:] {
		r.committed.remove(k)
	}
	r.committed.compact(n)
	// Release a long discarded suffix without copying a large prefix on every rollback.
	r.undo = slices.Delete(r.undo, pos, len(r.undo))
	if cap(r.undo) >= 2*pos {
		r.undo = slices.Clone(r.undo)
	}
	r.statement = versionMap{}
}

// Deleting entries does not shrink the backing map. Rebuild it if the
// surviving entries no longer cover its allocation at half occupancy.
func (v *versionMap) compact(before int) {
	if n := len(v.entries); n > 0 && n*2 < before {
		entries := make(map[string]uint64, n)
		maps.Copy(entries, v.entries)
		v.entries = entries
	}
}

// Count a buffered input once, before mutations are split or retried.
func (r *RowVersions) countFlushInput(key []byte) {
	if r.isRowKey != nil && !r.isRowKey(key) {
		return
	}
	if _, ok := r.flushing.entries[string(key)]; ok {
		r.flushing.unused--
	}
}

// Pipelined DML can write the same key in the next batch while a Flush is
// still in flight. Move versions with the buffer so retries use the original inputs.
func (r *RowVersions) switchFlushBuffer(db *unionstore.MemDB) {
	r.mu.Lock()
	defer r.mu.Unlock()
	f := &r.flushing
	// Once the worker finishes, unused entries may belong to rows SQL read
	// ahead for a later batch. Skip the scan if this batch used every version.
	if f.pending != nil && f.unused > 0 {
		f.restoreReadAhead()
	}
	*f = flushVersions{}
	if db == nil {
		return
	}
	total := len(r.statement.entries) + len(r.committed.entries)
	for _, src := range []*versionMap{&r.statement, &r.committed} {
		n := len(src.entries)
		if n == 0 {
			continue
		}
		// Moving a single map avoids a copy. Limit its size to the buffer's
		// key count so a small flush cannot trigger a scan of a large read-ahead set.
		if n == total && n <= db.Len() {
			*f = flushVersions{versionMap: *src, db: db, pending: src, unused: n}
			*src = versionMap{}
			return
		}
		// Bound work by this buffer for large read-ahead sets. Mixed inputs
		// also stay in their respective maps until consumed.
		it := db.IterWithFlags(nil, nil)
		for ; it.Valid(); _ = it.Next() {
			if ts, ok := src.entries[string(it.Key())]; ok && (it.HasValue() || it.Flags().HasLocked()) {
				key := string(it.Key())
				f.add(key, ts)
				src.remove(key)
			}
		}
		it.Close()
		src.compact(n)
	}
}

// Retries read the same immutable batch, even if SQL reuses the key.
func (r *RowVersions) expectedFlushRowVersion(key []byte) *kvrpcpb.ExpectedRowVersion {
	if r == nil {
		return nil
	}
	if ts, ok := r.flushing.entries[string(key)]; ok {
		return &kvrpcpb.ExpectedRowVersion{CommitTs: ts}
	}
	return nil
}

// expectedRowVersion uses the SQL input even if locking returned a newer row.
// With SkipIfLocked set, TiKV still needs that version if the lock is missing.
func (r *RowVersions) expectedRowVersion(key []byte, allowSkip bool) *kvrpcpb.ExpectedRowVersion {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	ts, ok := r.lookup(key)
	if !ok {
		return nil
	}
	lock := r.locks[string(key)]
	return &kvrpcpb.ExpectedRowVersion{
		CommitTs:     ts,
		SkipIfLocked: allowSkip && lock.state == lockVersionKnown && lock.commitTS == ts,
	}
}

// recordLockAttempt tracks each dispatched batch before consuming its response.
// If SendReq retries or we send the key again, the lock found at prewrite may
// come from an earlier attempt than the one that returned the value to SQL.
// Prewrite must then check the row version even if the transaction holds the lock.
func (r *RowVersions) recordLockAttempt(muts []*kvrpcpb.Mutation, ambiguous bool) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, m := range muts {
		if r.isRowKey != nil && !r.isRowKey(m.Key) {
			continue
		}
		if r.locks == nil {
			r.locks = make(map[string]rowLockAttempt)
		}
		_, seen := r.locks[string(m.Key)]
		if !seen {
			r.lockBytes += uint64(len(m.Key) + lockEntryBytes)
		}
		state := lockSent
		if seen || ambiguous {
			state = lockAmbiguous
		}
		r.locks[string(m.Key)] = rowLockAttempt{state: state}
	}
}

// recordLockResult records the version returned with a value, or the
// expected version checked by a successful lock-only request. The latter
// requires every TiKV to support row version checks before enabling them.
func (r *RowVersions) recordLockResult(key []byte, ts uint64, locked bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if lock, ok := r.locks[string(key)]; !ok || lock.state != lockSent {
		return
	}
	if locked {
		r.locks[string(key)] = rowLockAttempt{state: lockVersionKnown, commitTS: ts}
		return
	}
	// A first LockOnlyIfExists miss left no lock to recheck.
	delete(r.locks, string(key))
	r.lockBytes -= uint64(len(key) + lockEntryBytes)
	if len(r.locks) == 0 {
		r.locks = nil
	}
}

// SetRowVersions enables version validation. The optional isRowKey predicate
// filters lock attempts and may also run on the pipelined flush worker.
func (txn *KVTxn) SetRowVersions(r *RowVersions, isRowKey func([]byte) bool) {
	r.startTS = txn.startTS
	r.isRowKey = isRowKey
	txn.rowVersions = r
	r.onChange = txn.notifyMemoryChange
	txn.bindMemBufferHooks()
}

// Row versions can be enabled before or after InitPipelinedMemDB replaces the buffer.
func (txn *KVTxn) bindMemBufferHooks() {
	if txn.memHook != nil {
		txn.SetMemoryFootprintChangeHook(txn.memHook)
	}
	if db, ok := txn.us.GetMemBuffer().(*unionstore.PipelinedMemDB); ok && txn.rowVersions != nil {
		db.SetFlushBufferHook(txn.rowVersions.switchFlushBuffer)
	}
}
