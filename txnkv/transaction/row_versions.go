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
	"sync"

	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	tikverr "github.com/tikv/client-go/v2/error"
	"github.com/tikv/client-go/v2/internal/unionstore"
	"github.com/tikv/client-go/v2/metrics"
)

// RowVersions binds mutations to the committed table rows consumed by SQL.
// Statement rollback and savepoints restore inputs. They cannot undo an RPC.
type RowVersions struct {
	startTS              uint64
	mu                   sync.Mutex
	committed, statement versionMap
	// Only the immutable batch is visible to Flush RPCs and their retries.
	flushing  versionMap
	rowKeys   rowKeyFilter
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
	return r.statement.bytes + r.committed.bytes + r.flushing.bytes + r.lockBytes
}

// Only notify the session from the foreground, outside the version mutex.
func (r *RowVersions) unlockAndNotify() {
	r.mu.Unlock()
	if r.onChange != nil {
		r.onChange()
	}
}

// A KVFilter can identify keys that participate in row version checks.
type rowKeyFilter interface {
	IsRowKey(key []byte) bool
}

type rowLockState uint8

const (
	lockSent rowLockState = iota
	lockVersionKnown
	lockAmbiguous
)

type rowLockAttempt struct {
	state    rowLockState
	commitTS uint64
}

func (r *RowVersions) lookup(key []byte) (uint64, bool) {
	if ts, ok := r.statement.entries[string(key)]; ok {
		return ts, true
	}
	ts, ok := r.committed.entries[string(key)]
	return ts, ok
}

// Observe records a committed input, including an explicitly observed absence (zero).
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
	if len(r.statement.entries) == 0 {
		r.mu.Unlock()
		return
	}
	defer r.unlockAndNotify()
	if commit && participates != nil {
		for k := range r.statement.entries {
			if !participates([]byte(k)) {
				r.statement.remove(k)
			}
		}
	}
	if commit && len(r.statement.entries) > 0 {
		if r.committed.entries == nil {
			r.committed = r.statement
		} else {
			maps.Copy(r.committed.entries, r.statement.entries)
			r.committed.bytes += r.statement.bytes
		}
	}
	r.statement = versionMap{}
}

// Savepoint snapshots the inputs retained by completed statements.
func (r *RowVersions) Savepoint() map[string]uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return maps.Clone(r.committed.entries)
}

// Restore rolls back SQL inputs but preserves the history of lock RPCs that
// may already have reached TiKV.
func (r *RowVersions) Restore(saved map[string]uint64) {
	r.mu.Lock()
	defer r.unlockAndNotify()
	r.committed = versionMap{entries: maps.Clone(saved)}
	for k := range saved {
		r.committed.bytes += uint64(len(k) + versionEntryBytes)
	}
	r.statement = versionMap{}
}

// switchFlushBuffer runs between generations. Only move observed rows
// written or locked in this buffer. SQL can read ahead into the next batch.
func (r *RowVersions) switchFlushBuffer(db *unionstore.MemDB) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.flushing = versionMap{}
	if db == nil {
		return
	}
	for _, src := range []*versionMap{&r.statement, &r.committed} {
		for key, ts := range src.entries {
			if _, err := db.GetLocal(context.Background(), []byte(key)); err != nil {
				flags, _ := db.GetFlags([]byte(key))
				if !flags.HasLocked() {
					continue
				}
			}
			r.flushing.add(key, ts)
			src.remove(key)
		}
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

// expectedRowVersion preserves the SQL input even when a later lock returned
// a different version. Only a pessimistic prewrite can reuse a lock result.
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

// recordLockAttempt marks a key ambiguous on its second send. A response
// can be lost after TiKV acquires the lock, so a retry may describe a
// different acquisition than the lock found at prewrite.
func (r *RowVersions) recordLockAttempt(muts []*kvrpcpb.Mutation) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, m := range muts {
		if r.rowKeys != nil && !r.rowKeys.IsRowKey(m.Key) {
			continue
		}
		if r.locks == nil {
			r.locks = make(map[string]rowLockAttempt)
		}
		if _, seen := r.locks[string(m.Key)]; seen {
			r.locks[string(m.Key)] = rowLockAttempt{state: lockAmbiguous}
			continue
		}
		r.lockBytes += uint64(len(m.Key) + lockEntryBytes)
		r.locks[string(m.Key)] = rowLockAttempt{state: lockSent}
	}
}

// recordLockedVersion records the version returned with a value, or the
// expected version checked by a successful lock-only request. The latter
// requires every TiKV to support row version checks before enabling them.
func (r *RowVersions) recordLockedVersion(key []byte, ts uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if lock, ok := r.locks[string(key)]; ok && lock.state == lockSent {
		r.locks[string(key)] = rowLockAttempt{state: lockVersionKnown, commitTS: ts}
	}
}

// SetRowVersions enables version validation for this transaction.
func (txn *KVTxn) SetRowVersions(r *RowVersions) {
	r.startTS = txn.startTS
	// Only the caller knows the key format. Without a classifier, retain
	// all attempts, including locking reads with no expected version yet.
	r.rowKeys, _ = txn.kvFilter.(rowKeyFilter)
	txn.rowVersions = r
	r.onChange = txn.notifyMemoryChange
	if txn.memHook != nil {
		txn.SetMemoryFootprintChangeHook(txn.memHook)
	}
	if db, ok := txn.us.GetMemBuffer().(*unionstore.PipelinedMemDB); ok {
		db.SetFlushBufferHook(r.switchFlushBuffer)
	}
}
