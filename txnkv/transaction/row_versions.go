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
	"maps"
	"sync"

	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	tikverr "github.com/tikv/client-go/v2/error"
	"github.com/tikv/client-go/v2/internal/unionstore"
)

// RowVersions binds mutations to the committed table rows consumed by SQL.
// Statement rollback and savepoints restore inputs. They cannot undo an RPC.
type RowVersions struct {
	startTS              uint64
	mu                   sync.Mutex
	committed, statement versionMap
	// Only the immutable batch is visible to Flush RPCs and their retries.
	flushing  versionMap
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

type rowLockAttempt struct {
	ambiguous bool
	certified bool
	commitTS  uint64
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
			return tikverr.NewErrWriteConflictWithArgs(r.startTS, 0, ts, key, kvrpcpb.WriteConflict_ExpectedCommitTsMismatch)
		}
		return nil
	}
	r.statement.add(string(key), ts)
	r.unlockAndNotify()
	return nil
}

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

func (r *RowVersions) Savepoint() map[string]uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return maps.Clone(r.committed.entries)
}

func (r *RowVersions) Restore(saved map[string]uint64) {
	r.mu.Lock()
	defer r.unlockAndNotify()
	r.committed = versionMap{entries: maps.Clone(saved)}
	for k := range saved {
		r.committed.bytes += uint64(len(k) + versionEntryBytes)
	}
	r.statement = versionMap{}
}

// switchFlushBuffer runs before the next flush goroutine starts, after all
// RPCs for the previous generation have finished. SQL may have read keys
// ahead of their writes, so move only inputs present in this buffer.
func (r *RowVersions) switchFlushBuffer(db *unionstore.MemDB) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.flushing = versionMap{}
	if db == nil || r.statement.bytes+r.committed.bytes == 0 {
		return
	}
	it := db.IterWithFlags(nil, nil)
	defer it.Close()
	for ; it.Valid(); _ = it.Next() {
		if !it.HasValue() && !it.Flags().HasLocked() {
			continue
		}
		key := it.Key()
		src := &r.statement
		ts, ok := src.entries[string(key)]
		if !ok {
			src = &r.committed
			ts, ok = src.entries[string(key)]
		}
		if ok {
			k := string(key)
			r.flushing.add(k, ts)
			src.remove(k)
		}
	}
}

// The flush worker owns this immutable map until it signals completion.
// The foreground can observe a new input for the same key in the meantime.
func (r *RowVersions) flushVersion(key []byte) *kvrpcpb.ExpectedRowVersion {
	if r == nil {
		return nil
	}
	if ts, ok := r.flushing.entries[string(key)]; ok {
		return &kvrpcpb.ExpectedRowVersion{CommitTs: ts}
	}
	return nil
}

func (r *RowVersions) mutation(key []byte, allowSkip bool) *kvrpcpb.ExpectedRowVersion {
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
	return &kvrpcpb.ExpectedRowVersion{CommitTs: ts, SkipIfLocked: allowSkip && lock.certified && !lock.ambiguous && lock.commitTS == ts}
}

// Record every send before its response can cause a retry, including a split
// that re-enters the batch sender. An internal RPC retry also taints this batch.
func (r *RowVersions) sent(muts []*kvrpcpb.Mutation) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.locks == nil {
		r.locks = make(map[string]rowLockAttempt)
	}
	for _, m := range muts {
		_, seen := r.locks[string(m.Key)]
		if !seen {
			r.lockBytes += uint64(len(m.Key) + lockEntryBytes)
		}
		r.locks[string(m.Key)] = rowLockAttempt{ambiguous: seen}
	}
}

func (r *RowVersions) certify(key []byte, ts uint64) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if lock, ok := r.locks[string(key)]; ok && !lock.ambiguous {
		lock.certified = true
		lock.commitTS = ts
		r.locks[string(key)] = lock
	}
}

// SetRowVersions enables version validation for this transaction.
func (txn *KVTxn) SetRowVersions(r *RowVersions) {
	r.startTS = txn.startTS
	txn.rowVersions = r
	r.onChange = txn.notifyMemoryChange
	if txn.memHook != nil {
		txn.SetMemoryFootprintChangeHook(txn.memHook)
	}
	if db, ok := txn.us.GetMemBuffer().(*unionstore.PipelinedMemDB); ok {
		db.SetFlushBufferHook(r.switchFlushBuffer)
	}
}
