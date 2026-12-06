// Copyright 2024 TiKV Authors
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

package unionstore

import (
	"context"
	"sync"

	"github.com/pingcap/errors"
	tikverr "github.com/tikv/client-go/v2/error"
	"github.com/tikv/client-go/v2/internal/logutil"
	"github.com/tikv/client-go/v2/internal/unionstore/arena"
	"github.com/tikv/client-go/v2/internal/unionstore/art"
	"github.com/tikv/client-go/v2/kv"
)

// artDBWithContext wraps ART to satisfy the MemBuffer interface.
type artDBWithContext struct {
	// This RWMutex only used to ensure rbtSnapGetter.Get will not race with
	// concurrent MemBuffer.Set, MemBuffer.SetWithFlags, MemBuffer.Delete and MemBuffer.UpdateFlags.
	sync.RWMutex
	*art.ART

	// when the ART is wrapper by upper RWMutex, we can skip the internal mutex.
	skipMutex bool
}

func newArtDBWithContext() *artDBWithContext {
	return &artDBWithContext{ART: art.New()}
}

func (db *artDBWithContext) setSkipMutex(skip bool) {
	db.skipMutex = skip
}

func (db *artDBWithContext) set(key, value []byte, ops []kv.FlagsOp) error {
	if !db.skipMutex {
		db.Lock()
		defer db.Unlock()
	}
	return db.ART.Set(key, value, ops...)
}

func (db *artDBWithContext) Set(key, value []byte) error {
	if len(value) == 0 {
		return tikverr.ErrCannotSetNilValue
	}
	return db.set(key, value, nil)
}

// SetWithFlags put key-value into the last active staging buffer with the given KeyFlags.
func (db *artDBWithContext) SetWithFlags(key []byte, value []byte, ops ...kv.FlagsOp) error {
	if len(value) == 0 {
		return tikverr.ErrCannotSetNilValue
	}
	return db.set(key, value, ops)
}

func (db *artDBWithContext) UpdateFlags(key []byte, ops ...kv.FlagsOp) {
	_ = db.set(key, nil, ops)
}

func (db *artDBWithContext) Delete(key []byte) error {
	return db.set(key, arena.Tombstone, nil)
}

func (db *artDBWithContext) DeleteWithFlags(key []byte, ops ...kv.FlagsOp) error {
	return db.set(key, arena.Tombstone, ops)
}

func (db *artDBWithContext) Staging() int {
	if !db.skipMutex {
		db.Lock()
		defer db.Unlock()
	}
	return db.ART.Staging()
}

func (db *artDBWithContext) Cleanup(handle int) {
	if !db.skipMutex {
		db.Lock()
		defer db.Unlock()
	}
	db.ART.Cleanup(handle)
}

func (db *artDBWithContext) Release(handle int) {
	if !db.skipMutex {
		db.Lock()
		defer db.Unlock()
	}
	db.ART.Release(handle)
}

// Reset resets the underlying ART buffer under the write lock.
func (db *artDBWithContext) Reset() {
	if !db.skipMutex {
		db.Lock()
		defer db.Unlock()
	}
	db.ART.Reset()
}

// RevertToCheckpoint reverts the underlying ART buffer under the write lock.
func (db *artDBWithContext) RevertToCheckpoint(cp *arena.MemDBCheckpoint) {
	if !db.skipMutex {
		db.Lock()
		defer db.Unlock()
	}
	db.ART.RevertToCheckpoint(cp)
}

// DiscardValues discards all values under the write lock.
func (db *artDBWithContext) DiscardValues() {
	if !db.skipMutex {
		db.Lock()
		defer db.Unlock()
	}
	db.ART.DiscardValues()
}

func (db *artDBWithContext) Get(_ context.Context, k []byte, _ ...kv.GetOption) (kv.ValueEntry, error) {
	val, err := db.ART.Get(k)
	if err != nil {
		return kv.ValueEntry{}, err
	}
	return kv.NewValueEntry(val, 0), nil
}

func (db *artDBWithContext) GetLocal(_ context.Context, k []byte) ([]byte, error) {
	return db.ART.Get(k)
}

func (db *artDBWithContext) Flush(bool) (bool, error) { return false, nil }

func (db *artDBWithContext) FlushWait() error { return nil }

// GetMemDB implements the MemBuffer interface.
func (db *artDBWithContext) GetMemDB() *MemDB {
	return db
}

// BatchGet returns the values for given keys from the MemBuffer.
func (db *artDBWithContext) BatchGet(ctx context.Context, keys [][]byte, _ ...kv.BatchGetOption) (map[string]kv.ValueEntry, error) {
	if db.Len() == 0 {
		return map[string]kv.ValueEntry{}, nil
	}
	m := make(map[string]kv.ValueEntry, len(keys))
	for _, k := range keys {
		v, err := db.Get(ctx, k)
		if err != nil {
			if tikverr.IsErrNotFound(err) {
				continue
			}
			return nil, err
		}
		m[string(k)] = v
	}
	return m, nil
}

// GetMetrics implements the MemBuffer interface.
func (db *artDBWithContext) GetMetrics() Metrics { return Metrics{} }

// HasDirtyTablePrefix reports whether any table-prefixed value may exist in the buffer.
func (db *artDBWithContext) HasDirtyTablePrefix() bool {
	if !db.skipMutex {
		db.RLock()
		res := db.ART.HasDirtyTablePrefix()
		db.RUnlock()
		return res
	}
	return db.ART.HasDirtyTablePrefix()
}

// MaybeHasTableID reports whether any value for tableID may exist in the buffer.
func (db *artDBWithContext) MaybeHasTableID(tableID int64) bool {
	if !db.skipMutex {
		db.RLock()
		res := db.ART.MaybeHasTableID(tableID)
		db.RUnlock()
		return res
	}
	return db.ART.MaybeHasTableID(tableID)
}

// DirtyTableIDs appends tracked written table IDs into dst under a single RLock.
func (db *artDBWithContext) DirtyTableIDs(dst []int64) ([]int64, bool) {
	ids, ok, _ := db.DirtyTableIDsExact(dst)
	return ids, ok
}

// DirtyTableIDsExact appends tracked written table IDs into dst under a single RLock
// and also reports whether every returned ID is guaranteed to still have live entries
// (exact == true when no staging rollback/revert has occurred since Reset).
func (db *artDBWithContext) DirtyTableIDsExact(dst []int64) ([]int64, bool, bool) {
	if !db.skipMutex {
		db.RLock()
		ids, ok, exact := db.ART.DirtyTableIDsExact(dst)
		db.RUnlock()
		return ids, ok, exact
	}
	return db.ART.DirtyTableIDsExact(dst)
}

// Iter implements the Retriever interface.
func (db *artDBWithContext) Iter(lower, upper []byte) (Iterator, error) {
	return db.ART.Iter(lower, upper)
}

// IterReverse implements the Retriever interface.
func (db *artDBWithContext) IterReverse(upper, lower []byte) (Iterator, error) {
	return db.ART.IterReverse(upper, lower)
}

// SnapshotGetter implements the Getter interface, by wrapping GetSnapshot.
func (db *artDBWithContext) SnapshotGetter() kv.Getter {
	return db.ART.GetSnapshot()
}

// SnapshotIter returns an Iterator for a snapshot of MemBuffer.
func (db *artDBWithContext) SnapshotIter(lower, upper []byte) Iterator {
	return db.ART.GetSnapshot().NewSnapshotIterator(lower, upper, false)
}

// SnapshotIter returns an Iterator for a snapshot of MemBuffer.
func (db *artDBWithContext) SnapshotIterReverse(upper, lower []byte) Iterator {
	return db.ART.GetSnapshot().NewSnapshotIterator(upper, lower, true)
}

type artSnapshot struct {
	*art.Snapshot
}

// NewSnapshotIterator wraps `ART.NewSnapshotIterator` and cast the result into an `Iterator`.
func (a *artSnapshot) NewSnapshotIterator(start, end []byte, reverse bool) Iterator {
	return a.Snapshot.NewSnapshotIterator(start, end, reverse)
}

// GetSnapshot returns a snapshot of the ART.
func (db *artDBWithContext) GetSnapshot() MemBufferSnapshot {
	if len(db.Stages()) == 0 {
		logutil.BgLogger().Error("should not use BatchedSnapshotIter for a memdb without any staging buffer")
	}
	snapshotSeqNo := db.SnapshotSeqNo
	seqCheck := func() error {
		if snapshotSeqNo != db.SnapshotSeqNo {
			return errors.Errorf(
				"invalid iter: snapshotSeqNo changed, iter's=%d, db's=%d",
				snapshotSeqNo,
				db.SnapshotSeqNo,
			)
		}
		return nil
	}
	return &SnapshotWithMutex[*artSnapshot]{
		mu:       &db.RWMutex,
		seqCheck: seqCheck,
		snapshot: &artSnapshot{db.ART.GetSnapshot()},
	}
}
