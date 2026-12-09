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
)

// RowVersions binds mutations to the committed table rows consumed by SQL.
// Statement rollback and savepoints restore inputs. They cannot undo an RPC.
type RowVersions struct {
	startTS              uint64
	mu                   sync.Mutex
	committed, statement map[string]uint64
	locks                map[string]rowLockAttempt
}

type rowLockAttempt struct {
	ambiguous bool
	certified bool
	commitTS  uint64
}

func (r *RowVersions) lookup(key []byte) (uint64, bool) {
	if ts, ok := r.statement[string(key)]; ok {
		return ts, true
	}
	ts, ok := r.committed[string(key)]
	return ts, ok
}

// Observe records a committed input, including an explicitly observed absence (zero).
func (r *RowVersions) Observe(key []byte, ts uint64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if prev, ok := r.lookup(key); ok {
		if prev != ts {
			return tikverr.NewErrWriteConflictWithArgs(r.startTS, 0, ts, key, kvrpcpb.WriteConflict_ExpectedCommitTsMismatch)
		}
		return nil
	}
	if r.statement == nil {
		r.statement = make(map[string]uint64)
	}
	r.statement[string(key)] = ts
	return nil
}

func (r *RowVersions) FinishStatement(commit bool, participates func([]byte) bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if commit && participates != nil {
		for k := range r.statement {
			if !participates([]byte(k)) {
				delete(r.statement, k)
			}
		}
	}
	if commit && len(r.statement) > 0 {
		if r.committed == nil {
			r.committed = r.statement
		} else {
			maps.Copy(r.committed, r.statement)
		}
	}
	r.statement = nil
}

func (r *RowVersions) Savepoint() map[string]uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return maps.Clone(r.committed)
}

func (r *RowVersions) Restore(saved map[string]uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.committed = maps.Clone(saved)
	r.statement = nil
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
}
