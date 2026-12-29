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
	"bytes"
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/dgryski/go-farm"
	pingcaperrors "github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/deadlock"
	"github.com/pingcap/kvproto/pkg/errorpb"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pkg/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/config/retry"
	tikverr "github.com/tikv/client-go/v2/error"
	"github.com/tikv/client-go/v2/internal/locate"
	"github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/txnkv/txnlock"
	"github.com/tikv/client-go/v2/util"
	"github.com/tikv/pd/client/clients/router"
	"github.com/tikv/pd/client/opt"
)

func sharedReadCtx(forUpdateTS uint64, wait ...int64) *kv.LockCtx {
	w := kv.LockNoWait
	if len(wait) > 0 {
		w = wait[0]
	}
	lock := kv.NewLockCtx(forUpdateTS, w, time.Now())
	lock.InShareMode = true
	lock.AllowSharedLockPrimary = true
	return lock
}

func xLockCtx(forUpdateTS uint64, wait int64) *kv.LockCtx {
	return kv.NewLockCtx(forUpdateTS, wait, time.Now())
}

func lockResp(r *kvrpcpb.PessimisticLockResponse) *tikvrpc.Response {
	return &tikvrpc.Response{Resp: r}
}

func normalLockResp() *tikvrpc.Response {
	return lockResp(&kvrpcpb.PessimisticLockResponse{
		Results: []*kvrpcpb.PessimisticLockKeyResult{{Type: kvrpcpb.PessimisticLockKeyResultType_LockResultNormal}},
	})
}

func notFoundLockResp() *tikvrpc.Response {
	return lockResp(&kvrpcpb.PessimisticLockResponse{Values: [][]byte{nil}, NotFounds: []bool{true}})
}

func conflictLockResp(startTS uint64, key []byte) *tikvrpc.Response {
	return lockResp(&kvrpcpb.PessimisticLockResponse{
		Errors: []*kvrpcpb.KeyError{{Conflict: &kvrpcpb.WriteConflict{StartTs: startTS, ConflictTs: startTS + 1, Key: key}}},
	})
}

func abortLockResp(msg string) *tikvrpc.Response {
	return lockResp(&kvrpcpb.PessimisticLockResponse{Errors: []*kvrpcpb.KeyError{{Abort: msg}}})
}

func recentLockedResp(key []byte, ver uint64) *tikvrpc.Response {
	return lockResp(&kvrpcpb.PessimisticLockResponse{
		Errors: []*kvrpcpb.KeyError{{Locked: &kvrpcpb.LockInfo{Key: key, LockVersion: ver, DurationToLastUpdateMs: 1}}},
	})
}

func rollbackAbortResp(msg string) *tikvrpc.Response {
	return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticRollbackResponse{Errors: []*kvrpcpb.KeyError{{Abort: msg}}}}
}

type sharedPrimaryMock struct {
	txn       *testTxn
	store     *sharedPrimaryCommitStore
	onLock    func(context.Context, *tikvrpc.Request) (*tikvrpc.Response, error)
	onRoll    func(context.Context, *tikvrpc.Request) (*tikvrpc.Response, error)
	onPre     func(*kvrpcpb.PrewriteRequest) (*tikvrpc.Response, error)
	onCommit  func(*kvrpcpb.CommitRequest) (*tikvrpc.Response, error)
	onFlush   func(*kvrpcpb.FlushRequest) (*tikvrpc.Response, error)
	onStatus  func(*kvrpcpb.CheckTxnStatusRequest) (*tikvrpc.Response, error)
	lockCalls atomic.Int32
	mu        sync.Mutex
	calls     []tikvrpc.CmdType
}

func newSharedPrimaryMock(t *testing.T) *sharedPrimaryMock {
	t.Helper()
	txn, store := newSharedPrimaryTestTxn(t)
	m := &sharedPrimaryMock{txn: txn, store: store}
	store.client.onSend = func(ctx context.Context, _ string, req *tikvrpc.Request, _ time.Duration) (*tikvrpc.Response, error) {
		m.mu.Lock()
		m.calls = append(m.calls, req.Type)
		m.mu.Unlock()
		switch req.Type {
		case tikvrpc.CmdPessimisticLock:
			m.lockCalls.Add(1)
			if m.onLock != nil {
				return m.onLock(ctx, req)
			}
			return lockResp(&kvrpcpb.PessimisticLockResponse{}), nil
		case tikvrpc.CmdPessimisticRollback:
			if m.onRoll != nil {
				return m.onRoll(ctx, req)
			}
			return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticRollbackResponse{}}, nil
		case tikvrpc.CmdPrewrite:
			if m.onPre != nil {
				return m.onPre(req.Prewrite())
			}
		case tikvrpc.CmdCommit:
			if m.onCommit != nil {
				return m.onCommit(req.Commit())
			}
			if m.onPre != nil {
				return &tikvrpc.Response{Resp: &kvrpcpb.CommitResponse{}}, nil
			}
		case tikvrpc.CmdFlush:
			if m.onFlush != nil {
				return m.onFlush(req.Flush())
			}
		case tikvrpc.CmdCheckTxnStatus:
			if m.onStatus != nil {
				return m.onStatus(req.CheckTxnStatus())
			}
		case tikvrpc.CmdResolveLock:
			return &tikvrpc.Response{Resp: &kvrpcpb.ResolveLockResponse{}}, nil
		case tikvrpc.CmdBatchRollback:
			return &tikvrpc.Response{Resp: &kvrpcpb.BatchRollbackResponse{}}, nil
		}
		return nil, errors.Errorf("unexpected RPC %s", req.Type)
	}
	return m
}

func (m *sharedPrimaryMock) recordedCalls() []tikvrpc.CmdType {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.calls)
}

type rollbackGate struct {
	started, release chan struct{}
	startOnce, once  sync.Once
	done             atomic.Bool
	mu               sync.Mutex
	ungated          [][]byte
}

func (g *rollbackGate) unblock() { g.once.Do(func() { close(g.release) }) }

func (g *rollbackGate) ungatedKeys() [][]byte {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.ungated)
}

func (m *sharedPrimaryMock) gateRollback(t *testing.T, finish func(context.Context) (*tikvrpc.Response, error), gatedKeys ...[]byte) *rollbackGate {
	t.Helper()
	g := &rollbackGate{started: make(chan struct{}), release: make(chan struct{})}
	t.Cleanup(g.unblock)
	m.onRoll = func(ctx context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
		if len(gatedKeys) > 0 {
			matched := false
			for _, k := range req.PessimisticRollback().Keys {
				if slices.ContainsFunc(gatedKeys, func(gk []byte) bool { return bytes.Equal(k, gk) }) {
					matched = true
					break
				}
			}
			if !matched {
				g.mu.Lock()
				for _, k := range req.PessimisticRollback().Keys {
					g.ungated = append(g.ungated, bytes.Clone(k))
				}
				g.mu.Unlock()
				return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticRollbackResponse{}}, nil
			}
		}
		g.startOnce.Do(func() { close(g.started) })
		<-g.release
		g.done.Store(true)
		if finish != nil {
			return finish(ctx)
		}
		return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticRollbackResponse{}}, nil
	}
	return g
}

type splitPDClient struct {
	mockPDClient
	splitKey []byte
	split    atomic.Bool
}

func (c *splitPDClient) GetRegion(ctx context.Context, key []byte, opts ...opt.GetRegionOption) (*router.Region, error) {
	if !c.split.Load() {
		return c.mockPDClient.GetRegion(ctx, key, opts...)
	}
	id, start, end := uint64(1), []byte{}, c.splitKey
	if bytes.Compare(key, c.splitKey) >= 0 {
		id, start, end = 2, c.splitKey, []byte{}
	}
	peer := &metapb.Peer{Id: id, StoreId: 1}
	return &router.Region{
		Meta:   &metapb.Region{Id: id, StartKey: start, EndKey: end, RegionEpoch: &metapb.RegionEpoch{Version: 1}, Peers: []*metapb.Peer{peer}},
		Leader: peer,
	}, nil
}

func newTwoRegionMock(t *testing.T, splitKey []byte) *sharedPrimaryMock {
	t.Helper()
	m := newSharedPrimaryMock(t)
	pd := &splitPDClient{splitKey: splitKey}
	pd.split.Store(true)
	m.store.cache.SetPDClient(pd)
	return m
}

// Deadlock in any batch aborts a shared-primary txn once, regardless of arrival order.
func TestSharedVictimAcrossLockBatches(t *testing.T) {
	old := kv.TxnCommitBatchSize.Swap(1)
	defer kv.TxnCommitBatchSize.Store(old)
	for _, first := range []string{"conflict", "deadlock"} {
		t.Run(first+" first", func(t *testing.T) {
			m := newSharedPrimaryMock(t)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			firstWorker := make(chan context.Context, 1)
			m.onLock = func(batchCtx context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
				key := req.PessimisticLock().Mutations[0].Key
				var resp *tikvrpc.Response
				switch string(key) {
				case "primary":
					return lockResp(&kvrpcpb.PessimisticLockResponse{}), nil
				case "deadlock":
					resp = lockResp(&kvrpcpb.PessimisticLockResponse{Errors: []*kvrpcpb.KeyError{{Deadlock: &kvrpcpb.Deadlock{LockKey: key, DeadlockKeyHash: farm.Fingerprint64(key)}}}})
				case "conflict":
					resp = conflictLockResp(m.txn.StartTS(), key)
				default:
					return nil, errors.New("unexpected lock attempt")
				}
				if string(key) == first {
					firstWorker <- batchCtx
				} else {
					select {
					case workerCtx := <-firstWorker:
						<-workerCtx.Done()
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}
				return resp, nil
			}
			primary := []byte("primary")
			var rolledPrimary atomic.Bool
			m.onRoll = func(_ context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
				if slices.ContainsFunc(req.PessimisticRollback().Keys, func(k []byte) bool { return bytes.Equal(k, primary) }) {
					rolledPrimary.Store(true)
				}
				return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticRollbackResponse{}}, nil
			}
			require.NoError(t, m.txn.LockKeys(ctx, sharedReadCtx(m.txn.StartTS()+1), primary))
			lock := xLockCtx(m.txn.StartTS()+2, kv.LockNoWait)
			var callbacks []*tikverr.ErrDeadlock
			lock.OnDeadlock = func(dl *tikverr.ErrDeadlock) { callbacks = append(callbacks, dl) }
			err := m.txn.LockKeys(ctx, lock, []byte("conflict"), []byte("deadlock"))
			var victim *tikverr.ErrDeadlock
			require.ErrorAs(t, err, &victim)
			require.False(t, victim.IsRetryable)
			require.Equal(t, []*tikverr.ErrDeadlock{victim}, callbacks)
			require.Same(t, victim, m.txn.LockKeys(ctx, lock, []byte("later")))
			require.Same(t, victim, m.txn.Commit(ctx))
			require.True(t, rolledPrimary.Load())
			require.False(t, m.txn.Valid())
			require.Equal(t, uint32(stateClosed), atomic.LoadUint32((*uint32)(&m.txn.committer.state)))
			require.NotContains(t, m.recordedCalls(), tikvrpc.CmdPrewrite)
			require.ErrorIs(t, m.txn.Rollback(), tikverr.ErrInvalidTxn)
		})
	}
}

func TestSharedVictimCancelsWaitingBatch(t *testing.T) {
	old := kv.TxnCommitBatchSize.Swap(1)
	defer kv.TxnCommitBatchSize.Store(old)
	synctest.Test(t, func(t *testing.T) {
		m := newSharedPrimaryMock(t)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		keys := [][]byte{[]byte("a-primary"), []byte("b-wait"), []byte("c-deadlock")}
		waiting := make(chan struct{})
		m.onLock = func(batchCtx context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
			key := req.PessimisticLock().Mutations[0].Key
			switch string(key) {
			case "a-primary":
				return lockResp(&kvrpcpb.PessimisticLockResponse{}), nil
			case "b-wait":
				close(waiting)
				<-batchCtx.Done()
				return nil, batchCtx.Err()
			default:
				<-waiting
				return lockResp(&kvrpcpb.PessimisticLockResponse{Errors: []*kvrpcpb.KeyError{{Deadlock: &kvrpcpb.Deadlock{LockKey: key}}}}), nil
			}
		}
		var mu sync.Mutex
		var rolled [][]byte
		m.onRoll = func(_ context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
			mu.Lock()
			rolled = append(rolled, req.PessimisticRollback().Keys...)
			mu.Unlock()
			return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticRollbackResponse{}}, nil
		}
		lock := sharedReadCtx(m.txn.StartTS()+1, kv.LockAlwaysWait)
		var callbacks []*tikverr.ErrDeadlock
		lock.OnDeadlock = func(dl *tikverr.ErrDeadlock) { callbacks = append(callbacks, dl) }
		var victim *tikverr.ErrDeadlock
		require.ErrorAs(t, m.txn.LockKeys(ctx, lock, keys...), &victim)
		require.NoError(t, ctx.Err())
		require.Equal(t, []*tikverr.ErrDeadlock{victim}, callbacks)
		require.Zero(t, atomic.LoadUint32(&m.txn.committer.prewriteCancelled))
		require.Same(t, victim, m.txn.Commit(ctx))
		m.store.WaitGroup().Wait()
		require.ElementsMatch(t, keys, rolled)
		require.NotContains(t, m.recordedCalls(), tikvrpc.CmdPrewrite)
	})
}

func TestSharedDeadlockRedaction(t *testing.T) {
	orig := pingcaperrors.RedactLogEnabled.Load()
	t.Cleanup(func() { pingcaperrors.RedactLogEnabled.Store(orig) })
	pingcaperrors.RedactLogEnabled.Store(pingcaperrors.RedactLogEnable)
	m := newSharedPrimaryMock(t)
	raw := &kvrpcpb.Deadlock{
		LockKey: []byte("lock-secret"), DeadlockKey: []byte("cycle-secret"), DeadlockKeyHash: 12345,
		WaitChain: []*deadlock.WaitForEntry{{Key: []byte("wait-secret")}, {Key: []byte("next-secret")}},
	}
	m.onLock = func(context.Context, *tikvrpc.Request) (*tikvrpc.Response, error) {
		return lockResp(&kvrpcpb.PessimisticLockResponse{Errors: []*kvrpcpb.KeyError{{Deadlock: raw}}}), nil
	}
	ctx := context.Background()
	var dl *tikverr.ErrDeadlock
	require.Equal(t, "<nil>", dl.String())
	require.Equal(t, "<nil>", (&tikverr.ErrDeadlock{}).Error())
	require.ErrorAs(t, m.txn.LockKeys(ctx, sharedReadCtx(m.txn.StartTS()+1), raw.LockKey), &dl)
	err := m.txn.Commit(ctx)
	require.Same(t, dl, err)
	for _, msg := range []string{dl.Error(), dl.String(), err.Error()} {
		require.NotContains(t, msg, "secret")
		require.Contains(t, msg, "12345")
	}
	require.Equal(t, []byte("lock-secret"), dl.LockKey)
	require.Equal(t, []byte("cycle-secret"), dl.DeadlockKey)
	require.Equal(t, []byte("wait-secret"), dl.WaitChain[0].Key)
	require.Equal(t, []byte("next-secret"), dl.WaitChain[1].Key)
	require.Equal(t, uint64(12345), dl.DeadlockKeyHash)
	pingcaperrors.RedactLogEnabled.Store(pingcaperrors.RedactLogDisable)
	require.Equal(t, raw.String(), dl.String())
}

// LockKeysFunc invokes its callback on early errors without mutating state or sending RPCs.
func TestLockKeysFuncEarlyErrors(t *testing.T) {
	m := newSharedPrimaryMock(t)
	ctx, key := context.Background(), []byte("key")
	m.txn.StartAggressiveLocking()

	called := 0
	cb := func() { called++ }
	require.ErrorContains(t, m.txn.LockKeysFunc(ctx, sharedReadCtx(0), cb, key), "ForUpdateTS")
	require.Equal(t, 1, called)
	require.True(t, m.txn.IsInAggressiveLockingMode())
	require.False(t, m.txn.usesSharedLockPrimary)
	require.Zero(t, m.lockCalls.Load())

	expired := xLockCtx(m.txn.StartTS()+1, kv.LockNoWait)
	expired.MaxExecutionDeadline = time.Now().Add(-time.Second)
	require.ErrorContains(t, m.txn.LockKeysFunc(ctx, expired, cb, key), "query interrupted")
	require.Equal(t, 2, called)
	m.store.WaitGroup().Wait()
	require.Empty(t, m.recordedCalls())

	require.NoError(t, m.txn.LockKeysFunc(ctx, sharedReadCtx(m.txn.StartTS()+1), cb, key))
	require.Equal(t, 3, called)
	require.Equal(t, int32(1), m.lockCalls.Load())
	require.True(t, m.txn.usesSharedLockPrimary)
}

// Shared reads disable aggressive locking and close cleanly; non-shared multi-key exits do not leak the disabled flag.
func TestAggressiveStageAfterSharedRead(t *testing.T) {
	ctx := context.Background()
	t.Run("active stage exited by shared read", func(t *testing.T) {
		m := newSharedPrimaryMock(t)
		m.txn.StartAggressiveLocking()
		require.NoError(t, m.txn.LockKeys(ctx, sharedReadCtx(m.txn.StartTS()+1), []byte("key")))
		require.False(t, m.txn.IsInAggressiveLockingMode())
		m.txn.RetryAggressiveLocking(ctx)
		m.txn.DoneAggressiveLocking(ctx)
		require.Panics(t, func() { m.txn.RetryAggressiveLocking(ctx) })
		require.Panics(t, func() { m.txn.DoneAggressiveLocking(ctx) })
		require.Panics(t, func() { m.txn.CancelAggressiveLocking(ctx) })
	})
	t.Run("start after shared primary stays disabled", func(t *testing.T) {
		m := newSharedPrimaryMock(t)
		require.NoError(t, m.txn.LockKeys(ctx, sharedReadCtx(m.txn.StartTS()+1), []byte("key")))
		m.txn.StartAggressiveLocking()
		require.False(t, m.txn.IsInAggressiveLockingMode())
		m.txn.CancelAggressiveLocking(ctx)
		require.Panics(t, func() { m.txn.CancelAggressiveLocking(ctx) })
	})
	t.Run("non-shared multi-key exit clears disabled flag", func(t *testing.T) {
		m := newSharedPrimaryMock(t)
		m.txn.StartAggressiveLocking()
		require.NoError(t, m.txn.LockKeys(ctx, xLockCtx(m.txn.StartTS()+1, kv.LockNoWait), []byte("k1"), []byte("k2")))
		require.False(t, m.txn.IsInAggressiveLockingMode())
		require.False(t, m.txn.aggressiveLockingDisabled)
		require.Panics(t, func() { m.txn.DoneAggressiveLocking(ctx) })
	})
	t.Run("optimistic txn rejects aggressive locking on shared read", func(t *testing.T) {
		m := newSharedPrimaryMock(t)
		m.txn.SetPessimistic(false)
		m.txn.StartAggressiveLocking()
		err := m.txn.LockKeys(ctx, sharedReadCtx(m.txn.StartTS()+1), []byte("key"))
		require.ErrorContains(t, err, "trying to perform aggressive locking in optimistic transaction")
		require.True(t, m.txn.IsInAggressiveLockingMode())
		require.False(t, m.txn.aggressiveLockingDisabled)
		require.Zero(t, m.lockCalls.Load())
		m.txn.CancelAggressiveLocking(ctx)
	})
}

func TestSharedLockBufferedWrites(t *testing.T) {
	ctx, key, value := context.Background(), []byte("key"), []byte("value")
	for _, op := range []kvrpcpb.Op{kvrpcpb.Op_Put, kvrpcpb.Op_Insert, kvrpcpb.Op_Del} {
		t.Run(op.String(), func(t *testing.T) {
			m := newSharedPrimaryMock(t)
			switch op {
			case kvrpcpb.Op_Put:
				require.NoError(t, m.txn.Set(key, value))
			case kvrpcpb.Op_Insert:
				require.NoError(t, m.txn.GetMemBuffer().SetWithFlags(key, value,
					kv.SetPresumeKeyNotExists, kv.SetNeedConstraintCheckInPrewrite))
			case kvrpcpb.Op_Del:
				require.NoError(t, m.txn.Delete(key))
			}
			err := m.txn.LockKeys(ctx, sharedReadCtx(m.txn.StartTS()+1), []byte("clean"), key)
			require.ErrorContains(t, err, "exclusive lock")
			require.Empty(t, m.recordedCalls())
			require.Zero(t, m.txn.lockedCnt)
			m.onPre = func(req *kvrpcpb.PrewriteRequest) (*tikvrpc.Response, error) {
				require.Len(t, req.Mutations, 1)
				require.Equal(t, key, req.Mutations[0].Key)
				require.Equal(t, op, req.Mutations[0].Op)
				if op == kvrpcpb.Op_Insert {
					require.Equal(t, kvrpcpb.PrewriteRequest_DO_CONSTRAINT_CHECK, req.PessimisticActions[0])
				}
				return &tikvrpc.Response{Resp: &kvrpcpb.PrewriteResponse{}}, nil
			}
			require.NoError(t, m.txn.Commit(ctx))
			require.Contains(t, m.recordedCalls(), tikvrpc.CmdPrewrite)
		})
	}

	t.Run("filtered tombstone skips prewrite", func(t *testing.T) {
		m := newSharedPrimaryMock(t)
		m.txn.SetKVFilter(sharedReadKeyFilter(key))
		require.NoError(t, m.txn.GetMemBuffer().DeleteWithFlags(key, kv.SetNewlyInserted))
		require.ErrorContains(t, m.txn.LockKeys(ctx, sharedReadCtx(m.txn.StartTS()+1), key), "filtered")
		require.Empty(t, m.recordedCalls())
		require.NoError(t, m.txn.Commit(ctx))
		require.NotContains(t, m.recordedCalls(), tikvrpc.CmdPrewrite)
	})

	t.Run("retain exclusive and prewrite lock-only keys", func(t *testing.T) {
		m := newSharedPrimaryMock(t)
		flags, deleted, filtered := []byte("flags"), []byte("deleted"), []byte("filtered")
		require.NoError(t, m.txn.LockKeys(ctx, xLockCtx(m.txn.StartTS()+1, kv.LockNoWait), key))
		require.NoError(t, m.txn.Set(key, value))
		buf := m.txn.GetMemBuffer()
		buf.UpdateFlags(flags, kv.SetPresumeKeyNotExists)
		require.NoError(t, buf.SetWithFlags(deleted, value, kv.SetNewlyInserted))
		require.NoError(t, m.txn.Delete(deleted))
		require.NoError(t, m.txn.Set(filtered, value))
		m.txn.SetKVFilter(sharedReadKeyFilter(filtered))
		require.NoError(t, m.txn.LockKeys(ctx, sharedReadCtx(m.txn.StartTS()+2), key, flags, deleted, filtered))
		locked, err := buf.GetFlags(key)
		require.NoError(t, err)
		require.True(t, locked.HasLocked() && !locked.HasLockedInShareMode())
		ops := make(map[string]kvrpcpb.Op)
		m.onPre = func(req *kvrpcpb.PrewriteRequest) (*tikvrpc.Response, error) {
			for _, mutation := range req.Mutations {
				ops[string(mutation.Key)] = mutation.Op
			}
			return &tikvrpc.Response{Resp: &kvrpcpb.PrewriteResponse{}}, nil
		}
		require.NoError(t, m.txn.Commit(ctx))
		require.Equal(t, map[string]kvrpcpb.Op{
			"key": kvrpcpb.Op_Put, "flags": kvrpcpb.Op_SharedLock,
			"deleted": kvrpcpb.Op_SharedLock, "filtered": kvrpcpb.Op_SharedLock,
		}, ops)
	})
}

func TestSharedPrimaryOwnsKey(t *testing.T) {
	m := newSharedPrimaryMock(t)
	ctx, key := context.Background(), []byte("a")
	require.NoError(t, m.txn.LockKeys(ctx, sharedReadCtx(m.txn.StartTS()+1), key))
	key[0] = 'b'
	m.onLock = func(_ context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
		lock := req.PessimisticLock()
		require.True(t, lock.IsSharedLockUpgrade)
		require.Equal(t, []byte("a"), lock.PrimaryLock)
		return lockResp(&kvrpcpb.PessimisticLockResponse{}), nil
	}
	require.NoError(t, m.txn.LockKeys(ctx, xLockCtx(m.txn.StartTS()+2, kv.LockNoWait), []byte("a")))
	require.Equal(t, int32(2), m.lockCalls.Load())
}

// LockOnlyIfExists upgrade miss preserves the shared flag and prewrites Op_SharedLock.
func TestConditionalUpgradeMissKeepsSharedPrewrite(t *testing.T) {
	m := newSharedPrimaryMock(t)
	var ops []kvrpcpb.Op
	m.onLock = func(_ context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
		lock := req.PessimisticLock()
		ops = append(ops, lock.Mutations[0].Op)
		if lock.LockOnlyIfExists {
			require.True(t, lock.IsSharedLockUpgrade)
			return notFoundLockResp(), nil
		}
		return lockResp(&kvrpcpb.PessimisticLockResponse{}), nil
	}
	m.onPre = func(req *kvrpcpb.PrewriteRequest) (*tikvrpc.Response, error) {
		ops = append(ops, req.Mutations[0].Op)
		return &tikvrpc.Response{Resp: &kvrpcpb.PrewriteResponse{}}, nil
	}
	ctx, key := context.Background(), []byte("absent")
	require.NoError(t, m.txn.LockKeys(ctx, sharedReadCtx(m.txn.StartTS()+1), key))
	upgrade := xLockCtx(m.txn.StartTS()+2, kv.LockNoWait)
	upgrade.LockOnlyIfExists = true
	upgrade.InitReturnValues(1)
	require.NoError(t, m.txn.LockKeys(ctx, upgrade, key))
	require.False(t, upgrade.Values[string(key)].Exists)
	flags, err := m.txn.GetMemBuffer().GetFlags(key)
	require.NoError(t, err)
	require.True(t, flags.HasLockedInShareMode())
	require.NoError(t, m.txn.Commit(ctx))
	require.Equal(t, []kvrpcpb.Op{kvrpcpb.Op_SharedPessimisticLock, kvrpcpb.Op_PessimisticLock, kvrpcpb.Op_SharedLock}, ops)
}

// Legacy shared-secondary upgrades still set IsSharedLockUpgrade and abort + report OnDeadlock on deadlock.
func TestLegacySharedLockUpgradeContractAndDeadlock(t *testing.T) {
	ctx, pk, sec := context.Background(), []byte("pk"), []byte("parent")
	m := newSharedPrimaryMock(t)
	var sawUpgradeFlag bool
	m.onLock = func(_ context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
		if p := req.PessimisticLock(); p.Mutations[0].Op == kvrpcpb.Op_PessimisticLock && bytes.Equal(p.Mutations[0].Key, sec) {
			sawUpgradeFlag = p.IsSharedLockUpgrade
			return lockResp(&kvrpcpb.PessimisticLockResponse{
				Errors: []*kvrpcpb.KeyError{{Deadlock: &kvrpcpb.Deadlock{LockKey: sec, DeadlockKeyHash: farm.Fingerprint64(sec)}}},
			}), nil
		}
		return lockResp(&kvrpcpb.PessimisticLockResponse{}), nil
	}
	require.NoError(t, m.txn.LockKeys(ctx, xLockCtx(m.txn.StartTS()+1, kv.LockNoWait), pk))
	legacyShare := xLockCtx(m.txn.StartTS()+2, kv.LockNoWait)
	legacyShare.InShareMode = true // AllowSharedLockPrimary stays false (legacy/FK path)
	require.NoError(t, m.txn.LockKeys(ctx, legacyShare, sec))
	require.False(t, m.txn.usesSharedLockPrimary)

	upgrade := xLockCtx(m.txn.StartTS()+3, kv.LockNoWait)
	upgrade.AllowSharedLockUpgrade = true
	var callbacks []*tikverr.ErrDeadlock
	upgrade.OnDeadlock = func(dl *tikverr.ErrDeadlock) { callbacks = append(callbacks, dl) }

	var dl *tikverr.ErrDeadlock
	require.ErrorAs(t, m.txn.LockKeys(ctx, upgrade, sec), &dl)
	require.True(t, sawUpgradeFlag)
	require.False(t, dl.IsRetryable)
	require.Equal(t, []*tikverr.ErrDeadlock{dl}, callbacks)
	require.Same(t, dl, m.txn.Commit(ctx))
	require.False(t, m.txn.Valid())
	require.Equal(t, uint32(stateClosed), atomic.LoadUint32((*uint32)(&m.txn.committer.state)))
	require.Contains(t, m.recordedCalls(), tikvrpc.CmdPessimisticRollback)
	require.NotContains(t, m.recordedCalls(), tikvrpc.CmdPrewrite)
	require.ErrorIs(t, m.txn.Rollback(), tikverr.ErrInvalidTxn)
}

// Pending rollbacks serialize overlapping locks by (forUpdateTS, isShared), skip disjoint keys,
// and poison shared-read callers with ErrSharedLockLost without permanently wedging non-SFS retries.
func TestPendingRollbackSerialization(t *testing.T) {
	ctx := context.Background()

	t.Run("aggressive rollback blocks overlapping S and honors deadline while skipping disjoint", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			m := newSharedPrimaryMock(t)
			key := []byte("overlap")
			m.onLock = func(_ context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
				if req.PessimisticLock().Mutations[0].Op == kvrpcpb.Op_PessimisticLock {
					return normalLockResp(), nil
				}
				return lockResp(&kvrpcpb.PessimisticLockResponse{}), nil
			}
			m.onPre = func(req *kvrpcpb.PrewriteRequest) (*tikvrpc.Response, error) {
				require.Equal(t, kvrpcpb.Op_SharedLock, req.Mutations[0].Op)
				return &tikvrpc.Response{Resp: &kvrpcpb.PrewriteResponse{}}, nil
			}
			gate := m.gateRollback(t, nil)

			xTS := m.txn.StartTS() + 1
			m.txn.StartAggressiveLocking()
			require.NoError(t, m.txn.LockKeys(ctx, xLockCtx(xTS, kv.LockNoWait), key))
			m.txn.RetryAggressiveLocking(ctx)
			m.txn.RetryAggressiveLocking(ctx)
			<-gate.started

			require.NoError(t, m.txn.LockKeys(ctx, sharedReadCtx(xTS), []byte("other")))
			dl := sharedReadCtx(xTS, kv.LockAlwaysWait)
			dl.MaxExecutionDeadline = time.Now().Add(20 * time.Millisecond)
			require.ErrorContains(t, m.txn.LockKeys(ctx, dl, key), "query interrupted")

			done := make(chan error, 1)
			go func() { done <- m.txn.LockKeys(ctx, sharedReadCtx(xTS+1, kv.LockAlwaysWait), key) }()
			synctest.Wait()
			require.Equal(t, []tikvrpc.CmdType{tikvrpc.CmdPessimisticLock, tikvrpc.CmdPessimisticRollback, tikvrpc.CmdPessimisticLock}, m.recordedCalls())
			gate.unblock()
			require.NoError(t, <-done)
			m.txn.DoneAggressiveLocking(ctx)
			require.NoError(t, m.txn.Commit(ctx))
		})
	})

	t.Run("failed exclusive rollback scoping across TS and modes", func(t *testing.T) {
		keyA, keyB := []byte("uncertain-a"), []byte("uncertain-b")
		setupFailedX := func(t *testing.T) (*sharedPrimaryMock, uint64) {
			t.Helper()
			m := newSharedPrimaryMock(t)
			m.onLock = func(context.Context, *tikvrpc.Request) (*tikvrpc.Response, error) {
				if m.lockCalls.Load() == 1 {
					return abortLockResp("lock failed"), nil
				}
				return lockResp(&kvrpcpb.PessimisticLockResponse{}), nil
			}
			m.onRoll = func(context.Context, *tikvrpc.Request) (*tikvrpc.Response, error) { return nil, context.Canceled }
			m.onPre = func(*kvrpcpb.PrewriteRequest) (*tikvrpc.Response, error) {
				return &tikvrpc.Response{Resp: &kvrpcpb.PrewriteResponse{}}, nil
			}
			xTS := m.txn.StartTS() + 1
			require.Error(t, m.txn.LockKeys(ctx, xLockCtx(xTS, kv.LockNoWait), keyA, keyB))
			m.store.WaitGroup().Wait()
			return m, xTS
		}

		// Same TS and LockOnlyIfExists fail without RPC; ordinary newer-TS exclusive retry succeeds and commits.
		m, xTS := setupFailedX(t)
		require.ErrorIs(t, m.txn.LockKeys(ctx, xLockCtx(xTS, kv.LockNoWait), keyA), context.Canceled)
		loie := xLockCtx(xTS+1, kv.LockNoWait)
		loie.LockOnlyIfExists = true
		loie.InitReturnValues(1)
		require.ErrorIs(t, m.txn.LockKeys(ctx, loie, keyA), context.Canceled)
		require.Equal(t, int32(1), m.lockCalls.Load())
		require.NoError(t, m.txn.LockKeys(ctx, xLockCtx(xTS+1, kv.LockNoWait), keyA))
		require.NoError(t, m.txn.LockKeys(ctx, sharedReadCtx(xTS+2), keyA))
		require.Equal(t, int32(2), m.lockCalls.Load())
		require.NoError(t, m.txn.Set(keyA, []byte("val")))
		require.NoError(t, m.txn.Commit(ctx))

		// Overlapping shared read at newer TS returns ErrSharedLockLost and poisons Commit.
		m2, xTS2 := setupFailedX(t)
		err := m2.txn.LockKeys(ctx, sharedReadCtx(xTS2+1), keyA)
		var lost *tikverr.ErrSharedLockLost
		require.ErrorAs(t, err, &lost)
		require.Equal(t, keyA, lost.Key)
		require.Equal(t, int32(1), m2.lockCalls.Load())
		require.Same(t, err, m2.txn.Commit(ctx))
		require.False(t, m2.txn.Valid())
		require.NotContains(t, m2.recordedCalls(), tikvrpc.CmdPrewrite)
		require.ErrorIs(t, m2.txn.Rollback(), tikverr.ErrInvalidTxn)

		// Only keyA was superseded. The same batch still covers keyB.
		m3, xTS3 := setupFailedX(t)
		require.NoError(t, m3.txn.LockKeys(ctx, xLockCtx(xTS3+1, kv.LockNoWait), keyA))
		err = m3.txn.LockKeys(ctx, sharedReadCtx(xTS3+2), keyA, keyB)
		require.ErrorAs(t, err, &lost)
		require.Equal(t, keyB, lost.Key)
		require.ErrorContains(t, err, context.Canceled.Error())
		require.NotErrorIs(t, err, context.Canceled)
		require.Equal(t, int32(2), m3.lockCalls.Load())
		require.Same(t, err, m3.txn.Commit(ctx))

		// A commit overlapping only keyB must also identify keyB.
		m4, xTS4 := setupFailedX(t)
		require.NoError(t, m4.txn.LockKeys(ctx, sharedReadCtx(xTS4+1), []byte("other")))
		require.NoError(t, m4.txn.Set(keyB, []byte("val")))
		require.ErrorAs(t, m4.txn.Commit(ctx), &lost)
		require.Equal(t, keyB, lost.Key)

		t.Run("redact overlap and rollback cause", func(t *testing.T) {
			orig := pingcaperrors.RedactLogEnabled.Load()
			pingcaperrors.RedactLogEnabled.Store(pingcaperrors.RedactLogEnable)
			t.Cleanup(func() { pingcaperrors.RedactLogEnabled.Store(orig) })
			m, ts := setupFailedX(t)
			err := m.txn.LockKeys(ctx, sharedReadCtx(ts+1), keyB)
			var lost *tikverr.ErrSharedLockLost
			require.ErrorAs(t, err, &lost)
			require.Equal(t, []byte{'?'}, lost.Key)
			require.ErrorContains(t, err, fmt.Sprintf("%T", context.Canceled))
			require.NotContains(t, err.Error(), context.Canceled.Error())
			require.NotContains(t, err.Error(), string(keyB))
		})
	})

	t.Run("failed shared rollback blocks newer exclusive lock", func(t *testing.T) {
		keyA, keyB := []byte("k1"), []byte("k2")
		m := newTwoRegionMock(t, keyB)
		m.onLock = func(_ context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
			if bytes.Equal(req.PessimisticLock().Mutations[0].Key, keyB) {
				return abortLockResp("region 2 failed"), nil
			}
			return lockResp(&kvrpcpb.PessimisticLockResponse{}), nil
		}
		m.onRoll = func(context.Context, *tikvrpc.Request) (*tikvrpc.Response, error) { return nil, context.Canceled }
		require.NoError(t, m.txn.LockKeys(ctx, xLockCtx(m.txn.StartTS()+1, kv.LockNoWait), []byte("pk")))
		legacyShare := xLockCtx(m.txn.StartTS()+2, kv.LockNoWait)
		legacyShare.InShareMode = true
		require.Error(t, m.txn.LockKeys(ctx, legacyShare, keyA, keyB))
		m.store.WaitGroup().Wait()
		callsBefore := m.lockCalls.Load()
		require.ErrorIs(t, m.txn.LockKeys(ctx, xLockCtx(m.txn.StartTS()+10, kv.LockNoWait), keyA), context.Canceled)
		require.Equal(t, callsBefore, m.lockCalls.Load())
	})
}

func TestSharedPendingRollbackConcurrentAbort(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newSharedPrimaryMock(t)
		ctx, ts := context.Background(), m.txn.StartTS()+1
		require.NoError(t, m.txn.LockKeys(ctx, sharedReadCtx(ts), []byte("primary")))
		a, b := []byte("a"), []byte("b")
		releaseA, releaseB := make(chan struct{}), make(chan struct{})
		m.onRoll = func(_ context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
			switch string(req.PessimisticRollback().Keys[0]) {
			case "a":
				<-releaseA
			case "b":
				<-releaseB
				return rollbackAbortResp("rollback failed"), nil
			}
			return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticRollbackResponse{}}, nil
		}
		m.txn.startAsyncPessimisticRollback(ctx, [][]byte{a}, ts, true, true)
		failing := m.txn.startAsyncPessimisticRollback(ctx, [][]byte{b}, ts, true, true)
		done := make(chan error, 1)
		go func() { done <- m.txn.LockKeys(ctx, sharedReadCtx(ts+1, kv.LockAlwaysWait), a) }()
		synctest.Wait()
		assert.Empty(t, done)
		close(releaseB)
		<-failing.done
		close(releaseA)
		err := <-done
		var lost *tikverr.ErrSharedLockLost
		require.ErrorAs(t, err, &lost)
		require.Equal(t, b, lost.Key)
		require.Equal(t, int32(1), m.lockCalls.Load())
		require.Same(t, err, m.txn.Commit(ctx))
		require.NotContains(t, m.recordedCalls(), tikvrpc.CmdPrewrite)
	})
}

func TestSharedPendingRollbackWaitBudgetAndKill(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newSharedPrimaryMock(t)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		ts, key := m.txn.StartTS()+1, []byte("key")
		var killed uint32
		m.txn.SetVars(kv.NewVariables(&killed))
		require.NoError(t, m.txn.LockKeys(ctx, sharedReadCtx(ts), []byte("primary")))
		gate := m.gateRollback(t, nil)
		rollback := m.txn.startAsyncPessimisticRollback(ctx, [][]byte{key}, ts, true, true)
		<-gate.started
		start := time.Now()
		expired := sharedReadCtx(ts + 1)
		expired.MaxExecutionDeadline = start
		require.ErrorIs(t, m.txn.LockKeys(ctx, expired, key), tikverr.ErrQueryInterruptedWithSignal{Signal: MaxExecTimeExceededSignal})
		require.ErrorIs(t, m.txn.LockKeys(ctx, sharedReadCtx(ts+1), key), tikverr.ErrLockAcquireFailAndNoWaitSet)
		require.ErrorIs(t, m.txn.LockKeys(ctx, sharedReadCtx(ts+1, 0), key), tikverr.ErrLockWaitTimeout)
		require.Zero(t, time.Since(start))
		lock := sharedReadCtx(ts+1, 20)
		time.Sleep(5 * time.Millisecond)
		require.ErrorIs(t, m.txn.LockKeys(ctx, lock, key), tikverr.ErrLockWaitTimeout)
		require.Equal(t, 20*time.Millisecond, time.Since(start))
		lock = sharedReadCtx(ts+1, 20)
		lock.WaitStartTime = time.Time{}
		require.ErrorIs(t, m.txn.LockKeys(ctx, lock, key), tikverr.ErrLockWaitTimeout)
		require.Equal(t, 40*time.Millisecond, time.Since(start))

		done := make(chan error, 1)
		go func() { done <- m.txn.LockKeys(ctx, sharedReadCtx(ts+1, kv.LockAlwaysWait), key) }()
		synctest.Wait()
		require.Empty(t, done)
		atomic.StoreUint32(&killed, 1)
		require.ErrorIs(t, <-done, tikverr.ErrQueryInterruptedWithSignal{Signal: 1})
		require.NoError(t, ctx.Err())
		require.Equal(t, int32(1), m.lockCalls.Load())
		_, tracked := m.txn.pendingRollbacks.Load(rollback)
		require.True(t, tracked)
		require.False(t, gate.done.Load())
		gate.unblock()
		<-rollback.done
		require.NoError(t, rollback.err)
		require.Zero(t, m.txn.pendingRollbacksCount.Load())
		atomic.StoreUint32(&killed, 0)
		require.NoError(t, m.txn.LockKeys(ctx, sharedReadCtx(ts+2), key))
		require.Equal(t, int32(2), m.lockCalls.Load())
	})
}

func TestSharedRollbackCompletionAtDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, failure := range []error{nil, context.Canceled} {
			txn := &KVTxn{vars: kv.NewVariables(nil)}
			rollback := &pessimisticRollbackResult{done: make(chan struct{}), err: failure}
			// Hold the waiter at the kill check until both channels are ready.
			txn.vars.KillSignalHandler = testKillSignalHandler(func() error {
				close(rollback.done)
				time.Sleep(20 * time.Millisecond)
				return nil
			})
			err := txn.waitForRollback(context.Background(), sharedReadCtx(1, 20), rollback, []byte("key"), true, true)
			if failure == nil {
				require.ErrorIs(t, err, tikverr.ErrLockWaitTimeout)
				require.NoError(t, txn.getSharedLockAbortErr())
			} else {
				var lost *tikverr.ErrSharedLockLost
				require.ErrorAs(t, err, &lost)
				require.Same(t, err, txn.getSharedLockAbortErr())
			}
		}
	})
}

func TestPessimisticLockResolvingScope(t *testing.T) {
	m := newSharedPrimaryMock(t)
	m.store.resolver = txnlock.NewLockResolver(m.store)
	defer m.store.resolver.Close()
	key, primary := []byte("blocked"), []byte("holder-primary")
	holderTS := m.txn.StartTS() - 1
	var duringResolve []txnlock.ResolvingLock
	m.onStatus = func(*kvrpcpb.CheckTxnStatusRequest) (*tikvrpc.Response, error) {
		duringResolve = m.store.GetLockResolver().Resolving()
		return &tikvrpc.Response{Resp: &kvrpcpb.CheckTxnStatusResponse{LockTtl: 60000}}, nil
	}
	m.onLock = func(context.Context, *tikvrpc.Request) (*tikvrpc.Response, error) {
		if m.lockCalls.Load() == 1 {
			info := &kvrpcpb.LockInfo{Key: key, PrimaryLock: primary, LockVersion: holderTS,
				LockType: kvrpcpb.Op_PessimisticLock, LockTtl: 60000}
			return lockResp(&kvrpcpb.PessimisticLockResponse{Errors: []*kvrpcpb.KeyError{{Locked: info}}}), nil
		}
		// The retry is still waiting for TiKV's response.
		assert.Empty(t, m.store.GetLockResolver().Resolving())
		return lockResp(&kvrpcpb.PessimisticLockResponse{}), nil
	}

	require.NoError(t, m.txn.LockKeys(context.Background(), xLockCtx(m.txn.StartTS()+1, kv.LockAlwaysWait), key))
	require.Equal(t, int32(2), m.lockCalls.Load())
	require.Equal(t, []txnlock.ResolvingLock{{
		TxnID: m.txn.StartTS(), LockTxnID: holderTS, Key: key, Primary: primary,
	}}, duringResolve)
}

// LockWaitTime==0 sends NOWAIT, skips CheckTxnStatus for recent locks, and retries only if all blockers expired.
func TestZeroLockWaitBudget(t *testing.T) {
	for _, tc := range []struct {
		name                          string
		recent, force, expired, mixed bool
	}{
		{name: "recent", recent: true},
		{name: "recent force-lock", recent: true, force: true},
		{name: "resolver live"},
		{name: "resolver expired", expired: true},
		{name: "resolved one blocker but skipped a live holder", expired: true, mixed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newSharedPrimaryMock(t)
			m.store.resolver = txnlock.NewLockResolver(m.store)
			defer m.store.resolver.Close()
			key, holderTS := []byte("blocked"), m.txn.StartTS()-1
			var statusCalls int
			var resolved bool
			m.onLock = func(_ context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
				require.Equal(t, kv.LockNoWait, req.PessimisticLock().WaitTimeout)
				if resolved {
					return lockResp(&kvrpcpb.PessimisticLockResponse{}), nil
				}
				if m.lockCalls.Load() > 1 {
					return abortLockResp("retried a live blocker"), nil
				}
				info := &kvrpcpb.LockInfo{Key: key, PrimaryLock: []byte("holder-primary"), LockVersion: holderTS,
					LockType: kvrpcpb.Op_PessimisticLock, LockTtl: 60000}
				if tc.recent {
					info.DurationToLastUpdateMs = 1
				}
				if tc.mixed {
					info = &kvrpcpb.LockInfo{SharedLockInfos: []*kvrpcpb.LockInfo{
						info, {Key: key, LockVersion: holderTS - 1, DurationToLastUpdateMs: 1},
					}}
				}
				resp := &kvrpcpb.PessimisticLockResponse{Errors: []*kvrpcpb.KeyError{{Locked: info}}}
				if tc.force {
					resp.Results = []*kvrpcpb.PessimisticLockKeyResult{{Type: kvrpcpb.PessimisticLockKeyResultType_LockResultFailed}}
				}
				return lockResp(resp), nil
			}
			m.onStatus = func(*kvrpcpb.CheckTxnStatusRequest) (*tikvrpc.Response, error) {
				statusCalls++
				if tc.expired {
					return &tikvrpc.Response{Resp: &kvrpcpb.CheckTxnStatusResponse{Action: kvrpcpb.Action_TTLExpirePessimisticRollback}}, nil
				}
				return &tikvrpc.Response{Resp: &kvrpcpb.CheckTxnStatusResponse{LockTtl: 60000}}, nil
			}
			m.onRoll = func(_ context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
				resolved = resolved || req.PessimisticRollback().StartVersion == holderTS
				return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticRollbackResponse{}}, nil
			}
			if tc.force {
				m.txn.StartAggressiveLocking()
			}
			err := m.txn.LockKeys(context.Background(), xLockCtx(m.txn.StartTS()+1, 0), key)
			m.store.WaitGroup().Wait()
			if tc.expired && !tc.mixed {
				require.NoError(t, err)
				require.True(t, resolved)
				require.Equal(t, int32(2), m.lockCalls.Load())
			} else {
				require.ErrorIs(t, err, tikverr.ErrLockWaitTimeout)
				require.Equal(t, int32(1), m.lockCalls.Load())
			}
			wantStatus := 1
			if tc.recent {
				wantStatus = 0
			}
			require.Equal(t, wantStatus, statusCalls)
		})
	}
}

// SharedLockWaitQueueFull consumes lock-wait budget and MaxExecutionDeadline with shrinking WaitTimeout retries.
func TestLockWaitBudgetOnServerIsBusy(t *testing.T) {
	for _, tc := range []struct {
		name     string
		wait     int64
		maxExec  time.Duration
		want     error
		wantMs   int64
		wantMany bool
	}{
		{name: "NOWAIT", wait: kv.LockNoWait, want: tikverr.ErrLockAcquireFailAndNoWaitSet},
		{name: "zero", wait: 0, want: tikverr.ErrLockWaitTimeout},
		{name: "shorter than one backoff", wait: 20, want: tikverr.ErrLockWaitTimeout, wantMs: 20},
		{name: "multiple retries", wait: 4000, want: tikverr.ErrLockWaitTimeout, wantMs: 4000, wantMany: true},
		{name: "LockAlwaysWait with MaxExecutionDeadline", wait: kv.LockAlwaysWait, maxExec: 20 * time.Millisecond, want: tikverr.ErrQueryInterruptedWithSignal{Signal: MaxExecTimeExceededSignal}, wantMs: 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := newSharedPrimaryMock(t)
				var waits []int64
				m.onLock = func(_ context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
					waits = append(waits, req.PessimisticLock().WaitTimeout)
					if len(waits) > 8 {
						return abortLockResp("too many requests"), nil
					}
					return tikvrpc.GenRegionErrorResp(req, &errorpb.Error{ServerIsBusy: &errorpb.ServerIsBusy{Reason: locate.SharedLockWaitQueueFullReason}})
				}
				start := time.Now()
				lockCtx := kv.NewLockCtx(m.txn.StartTS()+1, tc.wait, start)
				if tc.maxExec > 0 {
					lockCtx.MaxExecutionDeadline = start.Add(tc.maxExec)
				}
				require.ErrorIs(t, m.txn.LockKeys(context.Background(), lockCtx, []byte("key")), tc.want)
				require.Equal(t, tc.wantMs, time.Since(start).Milliseconds())
				if tc.wantMany {
					require.Greater(t, len(waits), 1)
					for i := 1; i < len(waits); i++ {
						require.Positive(t, waits[i])
						require.Less(t, waits[i], waits[i-1])
					}
				} else {
					require.Len(t, waits, 1)
				}
			})
		})
	}
}

// Ordinary ServerIsBusy and StaleCommand stay on region retry instead of faking lock conflict.
func TestOrdinaryServerIsBusyAndStaleCommandDoNotFakeLockConflict(t *testing.T) {
	for _, tc := range []struct {
		name      string
		regionErr *errorpb.Error
	}{
		{"ordinary ServerIsBusy", &errorpb.Error{ServerIsBusy: &errorpb.ServerIsBusy{Reason: "scheduler is too busy"}}},
		{"StaleCommand", &errorpb.Error{StaleCommand: &errorpb.StaleCommand{}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := newSharedPrimaryMock(t)
				m.onLock = func(_ context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
					if m.lockCalls.Load() == 1 {
						return tikvrpc.GenRegionErrorResp(req, tc.regionErr)
					}
					return lockResp(&kvrpcpb.PessimisticLockResponse{}), nil
				}
				require.NoError(t, m.txn.LockKeys(context.Background(), xLockCtx(m.txn.StartTS()+1, kv.LockNoWait), []byte("key")))
				require.Equal(t, int32(2), m.lockCalls.Load())
			})
		})
	}
}

// Async rollback outlives statement cancel and RPCCanceller, yet honors store cancel before or during the RPC.
func TestAsyncPessimisticRollbackCancellation(t *testing.T) {
	ctx, keyA, keyB := context.Background(), []byte("cancel-a"), []byte("cancel-b")
	for _, tc := range []struct {
		name string
		run  func(*testing.T, *sharedPrimaryMock)
	}{
		{"survives statement cancel and RPCCanceller", func(t *testing.T, m *sharedPrimaryMock) {
			var rbErr atomic.Value
			var sawCanceller atomic.Bool
			gate := m.gateRollback(t, func(rbCtx context.Context) (*tikvrpc.Response, error) {
				sawCanceller.Store(rbCtx.Value(locate.RPCCancellerCtxKey{}) != nil)
				if err := rbCtx.Err(); err != nil {
					rbErr.Store(err)
					return nil, err
				}
				return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticRollbackResponse{}}, nil
			})
			stmtCtx, cancelStmt := context.WithCancel(ctx)
			rpcCanceller := locate.NewRPCanceller()
			stmtCtx = context.WithValue(stmtCtx, locate.RPCCancellerCtxKey{}, rpcCanceller)
			require.Error(t, m.txn.LockKeys(stmtCtx, xLockCtx(m.txn.StartTS()+1, kv.LockAlwaysWait), keyA, keyB))
			<-gate.started
			cancelStmt()
			rpcCanceller.CancelAll()
			gate.unblock()
			m.store.WaitGroup().Wait()
			require.False(t, sawCanceller.Load())
			require.Nil(t, rbErr.Load())
			require.NoError(t, m.txn.LockKeys(ctx, xLockCtx(m.txn.StartTS()+2, kv.LockAlwaysWait), keyA, keyB))
			require.Equal(t, int32(2), m.lockCalls.Load())
		}},
		{"honors store cancel", func(t *testing.T, m *sharedPrimaryMock) {
			storeCtx, cancelStore := context.WithCancel(ctx)
			defer cancelStore()
			m.store.ctx = storeCtx
			entered := make(chan struct{})
			var observed atomic.Bool
			m.onRoll = func(rbCtx context.Context, _ *tikvrpc.Request) (*tikvrpc.Response, error) {
				close(entered)
				<-rbCtx.Done()
				observed.Store(true)
				return nil, rbCtx.Err()
			}
			require.Error(t, m.txn.LockKeys(ctx, xLockCtx(m.txn.StartTS()+1, kv.LockAlwaysWait), keyA, keyB))
			<-entered
			cancelStore()
			m.store.WaitGroup().Wait()
			require.True(t, observed.Load())
		}},
		{"honors pre-canceled store", func(t *testing.T, m *sharedPrimaryMock) {
			storeCtx, cancelStore := context.WithCancel(ctx)
			cancelStore()
			m.store.ctx = storeCtx
			var sawLive atomic.Bool
			m.onRoll = func(rbCtx context.Context, _ *tikvrpc.Request) (*tikvrpc.Response, error) {
				sawLive.Store(rbCtx.Err() == nil)
				return nil, rbCtx.Err()
			}
			require.Error(t, m.txn.LockKeys(ctx, xLockCtx(m.txn.StartTS()+1, kv.LockAlwaysWait), keyA, keyB))
			m.store.WaitGroup().Wait()
			require.False(t, sawLive.Load())
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := newSharedPrimaryMock(t)
				m.onLock = func(context.Context, *tikvrpc.Request) (*tikvrpc.Response, error) {
					if m.lockCalls.Load() == 1 {
						return abortLockResp("lock failed"), nil
					}
					return lockResp(&kvrpcpb.PessimisticLockResponse{}), nil
				}
				tc.run(t, m)
			})
		})
	}
}

// Route rollback through the same store token check as the lock request.
type tokenLimitedStore struct{ *sharedPrimaryCommitStore }

func (s tokenLimitedStore) SendReq(bo *retry.Backoffer, req *tikvrpc.Request, region locate.RegionVerID, timeout time.Duration) (*tikvrpc.Response, error) {
	sender := locate.NewRegionRequestSender(s.cache, &s.client, s.oracle)
	resp, _, err := sender.SendReq(bo, req, region, timeout)
	return resp, err
}

func TestPessimisticLockStoreLimit(t *testing.T) {
	ctx, key := context.Background(), []byte("key")
	conditional := func(ts uint64) *kv.LockCtx {
		lock := xLockCtx(ts, kv.LockNoWait)
		lock.LockOnlyIfExists = true
		lock.InitReturnValues(1)
		return lock
	}
	for _, tc := range []struct {
		name          string
		shared, retry bool
		fair, prior   bool
	}{
		{name: "conditional retry"},
		{name: "shared read then commit", shared: true},
		{name: "rejected after dispatch", retry: true},
		{name: "fair lock then shared read", fair: true},
		{name: "fair retry requests values", fair: true, prior: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newSharedPrimaryMock(t)
			m.txn.KVTxn.store = tokenLimitedStore{m.store}
			defer kv.StoreLimit.Store(kv.StoreLimit.Load())
			kv.StoreLimit.Store(1)
			ts := m.txn.StartTS() + 1
			lock := conditional(ts)
			if tc.shared {
				lock = sharedReadCtx(ts)
			}
			if tc.fair {
				m.txn.StartAggressiveLocking()
				lock = xLockCtx(ts, kv.LockNoWait)
				if tc.prior {
					m.onLock = func(context.Context, *tikvrpc.Request) (*tikvrpc.Response, error) {
						return normalLockResp(), nil
					}
					require.NoError(t, m.txn.LockKeys(ctx, lock, key))
					m.txn.RetryAggressiveLocking(ctx)
					lock = xLockCtx(ts+1, kv.LockNoWait)
					lock.InitReturnValues(1)
				}
			}
			m.onLock = func(_ context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
				if tc.retry {
					kv.StoreLimit.Store(1)
					return tikvrpc.GenRegionErrorResp(req, &errorpb.Error{StaleCommand: &errorpb.StaleCommand{}})
				}
				return lockResp(&kvrpcpb.PessimisticLockResponse{Values: [][]byte{[]byte("v")}, NotFounds: []bool{false}}), nil
			}
			// Hold one token until any compensating rollback has finished.
			if tc.retry {
				kv.StoreLimit.Store(2) // Admit only the first lock attempt.
			}
			var lockErr error
			holder := &fnClient{onSend: func(context.Context, string, *tikvrpc.Request, time.Duration) (*tikvrpc.Response, error) {
				lockErr = m.txn.LockKeys(ctx, lock, key)
				m.store.WaitGroup().Wait()
				return &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{}}, nil
			}}
			bo := retry.NewBackoffer(ctx, 1000)
			loc, err := m.store.cache.LocateKey(bo, key)
			require.NoError(t, err)
			sender := locate.NewRegionRequestSender(m.store.cache, holder, m.store.oracle)
			_, _, err = sender.SendReq(bo, tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{Key: key, Version: ts}), loc.Region, time.Second)
			require.NoError(t, err)
			var limit *tikverr.ErrTokenLimit
			require.ErrorAs(t, lockErr, &limit)
			if tc.retry || tc.prior {
				require.Equal(t, int64(1), lock.Stats.LockRPCCount)
				require.Equal(t, []tikvrpc.CmdType{tikvrpc.CmdPessimisticLock}, m.recordedCalls())
				require.EqualValues(t, 1, m.txn.pendingRollbacksCount.Load())
				return
			}
			assert.Empty(t, m.recordedCalls())
			assert.Zero(t, m.txn.pendingRollbacksCount.Load())
			if tc.fair {
				m.txn.CancelAggressiveLocking(ctx)
				m.txn.StartAggressiveLocking()
				require.NoError(t, m.txn.LockKeys(ctx, sharedReadCtx(ts+1), key))
				require.Equal(t, int32(1), m.lockCalls.Load())
			} else if tc.shared {
				m.onPre = func(*kvrpcpb.PrewriteRequest) (*tikvrpc.Response, error) {
					return &tikvrpc.Response{Resp: &kvrpcpb.PrewriteResponse{}}, nil
				}
				require.NoError(t, m.txn.Set(key, []byte("v")))
				require.NoError(t, m.txn.Commit(ctx))
				require.Contains(t, m.recordedCalls(), tikvrpc.CmdCommit)
			} else {
				require.NoError(t, m.txn.LockKeys(ctx, conditional(ts+1), key))
				require.Equal(t, int32(1), m.lockCalls.Load())
			}
		})
	}
}

// Clean single-attempt WriteConflict/NOWAIT/LockWaitTimeout skips no-op rollback,
// while region splits and SendReq retries still roll back.
func TestWriteConflictAndNoWaitRollbackDecision(t *testing.T) {
	ctx, keyA, keyB := context.Background(), []byte("k1"), []byte("k2")

	t.Run("fair retry conflict still rolls back previous lock", func(t *testing.T) {
		m := newSharedPrimaryMock(t)
		m.txn.StartAggressiveLocking()
		m.onLock = func(context.Context, *tikvrpc.Request) (*tikvrpc.Response, error) {
			if m.lockCalls.Load() == 1 {
				return normalLockResp(), nil
			}
			return conflictLockResp(m.txn.StartTS(), keyA), nil
		}
		require.NoError(t, m.txn.LockKeys(ctx, xLockCtx(m.txn.StartTS()+1, kv.LockNoWait), keyA))
		m.txn.RetryAggressiveLocking(ctx)
		lock := xLockCtx(m.txn.StartTS()+2, kv.LockNoWait)
		lock.InitReturnValues(1)
		require.True(t, tikverr.IsErrWriteConflict(m.txn.LockKeys(ctx, lock, keyA)))
		m.store.WaitGroup().Wait()
		require.Contains(t, m.recordedCalls(), tikvrpc.CmdPessimisticRollback)
	})

	t.Run("clean single-region WriteConflict skips rollback", func(t *testing.T) {
		m := newSharedPrimaryMock(t)
		m.onLock = func(context.Context, *tikvrpc.Request) (*tikvrpc.Response, error) {
			return conflictLockResp(m.txn.StartTS(), keyB), nil
		}
		require.True(t, tikverr.IsErrWriteConflict(m.txn.LockKeys(ctx, sharedReadCtx(m.txn.StartTS()+1), keyA, keyB)))
		m.store.WaitGroup().Wait()
		require.Equal(t, int32(1), m.lockCalls.Load())
		require.NotContains(t, m.recordedCalls(), tikvrpc.CmdPessimisticRollback)
		require.Nil(t, m.txn.committer.primaryKey)
	})

	for _, tc := range []struct {
		name    string
		wait    int64
		queue   bool
		wantErr error
	}{
		{"NOWAIT skips rollback", kv.LockNoWait, false, tikverr.ErrLockAcquireFailAndNoWaitSet},
		{"LockWaitTimeout skips rollback", 0, false, tikverr.ErrLockWaitTimeout},
		{"WaitQueueFull NOWAIT skips rollback", kv.LockNoWait, true, tikverr.ErrLockAcquireFailAndNoWaitSet},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newSharedPrimaryMock(t)
			m.onLock = func(_ context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
				if !bytes.Equal(req.PessimisticLock().Mutations[0].Key, keyB) {
					return lockResp(&kvrpcpb.PessimisticLockResponse{}), nil
				}
				if tc.queue {
					return tikvrpc.GenRegionErrorResp(req, &errorpb.Error{ServerIsBusy: &errorpb.ServerIsBusy{Reason: locate.SharedLockWaitQueueFullReason}})
				}
				return recentLockedResp(keyB, m.txn.StartTS()+1), nil
			}
			m.onPre = func(*kvrpcpb.PrewriteRequest) (*tikvrpc.Response, error) {
				return &tikvrpc.Response{Resp: &kvrpcpb.PrewriteResponse{}}, nil
			}
			require.NoError(t, m.txn.LockKeys(ctx, sharedReadCtx(m.txn.StartTS()+1), keyA))
			require.ErrorIs(t, m.txn.LockKeys(ctx, sharedReadCtx(m.txn.StartTS()+2, tc.wait), keyB), tc.wantErr)
			m.store.WaitGroup().Wait()
			require.NotContains(t, m.recordedCalls(), tikvrpc.CmdPessimisticRollback)
			require.NoError(t, m.txn.Commit(ctx))
		})
	}

	t.Run("EpochNotMatch split still rolls back", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			m := newSharedPrimaryMock(t)
			pd := &splitPDClient{splitKey: keyB}
			m.store.cache.SetPDClient(pd)
			var lockedK1, rolledBackK1 atomic.Bool
			m.onLock = func(_ context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
				if m.lockCalls.Load() == 1 {
					pd.split.Store(true)
					return tikvrpc.GenRegionErrorResp(req, &errorpb.Error{EpochNotMatch: &errorpb.EpochNotMatch{}})
				}
				if bytes.Equal(req.PessimisticLock().Mutations[0].Key, keyA) {
					lockedK1.Store(true)
					return lockResp(&kvrpcpb.PessimisticLockResponse{}), nil
				}
				return conflictLockResp(m.txn.StartTS(), keyB), nil
			}
			m.onRoll = func(_ context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
				for _, k := range req.PessimisticRollback().Keys {
					if bytes.Equal(k, keyA) {
						rolledBackK1.Store(true)
					}
				}
				return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticRollbackResponse{}}, nil
			}
			require.True(t, tikverr.IsErrWriteConflict(m.txn.LockKeys(ctx, sharedReadCtx(m.txn.StartTS()+1), keyA, keyB)))
			m.store.WaitGroup().Wait()
			require.True(t, lockedK1.Load())
			require.True(t, rolledBackK1.Load())
			require.Nil(t, m.txn.committer.primaryKey)
		})
	})

	t.Run("SendReq retry before WriteConflict still rolls back", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			m := newSharedPrimaryMock(t)
			m.onLock = func(_ context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
				if m.lockCalls.Load() == 1 {
					return tikvrpc.GenRegionErrorResp(req, &errorpb.Error{ServerIsBusy: &errorpb.ServerIsBusy{Reason: "scheduler is too busy"}})
				}
				return conflictLockResp(m.txn.StartTS(), keyB), nil
			}
			lockCtx := sharedReadCtx(m.txn.StartTS() + 1)
			require.True(t, tikverr.IsErrWriteConflict(m.txn.LockKeys(ctx, lockCtx, keyA, keyB)))
			m.store.WaitGroup().Wait()
			require.Equal(t, int64(1), lockCtx.Stats.LockRPCCount)
			require.Equal(t, []tikvrpc.CmdType{tikvrpc.CmdPessimisticLock, tikvrpc.CmdPessimisticLock, tikvrpc.CmdPessimisticRollback}, m.recordedCalls())
			require.Nil(t, m.txn.committer.primaryKey)
		})
	})
}

func TestSharedSingleKeyWriteConflictRollback(t *testing.T) {
	for _, retryRequest := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			m := newSharedPrimaryMock(t)
			key := []byte("key")
			m.onLock = func(_ context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
				if retryRequest && m.lockCalls.Load() == 1 {
					return tikvrpc.GenRegionErrorResp(req, &errorpb.Error{ServerIsBusy: &errorpb.ServerIsBusy{Reason: "scheduler is too busy"}})
				}
				return conflictLockResp(m.txn.StartTS(), key), nil
			}
			lock := sharedReadCtx(m.txn.StartTS() + 1)
			if !retryRequest {
				require.True(t, tikverr.IsErrWriteConflict(m.txn.LockKeys(context.Background(), lock, key)))
				m.store.WaitGroup().Wait()
				require.NotContains(t, m.recordedCalls(), tikvrpc.CmdPessimisticRollback)
				return
			}
			gate := m.gateRollback(t, nil)
			done := make(chan error, 1)
			go func() { done <- m.txn.LockKeys(context.Background(), lock, key) }()
			select {
			case <-gate.started:
				synctest.Wait()
				require.Empty(t, done)
				gate.unblock()
			case <-done:
				t.Fatal("returned before rollback")
			}
			require.True(t, tikverr.IsErrWriteConflict(<-done))
			require.True(t, gate.done.Load())
		})
	}
}

func TestSharedPrimaryKeyExistRollback(t *testing.T) {
	for _, retryRequest := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			m := newSharedPrimaryMock(t)
			ctx, key := context.Background(), []byte("insert")
			require.NoError(t, m.txn.LockKeys(ctx, sharedReadCtx(m.txn.StartTS()+1), []byte("read")))
			m.txn.GetMemBuffer().UpdateFlags(key, kv.SetPresumeKeyNotExists)
			m.onLock = func(_ context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
				mutation := req.PessimisticLock().Mutations[0]
				assert.Equal(t, kvrpcpb.Op_PessimisticLock, mutation.Op)
				assert.Equal(t, kvrpcpb.Assertion_NotExist, mutation.Assertion)
				if retryRequest && m.lockCalls.Load() == 2 {
					return tikvrpc.GenRegionErrorResp(req, &errorpb.Error{ServerIsBusy: &errorpb.ServerIsBusy{Reason: "scheduler is too busy"}})
				}
				return lockResp(&kvrpcpb.PessimisticLockResponse{
					Errors: []*kvrpcpb.KeyError{{AlreadyExist: &kvrpcpb.AlreadyExist{Key: key}}},
				}), nil
			}
			err := m.txn.LockKeys(ctx, xLockCtx(m.txn.StartTS()+2, kv.LockNoWait), key)
			require.True(t, tikverr.IsErrKeyExist(err))
			m.store.WaitGroup().Wait()
			require.Equal(t, retryRequest, slices.Contains(m.recordedCalls(), tikvrpc.CmdPessimisticRollback))
		})
	}
}

// Multi-region SFS WriteConflict waits for required rollback before returning, honors cancel/deadline,
// and poisons the shared txn with ErrSharedLockLost on rollback failure without blocking ordinary exclusive locks.
func TestSharedReadWriteConflictWaitsForRollback(t *testing.T) {
	keyA, keyB := []byte("k1"), []byte("k2")
	setupTwoRegion := func(t *testing.T) *sharedPrimaryMock {
		t.Helper()
		m := newTwoRegionMock(t, keyB)
		m.onLock = func(_ context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
			if bytes.Equal(req.PessimisticLock().Mutations[0].Key, keyA) {
				return lockResp(&kvrpcpb.PessimisticLockResponse{}), nil
			}
			return conflictLockResp(m.txn.StartTS(), keyB), nil
		}
		return m
	}
	startGated := func(t *testing.T, ctx context.Context, maxExec time.Duration, finish func(context.Context) (*tikvrpc.Response, error)) (*sharedPrimaryMock, *rollbackGate, <-chan error) {
		t.Helper()
		m := setupTwoRegion(t)
		lockCtx := sharedReadCtx(m.txn.StartTS() + 1)
		if maxExec > 0 {
			lockCtx.MaxExecutionDeadline = time.Now().Add(maxExec)
		}
		gate := m.gateRollback(t, finish)
		done := make(chan error, 1)
		go func() { done <- m.txn.LockKeys(ctx, lockCtx, keyA, keyB) }()
		<-gate.started
		return m, gate, done
	}

	t.Run("waits before returning WriteConflict", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			m, gate, done := startGated(t, context.Background(), 0, nil)
			synctest.Wait()
			require.Empty(t, done)
			gate.unblock()
			require.True(t, tikverr.IsErrWriteConflict(<-done))
			require.True(t, gate.done.Load())
			require.Nil(t, m.txn.committer.primaryKey)
		})
	})

	for _, tc := range []struct {
		name string
		resp *tikvrpc.Response
	}{
		{"rollback error poisons shared txn with ErrSharedLockLost", rollbackAbortResp("rollback failed")},
		{"missing rollback body poisons shared txn with ErrSharedLockLost", &tikvrpc.Response{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := setupTwoRegion(t)
				m.onRoll = func(context.Context, *tikvrpc.Request) (*tikvrpc.Response, error) {
					return tc.resp, nil
				}
				ctx := context.Background()
				err := m.txn.LockKeys(ctx, sharedReadCtx(m.txn.StartTS()+1), keyA, keyB)
				var lost *tikverr.ErrSharedLockLost
				require.ErrorAs(t, err, &lost)
				require.Empty(t, lost.Key)
				require.Nil(t, m.txn.committer.primaryKey)
				require.Same(t, err, m.txn.LockKeys(ctx, sharedReadCtx(m.txn.StartTS()+2), keyA))
				require.Same(t, err, m.txn.Commit(ctx))
				require.False(t, m.txn.Valid())
				require.NotContains(t, m.recordedCalls(), tikvrpc.CmdPrewrite)
				require.ErrorIs(t, m.txn.Rollback(), tikverr.ErrInvalidTxn)
			})
		})
	}

	t.Run("respects MaxExecutionDeadline", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			m, gate, done := startGated(t, context.Background(), 20*time.Millisecond, nil)
			require.ErrorContains(t, <-done, "query interrupted")
			require.Nil(t, m.txn.committer.primaryKey)
			gate.unblock()
		})
	})

	t.Run("early cancel resets primary and still poisons on rollback failure", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			stmtCtx, cancelStmt := context.WithCancel(context.Background())
			m, gate, done := startGated(t, stmtCtx, 0, func(context.Context) (*tikvrpc.Response, error) {
				return rollbackAbortResp("rollback failed"), nil
			})
			synctest.Wait()
			cancelStmt()
			require.ErrorIs(t, <-done, context.Canceled)
			require.Nil(t, m.txn.committer.primaryKey)
			gate.unblock()
			m.store.WaitGroup().Wait()

			ctx := context.Background()
			var lost *tikverr.ErrSharedLockLost
			err := m.txn.LockKeys(ctx, sharedReadCtx(m.txn.StartTS()+2), []byte("k3"))
			require.ErrorAs(t, err, &lost)
			require.Empty(t, lost.Key)
			require.Same(t, err, m.txn.Commit(ctx))
			require.False(t, m.txn.Valid())
			require.NotContains(t, m.recordedCalls(), tikvrpc.CmdPrewrite)
			require.ErrorIs(t, m.txn.Rollback(), tikverr.ErrInvalidTxn)
		})
	})

	t.Run("non-SFS exclusive WriteConflict stays async", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			m := setupTwoRegion(t)
			gate := m.gateRollback(t, nil)
			require.True(t, tikverr.IsErrWriteConflict(m.txn.LockKeys(context.Background(), xLockCtx(m.txn.StartTS()+1, kv.LockNoWait), keyA, keyB)))
			<-gate.started
			require.False(t, gate.done.Load())
			gate.unblock()
		})
	})
}

func TestSharedRollbackReadOnlyShortcut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		keyA, keyB := []byte("k1"), []byte("k2")
		m := newTwoRegionMock(t, keyB)
		m.onLock = func(_ context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
			if bytes.Equal(req.PessimisticLock().Mutations[0].Key, keyB) {
				return recentLockedResp(keyB, m.txn.StartTS()+1), nil
			}
			return lockResp(&kvrpcpb.PessimisticLockResponse{}), nil
		}
		gate := m.gateRollback(t, func(context.Context) (*tikvrpc.Response, error) {
			return nil, context.Canceled
		})

		err := m.txn.LockKeys(ctx, sharedReadCtx(m.txn.StartTS()+1, kv.LockNoWait), keyA, keyB)
		require.ErrorIs(t, err, tikverr.ErrLockAcquireFailAndNoWaitSet)
		<-gate.started
		require.Zero(t, m.txn.lockedCnt)
		require.Equal(t, int32(1), m.txn.pendingRollbacksCount.Load())
		assert.False(t, m.txn.IsReadOnly(), "rollback pending")

		gate.unblock()
		m.store.WaitGroup().Wait()
		require.Zero(t, m.txn.lockedCnt)
		abortErr := m.txn.getSharedLockAbortErr()
		var lost *tikverr.ErrSharedLockLost
		require.ErrorAs(t, abortErr, &lost)
		assert.False(t, m.txn.IsReadOnly(), "rollback failed")
		require.Same(t, abortErr, m.txn.Commit(ctx))
		require.NotContains(t, m.recordedCalls(), tikvrpc.CmdPrewrite)
	})
}

// Commit drains in-flight rollbacks before prewriting for both shared-primary and non-shared pessimistic txns.
func TestCommitDrainsPendingRollbacks(t *testing.T) {
	ctx := context.Background()
	setupSFSInFlightRollback := func(t *testing.T, finish func(context.Context) (*tikvrpc.Response, error)) (*sharedPrimaryMock, *rollbackGate) {
		t.Helper()
		key0, keyA, keyB := []byte("k0"), []byte("k1"), []byte("k2")
		m := newTwoRegionMock(t, keyB)
		m.onLock = func(_ context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
			if bytes.Equal(req.PessimisticLock().Mutations[0].Key, keyB) {
				return recentLockedResp(keyB, m.txn.StartTS()+1), nil
			}
			return lockResp(&kvrpcpb.PessimisticLockResponse{}), nil
		}
		gate := m.gateRollback(t, finish, keyA, keyB)
		require.NoError(t, m.txn.LockKeys(ctx, sharedReadCtx(m.txn.StartTS()+1), key0))
		require.ErrorIs(t, m.txn.LockKeys(ctx, sharedReadCtx(m.txn.StartTS()+2, kv.LockNoWait), keyA, keyB), tikverr.ErrLockAcquireFailAndNoWaitSet)
		<-gate.started
		return m, gate
	}

	t.Run("shared primary awaits rollback and poisons on failure", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			m, gate := setupSFSInFlightRollback(t, func(context.Context) (*tikvrpc.Response, error) {
				return nil, context.Canceled
			})
			done := make(chan error, 1)
			go func() { done <- m.txn.Commit(ctx) }()
			synctest.Wait()
			require.Empty(t, done)
			gate.unblock()
			var lost *tikverr.ErrSharedLockLost
			require.ErrorAs(t, <-done, &lost)
			require.Empty(t, lost.Key)
			require.ElementsMatch(t, [][]byte{[]byte("k0")}, gate.ungatedKeys())
			require.NotContains(t, m.recordedCalls(), tikvrpc.CmdPrewrite)
			require.False(t, m.txn.Valid())
			require.Equal(t, uint32(stateClosed), atomic.LoadUint32((*uint32)(&m.txn.committer.state)))
			require.ErrorIs(t, m.txn.Rollback(), tikverr.ErrInvalidTxn)
		})
	})

	t.Run("shared primary commit respects ctx cancel while draining", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			m, gate := setupSFSInFlightRollback(t, nil)
			commitCtx, cancelCommit := context.WithCancel(ctx)
			done := make(chan error, 1)
			go func() { done <- m.txn.Commit(commitCtx) }()
			synctest.Wait()
			cancelCommit()
			require.ErrorIs(t, <-done, context.Canceled)
			require.ElementsMatch(t, [][]byte{[]byte("k0")}, gate.ungatedKeys())
			require.NotContains(t, m.recordedCalls(), tikvrpc.CmdPrewrite)
			require.False(t, m.txn.Valid())
			require.Equal(t, uint32(stateClosed), atomic.LoadUint32((*uint32)(&m.txn.committer.state)))
			require.ErrorIs(t, m.txn.Rollback(), tikverr.ErrInvalidTxn)
			require.False(t, gate.done.Load())
			gate.unblock()
		})
	})

	t.Run("failed first shared read rollback drains before committing unrelated key", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			keyA, keyB, keyC := []byte("k1"), []byte("k2"), []byte("k3")
			m := newTwoRegionMock(t, keyB)
			m.onLock = func(_ context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
				if bytes.Equal(req.PessimisticLock().Mutations[0].Key, keyB) {
					return recentLockedResp(keyB, m.txn.StartTS()+1), nil
				}
				return lockResp(&kvrpcpb.PessimisticLockResponse{}), nil
			}
			gate := m.gateRollback(t, func(context.Context) (*tikvrpc.Response, error) {
				return nil, context.Canceled
			}, keyA, keyB)
			require.ErrorIs(t, m.txn.LockKeys(ctx, sharedReadCtx(m.txn.StartTS()+1, kv.LockNoWait), keyA, keyB), tikverr.ErrLockAcquireFailAndNoWaitSet)
			require.False(t, m.txn.usesSharedLockPrimary)
			<-gate.started
			require.NoError(t, m.txn.Set(keyC, []byte("val")))

			done := make(chan error, 1)
			go func() { done <- m.txn.Commit(ctx) }()
			synctest.Wait()
			require.Empty(t, done)
			gate.unblock()
			var lost *tikverr.ErrSharedLockLost
			require.ErrorAs(t, <-done, &lost)
			require.Empty(t, lost.Key)
			require.NotContains(t, m.recordedCalls(), tikvrpc.CmdPrewrite)
			require.False(t, m.txn.Valid())
			require.ErrorIs(t, m.txn.Rollback(), tikverr.ErrInvalidTxn)
		})
	})

	t.Run("early commit abort cleans up retained aggressive locking keys", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			keyA, keyB, keyC := []byte("k1"), []byte("k2"), []byte("k3")
			m := newTwoRegionMock(t, keyB)
			m.onLock = func(_ context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
				if bytes.Equal(req.PessimisticLock().Mutations[0].Key, keyB) {
					return recentLockedResp(keyB, m.txn.StartTS()+1), nil
				}
				if req.PessimisticLock().Mutations[0].Op == kvrpcpb.Op_PessimisticLock {
					return normalLockResp(), nil
				}
				return lockResp(&kvrpcpb.PessimisticLockResponse{}), nil
			}
			gate := m.gateRollback(t, func(context.Context) (*tikvrpc.Response, error) {
				return nil, context.Canceled
			}, keyA, keyB)
			require.ErrorIs(t, m.txn.LockKeys(ctx, sharedReadCtx(m.txn.StartTS()+1, kv.LockNoWait), keyA, keyB), tikverr.ErrLockAcquireFailAndNoWaitSet)
			require.False(t, m.txn.usesSharedLockPrimary)
			<-gate.started

			m.txn.StartAggressiveLocking()
			require.NoError(t, m.txn.LockKeys(ctx, xLockCtx(m.txn.StartTS()+2, kv.LockNoWait), keyC))
			m.txn.RetryAggressiveLocking(ctx)
			require.Equal(t, uint32(stateRunning), atomic.LoadUint32((*uint32)(&m.txn.committer.state)))

			commitCtx, cancelCommit := context.WithCancel(ctx)
			done := make(chan error, 1)
			go func() { done <- m.txn.Commit(commitCtx) }()
			synctest.Wait()
			require.Empty(t, done)
			cancelCommit()
			require.ErrorIs(t, <-done, context.Canceled)
			require.False(t, m.txn.Valid())
			require.False(t, m.txn.IsInAggressiveLockingMode())
			require.NotEqual(t, uint32(stateRunning), atomic.LoadUint32((*uint32)(&m.txn.committer.state)))
			select {
			case <-m.txn.committer.ch:
			default:
				require.FailNow(t, "ttl heartbeat channel must be closed")
			}
			require.ErrorIs(t, m.txn.Rollback(), tikverr.ErrInvalidTxn)
			require.False(t, gate.done.Load())

			gate.unblock()
			m.store.WaitGroup().Wait()
			require.Equal(t, [][]byte{keyC}, gate.ungatedKeys())
			require.NotContains(t, m.recordedCalls(), tikvrpc.CmdPrewrite)
		})
	})

	t.Run("shared primary commit does not wait on older disjoint exclusive rollback", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			key0, keyA, keyB := []byte("k0"), []byte("k1"), []byte("k2")
			m := newSharedPrimaryMock(t)
			m.onLock = func(_ context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
				if bytes.Equal(req.PessimisticLock().Mutations[0].Key, key0) {
					return lockResp(&kvrpcpb.PessimisticLockResponse{}), nil
				}
				return abortLockResp("lock failed"), nil
			}
			m.onPre = func(*kvrpcpb.PrewriteRequest) (*tikvrpc.Response, error) {
				return &tikvrpc.Response{Resp: &kvrpcpb.PrewriteResponse{}}, nil
			}
			gate := m.gateRollback(t, nil, keyA, keyB)
			require.Error(t, m.txn.LockKeys(ctx, xLockCtx(m.txn.StartTS()+1, kv.LockNoWait), keyA, keyB))
			<-gate.started
			require.NoError(t, m.txn.LockKeys(ctx, sharedReadCtx(m.txn.StartTS()+2), key0))
			require.True(t, m.txn.usesSharedLockPrimary)

			require.NoError(t, m.txn.Commit(ctx))
			require.False(t, gate.done.Load())
			gate.unblock()
			m.store.WaitGroup().Wait()
			require.True(t, gate.done.Load())
		})
	})

	t.Run("non-shared commit cleans held locks before failing on overlapping failed rollback", func(t *testing.T) {
		key0, keyA, keyB := []byte("k0"), []byte("k1"), []byte("k2")
		m := newSharedPrimaryMock(t)
		var rolledKey0 atomic.Bool
		m.onLock = func(_ context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
			if bytes.Equal(req.PessimisticLock().Mutations[0].Key, key0) {
				return lockResp(&kvrpcpb.PessimisticLockResponse{}), nil
			}
			return abortLockResp("lock failed"), nil
		}
		m.onRoll = func(_ context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
			for _, k := range req.PessimisticRollback().Keys {
				if bytes.Equal(k, key0) {
					rolledKey0.Store(true)
					return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticRollbackResponse{}}, nil
				}
			}
			return nil, context.Canceled
		}
		require.NoError(t, m.txn.LockKeys(ctx, xLockCtx(m.txn.StartTS()+1, kv.LockNoWait), key0))
		require.Error(t, m.txn.LockKeys(ctx, xLockCtx(m.txn.StartTS()+2, kv.LockNoWait), keyA, keyB))
		m.store.WaitGroup().Wait()
		require.NoError(t, m.txn.Set(keyA, []byte("val")))
		require.ErrorIs(t, m.txn.Commit(ctx), context.Canceled)
		require.True(t, rolledKey0.Load())
		require.NotContains(t, m.recordedCalls(), tikvrpc.CmdPrewrite)
	})
}

// Background rollback snapshots caller key buffers so concurrent caller mutation cannot race or alter rollback keys.
func TestAsyncPessimisticRollbackSnapshotsCallerKeys(t *testing.T) {
	m := newSharedPrimaryMock(t)
	keyA, keyB := []byte("mut-a"), []byte("mut-b")
	m.onLock = func(context.Context, *tikvrpc.Request) (*tikvrpc.Response, error) {
		return abortLockResp("lock failed"), nil
	}
	var rolledKeys [][]byte
	started, unblock := make(chan struct{}), make(chan struct{})
	m.onRoll = func(_ context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
		close(started)
		<-unblock
		for _, k := range req.PessimisticRollback().Keys {
			rolledKeys = append(rolledKeys, bytes.Clone(k))
		}
		return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticRollbackResponse{}}, nil
	}
	require.Error(t, m.txn.LockKeys(context.Background(), xLockCtx(m.txn.StartTS()+1, kv.LockNoWait), keyA, keyB))
	<-started
	copy(keyA, "xxx-a")
	copy(keyB, "xxx-b")
	close(unblock)
	m.store.WaitGroup().Wait()
	require.Equal(t, [][]byte{[]byte("mut-a"), []byte("mut-b")}, rolledKeys)
}

// Retryable deadlock waits cancelably on statement context while leaving background rollback running.
func TestRetryableDeadlockWaitRespectsCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newSharedPrimaryMock(t)
		keyA, keyB := []byte("dl-a"), []byte("dl-b")
		m.onLock = func(context.Context, *tikvrpc.Request) (*tikvrpc.Response, error) {
			return lockResp(&kvrpcpb.PessimisticLockResponse{
				Errors: []*kvrpcpb.KeyError{{Deadlock: &kvrpcpb.Deadlock{
					LockTs: m.txn.StartTS() + 99, LockKey: keyA, DeadlockKeyHash: farm.Fingerprint64(keyA),
				}}},
			}), nil
		}
		gate := m.gateRollback(t, nil)
		stmtCtx, cancelStmt := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- m.txn.LockKeys(stmtCtx, xLockCtx(m.txn.StartTS()+1, kv.LockAlwaysWait), keyA, keyB) }()
		<-gate.started
		synctest.Wait()
		require.Empty(t, done)
		cancelStmt()
		require.ErrorIs(t, <-done, context.Canceled)
		require.False(t, gate.done.Load())
		gate.unblock()
		m.store.WaitGroup().Wait()
		require.True(t, gate.done.Load())
	})
}

// Failed opt-in shared read touching an already-shared-locked key does not pollute usesSharedLockPrimary.
func TestFailedSharedReadDoesNotEnableSharedPrimary(t *testing.T) {
	m := newSharedPrimaryMock(t)
	ctx, keyP, keyA, keyB := context.Background(), []byte("p"), []byte("a"), []byte("b")
	m.onLock = func(_ context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
		if bytes.Equal(req.PessimisticLock().Mutations[0].Key, keyB) {
			return conflictLockResp(m.txn.StartTS(), keyB), nil
		}
		return lockResp(&kvrpcpb.PessimisticLockResponse{}), nil
	}
	require.NoError(t, m.txn.LockKeys(ctx, xLockCtx(m.txn.StartTS()+1, kv.LockNoWait), keyP))
	legacyShare := xLockCtx(m.txn.StartTS()+2, kv.LockNoWait)
	legacyShare.InShareMode = true
	require.NoError(t, m.txn.LockKeys(ctx, legacyShare, keyA))
	require.False(t, m.txn.usesSharedLockPrimary)

	require.True(t, tikverr.IsErrWriteConflict(m.txn.LockKeys(ctx, sharedReadCtx(m.txn.StartTS()+3), keyA, keyB)))
	require.False(t, m.txn.usesSharedLockPrimary)

	callsBefore := m.lockCalls.Load()
	require.NoError(t, m.txn.LockKeys(ctx, sharedReadCtx(m.txn.StartTS()+4), keyA))
	require.Equal(t, callsBefore, m.lockCalls.Load())
	require.True(t, m.txn.usesSharedLockPrimary)
}

// Pipelined flush expands SharedLockInfos holders for lock resolution and returns early optimistic WriteConflict.
func TestPipelinedFlushSharedLockHolders(t *testing.T) {
	key := []byte("flush-key")
	runFlush := func(t *testing.T, holders []*kvrpcpb.LockInfo) ([]uint64, error) {
		t.Helper()
		m := newSharedPrimaryMock(t)
		m.txn.SetPessimistic(false)
		m.store.resolver = txnlock.NewLockResolver(m.store)
		defer m.store.resolver.Close()
		c, err := newTwoPhaseCommitter(m.txn.KVTxn, 1)
		require.NoError(t, err)
		c.primaryKey = key
		c.setDetail(&util.CommitDetails{})
		var flushes int
		var checked []uint64
		m.onFlush = func(*kvrpcpb.FlushRequest) (*tikvrpc.Response, error) {
			flushes++
			if flushes == 1 {
				return &tikvrpc.Response{Resp: &kvrpcpb.FlushResponse{Errors: []*kvrpcpb.KeyError{{
					Locked: &kvrpcpb.LockInfo{Key: key, LockType: kvrpcpb.Op_SharedLock, SharedLockInfos: holders},
				}}}}, nil
			}
			return &tikvrpc.Response{Resp: &kvrpcpb.FlushResponse{}}, nil
		}
		m.onStatus = func(req *kvrpcpb.CheckTxnStatusRequest) (*tikvrpc.Response, error) {
			checked = append(checked, req.LockTs)
			return &tikvrpc.Response{Resp: &kvrpcpb.CheckTxnStatusResponse{Action: kvrpcpb.Action_TTLExpireRollback}}, nil
		}
		batch := batchMutations{
			region:    locate.NewRegionVerID(1, 0, 0),
			mutations: &PlainMutations{keys: [][]byte{key}, values: [][]byte{[]byte("v")}, ops: []kvrpcpb.Op{kvrpcpb.Op_Put}, flags: []CommitterMutationFlags{0}},
		}
		err = actionPipelinedFlush{generation: 1}.handleSingleBatch(c, retry.NewBackofferWithVars(context.Background(), 5000, m.txn.vars), batch)
		return checked, err
	}

	checked, err := runFlush(t, []*kvrpcpb.LockInfo{
		{Key: key, PrimaryLock: []byte("p1"), LockVersion: 11, LockType: kvrpcpb.Op_Lock},
		{Key: key, PrimaryLock: []byte("p2"), LockVersion: 22, LockType: kvrpcpb.Op_Lock},
	})
	require.NoError(t, err)
	require.ElementsMatch(t, []uint64{11, 22}, checked)

	newerTS := ^uint64(0) - 1
	checked, err = runFlush(t, []*kvrpcpb.LockInfo{
		{Key: key, PrimaryLock: []byte("p3"), LockVersion: newerTS, LockType: kvrpcpb.Op_Lock},
	})
	var conflict *tikverr.ErrWriteConflict
	require.ErrorAs(t, err, &conflict)
	require.Equal(t, newerTS, conflict.ConflictTs)
	require.Equal(t, kvrpcpb.WriteConflict_Optimistic, conflict.Reason)
	require.Empty(t, checked)
}

type sharedReadKeyFilter []byte

func (k sharedReadKeyFilter) IsUnnecessaryKeyValue(key, _ []byte, _ kv.KeyFlags) (bool, error) {
	return bytes.Equal(key, k), nil
}

// A release-8.5 FK check can take one X lock and then lock the parent in shared mode.
func TestLegacyFKSharedLockExitsFairLocking(t *testing.T) {
	ctx := context.Background()
	m := newSharedPrimaryMock(t)
	m.onLock = func(_ context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
		if req.PessimisticLock().WakeUpMode == kvrpcpb.PessimisticLockWakeUpMode_WakeUpModeForceLock {
			return normalLockResp(), nil
		}
		require.Equal(t, kvrpcpb.Op_SharedPessimisticLock, req.PessimisticLock().Mutations[0].Op)
		return lockResp(&kvrpcpb.PessimisticLockResponse{}), nil
	}
	m.txn.StartAggressiveLocking()
	ts := m.txn.StartTS() + 1
	require.NoError(t, m.txn.LockKeys(ctx, xLockCtx(ts, kv.LockNoWait), []byte("child")))
	require.True(t, m.txn.IsInAggressiveLockingMode())
	lock := xLockCtx(ts, kv.LockNoWait)
	lock.InShareMode = true
	require.NoError(t, m.txn.LockKeys(ctx, lock, []byte("parent")))
	require.False(t, m.txn.IsInAggressiveLockingMode())
	require.False(t, m.txn.usesSharedLockPrimary)
	require.Equal(t, []byte("child"), m.txn.committer.primaryKey)
	require.Equal(t, []tikvrpc.CmdType{tikvrpc.CmdPessimisticLock, tikvrpc.CmdPessimisticLock}, m.recordedCalls())
	require.NoError(t, m.txn.Rollback())
}
