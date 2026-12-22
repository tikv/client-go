// Copyright 2025 TiKV Authors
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
	stderrs "errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dgryski/go-farm"
	"github.com/opentracing/opentracing-go"
	"github.com/opentracing/opentracing-go/mocktracer"
	"github.com/pingcap/kvproto/pkg/errorpb"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pkg/errors"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/config/retry"
	tikverr "github.com/tikv/client-go/v2/error"
	"github.com/tikv/client-go/v2/internal/client"
	"github.com/tikv/client-go/v2/internal/locate"
	"github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/metrics"
	"github.com/tikv/client-go/v2/oracle"
	"github.com/tikv/client-go/v2/oracle/oracles"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/txnkv/txnlock"
	"github.com/tikv/client-go/v2/txnkv/txnsnapshot"
	"github.com/tikv/client-go/v2/util"
	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/clients/router"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/caller"
)

type mockPDClient struct {
	extraPeers []*metapb.Peer
	unimplementedPDClient
}

func (c *mockPDClient) GetRegion(ctx context.Context, key []byte, opts ...opt.GetRegionOption) (*router.Region, error) {
	peer := &metapb.Peer{Id: 1, StoreId: 1}
	return &router.Region{
		Meta: &metapb.Region{
			Id:       1,
			StartKey: []byte{},
			EndKey:   []byte{},
			Peers:    append([]*metapb.Peer{peer}, c.extraPeers...),
		},
		Leader: peer,
	}, nil
}

func (c *mockPDClient) GetStore(ctx context.Context, storeID uint64, opts ...opt.GetStoreOption) (*metapb.Store, error) {
	return &metapb.Store{
		Id:      storeID,
		Address: "mock-store",
	}, nil
}

func (c *mockPDClient) WithCallerComponent(caller.Component) pd.Client {
	return c
}

type fnClient struct {
	unimplementedKVClient

	onSend func(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error)
}

func (c *fnClient) SendRequest(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
	return c.onSend(ctx, addr, req, timeout)
}

type mockStore struct {
	unimplementedKVStore

	cache      *locate.RegionCache
	client     fnClient
	readOracle oracle.Oracle
}

func (m *mockStore) GetRegionCache() *locate.RegionCache {
	return m.cache
}

func (m *mockStore) CheckVisibility(uint64) error { return nil }

func (m *mockStore) GetTiKVClient() client.Client {
	return &m.client
}

type recorderStore struct {
	*mockStore
	getTimestampWithRetry func(*retry.Backoffer, string) (uint64, error)
	waitGroup             sync.WaitGroup
	ctx                   context.Context
}

func (m *recorderStore) Ctx() context.Context {
	if m.ctx != nil {
		return m.ctx
	}
	return context.Background()
}

func (m *recorderStore) SendReq(bo *retry.Backoffer, req *tikvrpc.Request, regionID locate.RegionVerID, timeout time.Duration) (*tikvrpc.Response, error) {
	return m.client.SendRequest(bo.GetCtx(), "mock-store", req, timeout)
}

func (m *recorderStore) GetTimestampWithRetry(bo *retry.Backoffer, scope string) (uint64, error) {
	return m.getTimestampWithRetry(bo, scope)
}

func (m *recorderStore) WaitGroup() *sync.WaitGroup {
	return &m.waitGroup
}

func (m *mockStore) GetOracle() oracle.Oracle {
	return m.readOracle
}

type testTxn struct {
	*KVTxn

	store    *mockStore
	snapshot *txnsnapshot.KVSnapshot
}

type testKillSignalHandler func() error

func (f testKillSignalHandler) HandleSignal() error {
	return f()
}

func newTestTxn(t *testing.T, startTS uint64) *testTxn {
	return newTestTxnWithOptions(t, startTS, &TxnOptions{StartTS: &startTS})
}

func newTestTxnWithOptions(t *testing.T, startTS uint64, options *TxnOptions) *testTxn {
	pd := &mockPDClient{}
	cache := locate.NewTestRegionCache()
	cache.SetPDClient(pd)
	store := &mockStore{cache: cache}
	snapshot := txnsnapshot.NewTiKVSnapshot(store, startTS, 0)
	txn, err := NewTiKVTxn(store, snapshot, startTS, options)
	require.NoError(t, err)
	return &testTxn{
		KVTxn:    txn,
		store:    store,
		snapshot: snapshot,
	}
}

func TestPessimisticRollbackIgnoresKillSignal(t *testing.T) {
	testCases := []struct {
		name    string
		setKill func(*kv.Variables)
	}{
		{
			name: "legacy killed flag",
			setKill: func(vars *kv.Variables) {
				*vars.Killed = 1
			},
		},
		{
			name: "kill signal handler",
			setKill: func(vars *kv.Variables) {
				vars.KillSignalHandler = testKillSignalHandler(func() error {
					return errors.New("query interrupted")
				})
			},
		},
	}

	for _, async := range []bool{false, true} {
		mode := "sync"
		if async {
			mode = "async"
		}
		for _, testCase := range testCases {
			t.Run(mode+"/"+testCase.name, func(t *testing.T) {
				txn := newTestTxn(t, 1)
				txn.KVTxn.store = &recorderStore{mockStore: txn.store}
				txn.SetPessimistic(true)
				key := []byte("key")
				rollbackRequests := 0
				txn.store.client.onSend = func(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
					switch req.Type {
					case tikvrpc.CmdPessimisticLock:
						return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticLockResponse{}}, nil
					case tikvrpc.CmdPessimisticRollback:
						rollbackRequests++
						if rollbackRequests == 1 {
							return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticRollbackResponse{
								RegionError: &errorpb.Error{NotLeader: &errorpb.NotLeader{RegionId: 1}},
							}}, nil
						}
						return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticRollbackResponse{}}, nil
					default:
						return nil, errors.Errorf("unexpected RPC command: %s", req.Type)
					}
				}

				lockCtx := kv.NewLockCtx(2, kv.LockNoWait, time.Now())
				require.NoError(t, txn.lockKeys(context.Background(), lockCtx, nil, key))

				killed := uint32(0)
				vars := kv.NewVariables(&killed)
				testCase.setKill(vars)
				txn.SetVars(vars)

				if async {
					<-txn.asyncPessimisticRollback(context.Background(), [][]byte{key}, 0)
				} else {
					require.NoError(t, txn.Rollback())
				}
				require.Equal(t, 2, rollbackRequests)
			})
		}
	}
}

// stopRecordingContext is a context that is never done and records whether the callback registered on it through
// context.AfterFunc is stopped.
type stopRecordingContext struct {
	context.Context
	done       chan struct{}
	registered int
	stopped    int
}

func newStopRecordingContext() *stopRecordingContext {
	return &stopRecordingContext{Context: context.Background(), done: make(chan struct{})}
}

func (c *stopRecordingContext) Done() <-chan struct{} {
	return c.done
}

func (c *stopRecordingContext) AfterFunc(func()) func() bool {
	c.registered++
	return func() bool {
		c.stopped++
		return true
	}
}

func TestNewAsyncCleanupContext(t *testing.T) {
	type ctxKey struct{}

	waitDone := func(t *testing.T, ctx context.Context) {
		select {
		case <-ctx.Done():
		case <-time.After(3 * time.Second):
			require.FailNow(t, "context is not canceled")
		}
	}

	t.Run("keeps request values but not request cancellation or deadline", func(t *testing.T) {
		reqCtx, cancelReq := context.WithTimeout(context.WithValue(context.Background(), ctxKey{}, "value"), time.Hour)
		ctx, cancel := newAsyncCleanupContext(context.Background(), reqCtx)
		defer cancel()

		cancelReq()
		require.Error(t, reqCtx.Err())
		require.NoError(t, ctx.Err())
		_, hasDeadline := ctx.Deadline()
		require.False(t, hasDeadline)
		require.Equal(t, "value", ctx.Value(ctxKey{}))
	})

	t.Run("is canceled when the store context is canceled", func(t *testing.T) {
		storeCtx, closeStore := context.WithCancel(context.Background())
		ctx, cancel := newAsyncCleanupContext(storeCtx, context.Background())
		defer cancel()

		require.NoError(t, ctx.Err())
		closeStore()
		waitDone(t, ctx)
		require.ErrorIs(t, ctx.Err(), context.Canceled)
	})

	t.Run("is canceled when the store context is already canceled", func(t *testing.T) {
		storeCtx, closeStore := context.WithCancel(context.Background())
		closeStore()
		ctx, cancel := newAsyncCleanupContext(storeCtx, context.Background())
		defer cancel()

		waitDone(t, ctx)
		require.ErrorIs(t, ctx.Err(), context.Canceled)
	})

	t.Run("cancel cancels the context and stops the store context callback", func(t *testing.T) {
		storeCtx := newStopRecordingContext()
		ctx, cancel := newAsyncCleanupContext(storeCtx, context.Background())
		require.Equal(t, 1, storeCtx.registered)
		require.Equal(t, 0, storeCtx.stopped)

		cancel()
		require.ErrorIs(t, ctx.Err(), context.Canceled)
		require.Equal(t, 1, storeCtx.stopped)
	})
}

func TestWaitAsyncPessimisticRollback(t *testing.T) {
	t.Run("returns nil when the rollback finishes", func(t *testing.T) {
		done := make(chan struct{})
		close(done)
		require.NoError(t, waitAsyncPessimisticRollback(context.Background(), done))
	})

	t.Run("returns the context error when the context is canceled before the rollback finishes", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		require.ErrorIs(t, waitAsyncPessimisticRollback(ctx, make(chan struct{})), context.Canceled)
	})

	t.Run("returns the context error when the context exceeds its deadline before the rollback finishes", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
		defer cancel()
		require.ErrorIs(t, waitAsyncPessimisticRollback(ctx, make(chan struct{})), context.DeadlineExceeded)
	})
}

func TestAsyncPessimisticRollbackIgnoresRequestCancellation(t *testing.T) {
	type ctxKey struct{}
	key := []byte("key")

	newTxn := func(t *testing.T, storeCtx context.Context) (*testTxn, *recorderStore) {
		txn := newTestTxn(t, 1)
		store := &recorderStore{mockStore: txn.store, ctx: storeCtx}
		txn.KVTxn.store = store
		txn.SetPessimistic(true)
		txn.store.client.onSend = func(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
			if req.Type != tikvrpc.CmdPessimisticLock {
				return nil, errors.Errorf("unexpected RPC command: %s", req.Type)
			}
			return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticLockResponse{}}, nil
		}
		lockCtx := kv.NewLockCtx(2, kv.LockNoWait, time.Now())
		require.NoError(t, txn.lockKeys(context.Background(), lockCtx, nil, key))
		// Stop the TTL heartbeat that locking the key started; the store of these tests cannot serve it.
		txn.committer.close()
		return txn, store
	}
	notLeader := func() (*tikvrpc.Response, error) {
		return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticRollbackResponse{
			RegionError: &errorpb.Error{NotLeader: &errorpb.NotLeader{RegionId: 1}},
		}}, nil
	}

	t.Run("sends and retries the rollback when the request context is already canceled", func(t *testing.T) {
		txn, _ := newTxn(t, context.Background())
		rollbackRequests := 0
		var ctxErrs []error
		var ctxValues []any
		txn.store.client.onSend = func(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
			if req.Type != tikvrpc.CmdPessimisticRollback {
				return nil, errors.Errorf("unexpected RPC command: %s", req.Type)
			}
			rollbackRequests++
			ctxErrs = append(ctxErrs, ctx.Err())
			ctxValues = append(ctxValues, ctx.Value(ctxKey{}))
			if rollbackRequests == 1 {
				return notLeader()
			}
			return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticRollbackResponse{}}, nil
		}

		reqCtx, cancel := context.WithCancel(context.WithValue(context.Background(), ctxKey{}, "value"))
		cancel()
		<-txn.asyncPessimisticRollback(reqCtx, [][]byte{key}, 0)
		require.Equal(t, 2, rollbackRequests)
		require.Equal(t, []error{nil, nil}, ctxErrs)
		require.Equal(t, []any{"value", "value"}, ctxValues)
	})

	t.Run("stops retrying the rollback when the store context is canceled", func(t *testing.T) {
		storeCtx, closeStore := context.WithCancel(context.Background())
		defer closeStore()
		txn, _ := newTxn(t, storeCtx)
		rollbackRequests := 0
		canceled := false
		txn.store.client.onSend = func(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
			if req.Type != tikvrpc.CmdPessimisticRollback {
				return nil, errors.Errorf("unexpected RPC command: %s", req.Type)
			}
			rollbackRequests++
			closeStore()
			select {
			case <-ctx.Done():
				canceled = true
				// The error is retryable, so there is a second request if the cancellation does not stop the retry.
				return notLeader()
			case <-time.After(3 * time.Second):
				return nil, errors.New("rollback context is not canceled")
			}
		}

		<-txn.asyncPessimisticRollback(context.Background(), [][]byte{key}, 0)
		require.True(t, canceled, "rollback context is not canceled after the store context is canceled")
		require.Equal(t, 1, rollbackRequests)
	})

	// On a retryable deadlock the statement waits for the rollback before it is retried.
	deadlockKey := []byte("deadlock-key")
	deadlock := func() (*tikvrpc.Response, error) {
		return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticLockResponse{
			Errors: []*kvrpcpb.KeyError{{Deadlock: &kvrpcpb.Deadlock{
				LockTs:          2,
				LockKey:         deadlockKey,
				DeadlockKeyHash: farm.Fingerprint64(deadlockKey),
			}}},
		}}, nil
	}

	t.Run("returns the context error without waiting for the rollback when the statement is canceled on a retryable deadlock", func(t *testing.T) {
		txn, store := newTxn(t, context.Background())
		reqCtx, cancel := context.WithCancel(context.Background())
		defer cancel()
		releaseRollback := make(chan struct{})
		var rollbackRequests atomic.Int32
		txn.store.client.onSend = func(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
			switch req.Type {
			case tikvrpc.CmdPessimisticLock:
				cancel()
				return deadlock()
			case tikvrpc.CmdPessimisticRollback:
				rollbackRequests.Add(1)
				<-releaseRollback
				return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticRollbackResponse{}}, nil
			default:
				return nil, errors.Errorf("unexpected RPC command: %s", req.Type)
			}
		}

		lockErr := make(chan error, 1)
		go func() {
			lockCtx := kv.NewLockCtx(2, kv.LockNoWait, time.Now())
			lockErr <- txn.lockKeys(reqCtx, lockCtx, nil, deadlockKey)
		}()
		select {
		case err := <-lockErr:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(3 * time.Second):
			close(releaseRollback)
			require.FailNow(t, "lockKeys waits for the rollback after the statement is canceled")
		}

		// The rollback is not abandoned: it still completes in the background.
		close(releaseRollback)
		store.WaitGroup().Wait()
		require.Equal(t, int32(1), rollbackRequests.Load())
	})

	t.Run("waits for the rollback and returns the retryable deadlock when the statement is not canceled", func(t *testing.T) {
		txn, _ := newTxn(t, context.Background())
		rollbackFinished := false
		txn.store.client.onSend = func(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
			switch req.Type {
			case tikvrpc.CmdPessimisticLock:
				return deadlock()
			case tikvrpc.CmdPessimisticRollback:
				time.Sleep(50 * time.Millisecond)
				rollbackFinished = true
				return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticRollbackResponse{}}, nil
			default:
				return nil, errors.Errorf("unexpected RPC command: %s", req.Type)
			}
		}

		lockCtx := kv.NewLockCtx(2, kv.LockNoWait, time.Now())
		err := txn.lockKeys(context.Background(), lockCtx, nil, deadlockKey)
		var dl *tikverr.ErrDeadlock
		require.ErrorAs(t, err, &dl)
		require.True(t, dl.IsRetryable)
		require.True(t, rollbackFinished, "lockKeys returns before the rollback finishes")
	})

	// The rollback context must not outlive the rollback, whether it succeeds or fails: it is canceled and its
	// callback on the store context is stopped.
	for _, testCase := range []struct {
		name     string
		response func() (*tikvrpc.Response, error)
	}{
		{
			name: "releases the rollback context after the rollback succeeds",
			response: func() (*tikvrpc.Response, error) {
				return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticRollbackResponse{}}, nil
			},
		},
		{
			name: "releases the rollback context after the rollback fails",
			response: func() (*tikvrpc.Response, error) {
				return nil, errors.New("rollback failed")
			},
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			storeCtx := newStopRecordingContext()
			txn, store := newTxn(t, storeCtx)
			rollbackRequests := 0
			var rollbackCtx context.Context
			txn.store.client.onSend = func(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
				if req.Type != tikvrpc.CmdPessimisticRollback {
					return nil, errors.Errorf("unexpected RPC command: %s", req.Type)
				}
				rollbackRequests++
				rollbackCtx = ctx
				return testCase.response()
			}

			<-txn.asyncPessimisticRollback(context.Background(), [][]byte{key}, 0)
			// The context is released when the goroutine exits, which the store's wait group tracks.
			store.WaitGroup().Wait()
			require.Equal(t, 1, rollbackRequests)
			require.ErrorIs(t, rollbackCtx.Err(), context.Canceled)
			require.Equal(t, 1, storeCtx.registered)
			require.Equal(t, 1, storeCtx.stopped)
		})
	}
}

func TestLockKeys(t *testing.T) {

	requireNoRequest := func(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
		require.FailNow(t, "locking keys in optimistic mode do not invoke SendRequest")
		return nil, errors.New("mock error")
	}

	t.Run("OptimisticExclusive", func(t *testing.T) {
		key := []byte("k")
		txn := newTestTxn(t, 1)
		txn.store.client.onSend = requireNoRequest

		lockCtx := kv.NewLockCtx(2, kv.LockNoWait, time.Now())
		require.NoError(t, txn.lockKeys(context.TODO(), lockCtx, nil, key))
		flags, err := txn.GetMemBuffer().GetFlags(key)
		require.NoError(t, err)
		require.True(t, flags.HasLocked())
		require.False(t, flags.HasLockedInShareMode())
	})

	t.Run("OptimisticShared", func(t *testing.T) {
		key := []byte("k")
		txn := newTestTxn(t, 1)
		txn.store.client.onSend = requireNoRequest

		lockCtx := kv.NewLockCtx(2, kv.LockNoWait, time.Now())
		lockCtx.InShareMode = true
		require.NoError(t, txn.lockKeys(context.TODO(), lockCtx, nil, key))
		flags, err := txn.GetMemBuffer().GetFlags(key)
		require.NoError(t, err)
		require.True(t, flags.HasLocked())
		require.False(t, flags.HasLockedInShareMode()) // shared lock is not supported in optimistic txn for now
	})

	var expectedLockType kvrpcpb.Op
	handlePessimisticLock := func(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
		if req.Type != tikvrpc.CmdPessimisticLock {
			require.FailNow(t, "locking keys only send PessimisticLock request")
			return nil, errors.New("mock error")
		}
		lockReq := req.PessimisticLock()
		require.Len(t, lockReq.Mutations, 1)
		require.Equal(t, expectedLockType, lockReq.Mutations[0].Op)
		return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticLockResponse{}}, nil
	}

	t.Run("PessimisticExclusive", func(t *testing.T) {
		key := []byte("k")
		txn := newTestTxn(t, 1)
		txn.SetPessimistic(true)
		txn.store.client.onSend = handlePessimisticLock

		expectedLockType = kvrpcpb.Op_PessimisticLock
		lockCtx := kv.NewLockCtx(2, kv.LockNoWait, time.Now())
		require.NoError(t, txn.lockKeys(context.TODO(), lockCtx, nil, key))
		flags, err := txn.GetMemBuffer().GetFlags(key)
		require.NoError(t, err)
		require.True(t, flags.HasLocked())
		require.False(t, flags.HasLockedInShareMode())
	})

	t.Run("PessimisticShared", func(t *testing.T) {
		key1 := []byte("k1")
		key2 := []byte("k2")
		txn := newTestTxn(t, 1)
		txn.SetPessimistic(true)
		txn.store.client.onSend = handlePessimisticLock

		lockCtx := kv.NewLockCtx(2, kv.LockNoWait, time.Now())

		// shared-locked key cannot be primary key thus `lockKeys` fails.
		lockCtx.InShareMode = true
		err := txn.lockKeys(context.TODO(), lockCtx, nil, key1)
		require.ErrorContains(t, err, "pessimistic lock in share mode requires primary key to be selected")

		// `lockKeys` in exclusive mode to ensure primary key is selected.
		lockCtx.InShareMode = false
		expectedLockType = kvrpcpb.Op_PessimisticLock
		require.NoError(t, txn.lockKeys(context.TODO(), lockCtx, nil, key2))

		// `lockKeys` in share mode again.
		lockCtx.InShareMode = true
		expectedLockType = kvrpcpb.Op_SharedPessimisticLock
		require.NoError(t, txn.lockKeys(context.TODO(), lockCtx, nil, key1))
		flags, err := txn.GetMemBuffer().GetFlags(key1)
		require.NoError(t, err)
		require.True(t, flags.HasLocked())
		require.True(t, flags.HasLockedInShareMode())
	})

	t.Run("PessimisticSharedRejectsAggressiveLocking", func(t *testing.T) {
		key1 := []byte("k1")
		key2 := []byte("k2")
		txn := newTestTxn(t, 1)
		txn.SetPessimistic(true)
		txn.store.client.onSend = handlePessimisticLock

		lockCtx := kv.NewLockCtx(2, kv.LockNoWait, time.Now())
		expectedLockType = kvrpcpb.Op_PessimisticLock
		require.NoError(t, txn.lockKeys(context.TODO(), lockCtx, nil, key2))

		txn.StartAggressiveLocking()
		lockCtx.InShareMode = true
		err := txn.lockKeys(context.TODO(), lockCtx, nil, key1)
		require.ErrorContains(t, err, "shared lock is not supported in aggressive/fair locking mode")
		require.True(t, txn.IsInAggressiveLockingMode())
		txn.CancelAggressiveLocking(context.Background())
	})

	t.Run("PessimisticSharedRejectsPipelinedTxn", func(t *testing.T) {
		startTS := uint64(1)
		key := []byte("k")
		txn := newTestTxnWithOptions(t, startTS, &TxnOptions{
			StartTS: &startTS,
			PipelinedTxn: PipelinedTxnOptions{
				Enable:                 true,
				FlushConcurrency:       1,
				ResolveLockConcurrency: 1,
			},
		})
		txn.store.client.onSend = requireNoRequest
		defer txn.pipelinedCancel()

		lockCtx := kv.NewLockCtx(2, kv.LockNoWait, time.Now())
		lockCtx.InShareMode = true
		err := txn.lockKeys(context.TODO(), lockCtx, nil, key)
		require.ErrorContains(t, err, "shared lock is not supported in pipelined transaction")
	})

	t.Run("UpgradeSharedToExclusive", func(t *testing.T) {
		key1 := []byte("k1")
		key2 := []byte("k2")
		txn := newTestTxn(t, 1)
		txn.SetPessimistic(true)
		txn.store.client.onSend = handlePessimisticLock

		lockCtx := kv.NewLockCtx(2, kv.LockNoWait, time.Now())

		// `lockKeys` in exclusive mode on k2 to ensure primary key is selected.
		lockCtx.InShareMode = false
		expectedLockType = kvrpcpb.Op_PessimisticLock
		require.NoError(t, txn.lockKeys(context.TODO(), lockCtx, nil, key2))

		// `lockKeys` in share mode on k1.
		lockCtx.InShareMode = true
		expectedLockType = kvrpcpb.Op_SharedPessimisticLock
		require.NoError(t, txn.lockKeys(context.TODO(), lockCtx, nil, key1))
		flags, err := txn.GetMemBuffer().GetFlags(key1)
		require.NoError(t, err)
		require.True(t, flags.HasLocked())
		require.True(t, flags.HasLockedInShareMode())

		// `lockKeys` in exclusive mode again on k1 to upgrade the lock.
		lockCtx.InShareMode = false
		expectedLockType = kvrpcpb.Op_PessimisticLock
		lockCtx.AllowSharedLockUpgrade = true
		require.NoError(t, txn.lockKeys(context.TODO(), lockCtx, nil, key1))
		flags, err = txn.GetMemBuffer().GetFlags(key1)
		require.NoError(t, err)
		require.True(t, flags.HasLocked())
		require.False(t, flags.HasLockedInShareMode())

		done := make(chan struct{})
		go func() {
			txn.us.GetMemBuffer().Delete(key1)
			defer close(done)
		}()
		select {
		case <-done:
		case <-time.After(time.Second):
			require.FailNow(t, "lockKeys holds rlock after returning error")
		}
	})
}

func TestSharedLockUpgrade(t *testing.T) {
	type requestSummary struct {
		cmd  tikvrpc.CmdType
		keys [][]byte
		op   kvrpcpb.Op
	}

	newRecorderTxn := func(t *testing.T, onLock func(callIndex int, req *kvrpcpb.PessimisticLockRequest) (*tikvrpc.Response, error)) (*testTxn, *[]requestSummary) {
		txn := newTestTxn(t, 1)
		txn.KVTxn.store = &recorderStore{mockStore: txn.store}
		txn.SetPessimistic(true)
		requests := make([]requestSummary, 0, 8)
		txn.store.client.onSend = func(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
			switch req.Type {
			case tikvrpc.CmdPessimisticLock:
				lockReq := req.PessimisticLock()
				keys := make([][]byte, len(lockReq.Mutations))
				for i, mutation := range lockReq.Mutations {
					keys[i] = append([]byte(nil), mutation.Key...)
					if i == 0 {
						requests = append(requests, requestSummary{
							cmd:  req.Type,
							keys: keys[:0],
							op:   mutation.Op,
						})
					} else {
						require.Equal(t, requests[len(requests)-1].op, mutation.Op)
					}
					requests[len(requests)-1].keys = append(requests[len(requests)-1].keys, keys[i])
				}
				return onLock(len(requests)-1, lockReq)
			case tikvrpc.CmdPessimisticRollback:
				rollbackReq := req.PessimisticRollback()
				keys := make([][]byte, len(rollbackReq.Keys))
				for i, key := range rollbackReq.Keys {
					keys[i] = append([]byte(nil), key...)
				}
				requests = append(requests, requestSummary{cmd: req.Type, keys: keys})
				return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticRollbackResponse{}}, nil
			default:
				require.FailNow(t, "unexpected RPC", "command: %s", req.Type)
				return nil, nil
			}
		}
		return txn, &requests
	}

	lockSharedKey := func(t *testing.T, txn *testTxn, primaryKey, upgradeKey []byte) {
		lockCtx := kv.NewLockCtx(2, kv.LockNoWait, time.Now())
		require.NoError(t, txn.lockKeys(context.TODO(), lockCtx, nil, primaryKey))
		lockCtx.InShareMode = true
		require.NoError(t, txn.lockKeys(context.TODO(), lockCtx, nil, upgradeKey))
		flags, err := txn.GetMemBuffer().GetFlags(upgradeKey)
		require.NoError(t, err)
		require.True(t, flags.HasLocked())
		require.True(t, flags.HasLockedInShareMode())
	}

	keysAsStrings := func(keys [][]byte) []string {
		ret := make([]string, len(keys))
		for i, key := range keys {
			ret[i] = string(key)
		}
		return ret
	}

	t.Run("LockKeysWithWaitTimeReturnsAbortBeforeTSO", func(t *testing.T) {
		testCases := []struct {
			name string
			err  error
		}{
			{
				name: "SharedLockLost",
				err: errors.WithStack(&tikverr.ErrSharedLockLost{SharedLockLost: &kvrpcpb.SharedLockLost{
					Key: []byte("upgrade-key"), StartTs: 1,
				}}),
			},
			{
				name: "LockUpgradeConflict",
				err: errors.WithStack(&tikverr.ErrLockUpgradeConflict{LockUpgradeConflict: &kvrpcpb.LockUpgradeConflict{
					Key: []byte("upgrade-key"), StartTs: 1, OwnerStartTs: 2,
					Reason: kvrpcpb.LockUpgradeConflict_SecondUpgrader,
				}}),
			},
		}

		for _, testCase := range testCases {
			t.Run(testCase.name, func(t *testing.T) {
				txn, requests := newRecorderTxn(t, func(int, *kvrpcpb.PessimisticLockRequest) (*tikvrpc.Response, error) {
					return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticLockResponse{}}, nil
				})
				store := txn.KVTxn.store.(*recorderStore)
				tsoCalls := 0
				store.getTimestampWithRetry = func(*retry.Backoffer, string) (uint64, error) {
					tsoCalls++
					return 0, errors.New("timestamp acquisition must not run")
				}

				txn.recordSharedLockAbort(testCase.err)
				err := txn.LockKeysWithWaitTime(context.Background(), kv.LockNoWait, []byte("later-key"))
				require.Same(t, errors.Cause(testCase.err), errors.Cause(err))
				require.Zero(t, tsoCalls)
				require.Empty(t, *requests)
			})
		}
	})

	t.Run("LockKeysWithWaitTimeRechecksAbortAfterTSO", func(t *testing.T) {
		primaryKey := []byte("primary-key")
		upgradeKey := []byte("upgrade-key")
		laterKey := []byte("later-key")
		var txn *testTxn
		txn, requests := newRecorderTxn(t, func(_ int, req *kvrpcpb.PessimisticLockRequest) (*tikvrpc.Response, error) {
			if len(req.Mutations) == 1 && req.Mutations[0].Op == kvrpcpb.Op_PessimisticLock && bytes.Equal(req.Mutations[0].Key, upgradeKey) {
				return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticLockResponse{Errors: []*kvrpcpb.KeyError{{
					SharedLockLost: &kvrpcpb.SharedLockLost{Key: bytes.Clone(upgradeKey), StartTs: txn.StartTS()},
				}}}}, nil
			}
			return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticLockResponse{}}, nil
		})
		lockSharedKey(t, txn, primaryKey, upgradeKey)
		*requests = (*requests)[:0]

		tsoStarted := make(chan struct{})
		resumeTSO := make(chan struct{})
		store := txn.KVTxn.store.(*recorderStore)
		store.getTimestampWithRetry = func(*retry.Backoffer, string) (uint64, error) {
			close(tsoStarted)
			<-resumeTSO
			return 3, nil
		}

		laterDone := make(chan error, 1)
		go func() {
			laterDone <- txn.LockKeysWithWaitTime(context.Background(), kv.LockNoWait, laterKey)
		}()
		<-tsoStarted

		abortDone := make(chan error, 1)
		go func() {
			lockCtx := kv.NewLockCtx(4, kv.LockNoWait, time.Now())
			lockCtx.AllowSharedLockUpgrade = true
			abortDone <- txn.LockKeys(context.Background(), lockCtx, upgradeKey)
		}()

		var firstErr error
		select {
		case firstErr = <-abortDone:
		case <-time.After(time.Second):
			close(resumeTSO)
			require.FailNow(t, "LockKeysWithWaitTime held KVTxn.mu across timestamp acquisition")
		}
		var firstLost *tikverr.ErrSharedLockLost
		require.ErrorAs(t, firstErr, &firstLost)
		close(resumeTSO)

		laterErr := <-laterDone
		var laterLost *tikverr.ErrSharedLockLost
		require.ErrorAs(t, laterErr, &laterLost)
		require.Same(t, firstLost, laterLost)
		require.Len(t, *requests, 1)
	})

	t.Run("SharedLockAbortStateIsRaceSafeAndFirstErrorWins", func(t *testing.T) {
		txn := newTestTxn(t, 1)
		abortErrors := []error{
			errors.WithStack(&tikverr.ErrSharedLockLost{SharedLockLost: &kvrpcpb.SharedLockLost{Key: []byte("lost"), StartTs: 1}}),
			errors.WithStack(&tikverr.ErrLockUpgradeConflict{LockUpgradeConflict: &kvrpcpb.LockUpgradeConflict{
				Key: []byte("conflict"), StartTs: 1, OwnerStartTs: 2,
				Reason: kvrpcpb.LockUpgradeConflict_SecondUpgrader,
			}}),
		}
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i := 0; i < 64; i++ {
			wg.Add(2)
			go func(err error) {
				defer wg.Done()
				<-start
				txn.recordSharedLockAbort(err)
			}(abortErrors[i%len(abortErrors)])
			go func() {
				defer wg.Done()
				<-start
				_ = txn.getSharedLockAbortErr()
			}()
		}
		close(start)
		wg.Wait()
		stored := txn.getSharedLockAbortErr()
		require.True(t, stored == abortErrors[0] || stored == abortErrors[1])
	})

	t.Run("GateOffRejectsLocally", func(t *testing.T) {
		primaryKey := []byte("primary-key")
		upgradeKey := []byte("upgrade-key")
		txn, requests := newRecorderTxn(t, func(callIndex int, req *kvrpcpb.PessimisticLockRequest) (*tikvrpc.Response, error) {
			return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticLockResponse{}}, nil
		})
		lockSharedKey(t, txn, primaryKey, upgradeKey)

		requestCount := len(*requests)
		lockCtx := kv.NewLockCtx(2, kv.LockNoWait, time.Now())
		err := txn.lockKeys(context.TODO(), lockCtx, nil, upgradeKey)
		require.ErrorContains(t, err, "upgrading a shared lock to an exclusive lock is not supported")
		require.Len(t, *requests, requestCount)

		flags, err := txn.GetMemBuffer().GetFlags(upgradeKey)
		require.NoError(t, err)
		require.True(t, flags.HasLockedInShareMode())
	})

	t.Run("UpgradeWithoutPrimaryRejectsBeforeRPC", func(t *testing.T) {
		upgradeKey := []byte("upgrade-key")
		txn, requests := newRecorderTxn(t, func(callIndex int, req *kvrpcpb.PessimisticLockRequest) (*tikvrpc.Response, error) {
			return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticLockResponse{}}, nil
		})
		txn.GetMemBuffer().UpdateFlags(upgradeKey, kv.SetKeyLocked, kv.SetKeyLockedInShareMode)

		lockCtx := kv.NewLockCtx(2, kv.LockNoWait, time.Now())
		lockCtx.AllowSharedLockUpgrade = true
		err := txn.lockKeys(context.TODO(), lockCtx, nil, upgradeKey)
		require.ErrorContains(t, err, "pessimistic lock in share mode requires primary key to be selected")
		require.Empty(t, *requests)
		require.NotNil(t, txn.committer)
		require.Nil(t, txn.committer.primaryKey)

		flags, err := txn.GetMemBuffer().GetFlags(upgradeKey)
		require.NoError(t, err)
		require.True(t, flags.HasLocked())
		require.True(t, flags.HasLockedInShareMode())
	})

	t.Run("UpgradeWithZeroForUpdateTSRejectsBeforeRPC", func(t *testing.T) {
		primaryKey := []byte("primary-key")
		upgradeKey := []byte("upgrade-key")
		txn, requests := newRecorderTxn(t, func(callIndex int, req *kvrpcpb.PessimisticLockRequest) (*tikvrpc.Response, error) {
			return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticLockResponse{}}, nil
		})
		lockSharedKey(t, txn, primaryKey, upgradeKey)

		requestCount := len(*requests)
		lockCtx := kv.NewLockCtx(0, kv.LockNoWait, time.Now())
		lockCtx.AllowSharedLockUpgrade = true
		err := txn.lockKeys(context.TODO(), lockCtx, nil, upgradeKey)
		require.ErrorContains(t, err, "shared lock upgrade requires ForUpdateTS to be greater than zero")
		require.Len(t, *requests, requestCount)

		flags, err := txn.GetMemBuffer().GetFlags(upgradeKey)
		require.NoError(t, err)
		require.True(t, flags.HasLocked())
		require.True(t, flags.HasLockedInShareMode())
	})

	t.Run("GateOnSendsUpgradeSeparatelyAndPromotesLocalFlags", func(t *testing.T) {
		primaryKey := []byte("primary-key")
		upgradeKey := []byte("upgrade-key")
		normalKey1 := []byte("normal-key-1")
		normalKey2 := []byte("normal-key-2")
		txn, requests := newRecorderTxn(t, func(callIndex int, req *kvrpcpb.PessimisticLockRequest) (*tikvrpc.Response, error) {
			return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticLockResponse{}}, nil
		})
		lockSharedKey(t, txn, primaryKey, upgradeKey)
		*requests = (*requests)[:0]

		lockCtx := kv.NewLockCtx(2, kv.LockNoWait, time.Now())
		lockCtx.AllowSharedLockUpgrade = true
		require.NoError(t, txn.lockKeys(context.TODO(), lockCtx, nil, normalKey1, upgradeKey, normalKey2))

		require.Len(t, *requests, 2)
		require.Equal(t, kvrpcpb.Op_PessimisticLock, (*requests)[0].op)
		require.ElementsMatch(t, []string{string(normalKey1), string(normalKey2)}, keysAsStrings((*requests)[0].keys))
		require.Equal(t, kvrpcpb.Op_PessimisticLock, (*requests)[1].op)
		require.Equal(t, []string{string(upgradeKey)}, keysAsStrings((*requests)[1].keys))

		flags, err := txn.GetMemBuffer().GetFlags(upgradeKey)
		require.NoError(t, err)
		require.True(t, flags.HasLocked())
		require.False(t, flags.HasLockedInShareMode())

		committer, err := TxnProbe{KVTxn: txn.KVTxn}.NewCommitter(1)
		require.NoError(t, err)
		mutations := committer.MutationsOfKeys([][]byte{upgradeKey})
		prewriteReq := committer.BuildPrewriteRequest(1, 1, 1, mutations, 1).Req.(*kvrpcpb.PrewriteRequest)
		require.Len(t, prewriteReq.Mutations, 1)
		require.Equal(t, kvrpcpb.Op_Lock, prewriteReq.Mutations[0].Op)
	})

	t.Run("RejectUpgradeInAggressiveLockingMode", func(t *testing.T) {
		primaryKey := []byte("primary-key")
		upgradeKey := []byte("upgrade-key")
		txn, requests := newRecorderTxn(t, func(callIndex int, req *kvrpcpb.PessimisticLockRequest) (*tikvrpc.Response, error) {
			return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticLockResponse{}}, nil
		})
		lockSharedKey(t, txn, primaryKey, upgradeKey)

		requestCount := len(*requests)
		txn.StartAggressiveLocking()
		defer txn.CancelAggressiveLocking(context.Background())

		lockCtx := kv.NewLockCtx(2, kv.LockNoWait, time.Now())
		lockCtx.AllowSharedLockUpgrade = true
		err := txn.lockKeys(context.TODO(), lockCtx, nil, upgradeKey)
		require.ErrorContains(t, err, "shared lock upgrade is not supported in aggressive/fair locking mode")
		require.Len(t, *requests, requestCount)
		require.True(t, txn.IsInAggressiveLockingMode())
	})

	t.Run("UpgradeLockOnlyIfExistsRequiresReturnValues", func(t *testing.T) {
		primaryKey := []byte("primary-key")
		upgradeKey := []byte("upgrade-key")
		txn, _ := newRecorderTxn(t, func(callIndex int, req *kvrpcpb.PessimisticLockRequest) (*tikvrpc.Response, error) {
			return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticLockResponse{}}, nil
		})
		lockSharedKey(t, txn, primaryKey, upgradeKey)

		lockCtx := kv.NewLockCtx(2, kv.LockNoWait, time.Now())
		lockCtx.AllowSharedLockUpgrade = true
		lockCtx.LockOnlyIfExists = true
		err := txn.lockKeys(context.TODO(), lockCtx, nil, upgradeKey)
		var noReturnValueErr *tikverr.ErrLockOnlyIfExistsNoReturnValue
		require.ErrorAs(t, err, &noReturnValueErr)
		require.Equal(t, upgradeKey, noReturnValueErr.LockKey)
	})

	t.Run("ExplicitUpgradeFailureKeepsExistingSharedHolderAndEarlierExclusiveLocks", func(t *testing.T) {
		primaryKey := []byte("primary-key")
		upgradeKey := []byte("upgrade-key")
		normalKey := []byte("normal-key")
		txn, requests := newRecorderTxn(t, func(callIndex int, req *kvrpcpb.PessimisticLockRequest) (*tikvrpc.Response, error) {
			if len(req.Mutations) == 1 &&
				req.Mutations[0].Op == kvrpcpb.Op_PessimisticLock &&
				string(req.Mutations[0].Key) == string(upgradeKey) {
				return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticLockResponse{
					Errors: []*kvrpcpb.KeyError{{
						Conflict: &kvrpcpb.WriteConflict{
							StartTs:          1,
							ConflictTs:       2,
							ConflictCommitTs: 3,
							Key:              upgradeKey,
							Reason:           kvrpcpb.WriteConflict_PessimisticRetry,
						},
					}},
				}}, nil
			}
			return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticLockResponse{}}, nil
		})
		lockSharedKey(t, txn, primaryKey, upgradeKey)
		*requests = (*requests)[:0]

		lockCtx := kv.NewLockCtx(2, kv.LockNoWait, time.Now())
		lockCtx.AllowSharedLockUpgrade = true
		err := txn.lockKeys(context.TODO(), lockCtx, nil, normalKey, upgradeKey)
		require.True(t, tikverr.IsErrWriteConflict(err))
		require.Len(t, *requests, 2)
		require.Equal(t, []string{string(normalKey)}, keysAsStrings((*requests)[0].keys))
		require.Equal(t, []string{string(upgradeKey)}, keysAsStrings((*requests)[1].keys))

		upgradeFlags, err := txn.GetMemBuffer().GetFlags(upgradeKey)
		require.NoError(t, err)
		require.True(t, upgradeFlags.HasLocked())
		require.True(t, upgradeFlags.HasLockedInShareMode())

		normalFlags, err := txn.GetMemBuffer().GetFlags(normalKey)
		require.NoError(t, err)
		require.True(t, normalFlags.HasLocked())
		require.False(t, normalFlags.HasLockedInShareMode())

		require.ElementsMatch(t,
			[]string{string(primaryKey), string(upgradeKey), string(normalKey)},
			keysAsStrings(TxnProbe{KVTxn: txn.KVTxn}.CollectLockedKeys()))
	})

	t.Run("LockUpgradeConflict", func(t *testing.T) {
		tests := []struct {
			name   string
			reason kvrpcpb.LockUpgradeConflict_Reason
		}{
			{
				name:   "SecondUpgrader",
				reason: kvrpcpb.LockUpgradeConflict_SecondUpgrader,
			},
			{
				name:   "DuplicateInFlight",
				reason: kvrpcpb.LockUpgradeConflict_DuplicateInFlight,
			},
			{
				name:   "Unknown",
				reason: kvrpcpb.LockUpgradeConflict_Unknown,
			},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				primaryKey := []byte("primary-key")
				upgradeKey := []byte("upgrade-key")
				txn, requests := newRecorderTxn(t, func(callIndex int, req *kvrpcpb.PessimisticLockRequest) (*tikvrpc.Response, error) {
					if len(req.Mutations) == 1 &&
						req.Mutations[0].Op == kvrpcpb.Op_PessimisticLock &&
						string(req.Mutations[0].Key) == string(upgradeKey) {
						return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticLockResponse{
							Errors: []*kvrpcpb.KeyError{{
								LockUpgradeConflict: &kvrpcpb.LockUpgradeConflict{
									Key:          upgradeKey,
									StartTs:      1,
									OwnerStartTs: 2,
									Reason:       tt.reason,
								},
							}},
						}}, nil
					}
					return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticLockResponse{}}, nil
				})
				lockSharedKey(t, txn, primaryKey, upgradeKey)
				*requests = (*requests)[:0]

				lockCtx := kv.NewLockCtx(2, kv.LockNoWait, time.Now())
				lockCtx.AllowSharedLockUpgrade = true
				firstErr := txn.lockKeys(context.Background(), lockCtx, nil, upgradeKey)
				require.Error(t, firstErr)
				require.Len(t, *requests, 1)
				require.Equal(t, []string{string(upgradeKey)}, keysAsStrings((*requests)[0].keys))
				require.False(t, tikverr.IsErrWriteConflict(firstErr))
				require.False(t, tikverr.IsErrorUndetermined(firstErr))

				var retryable *tikverr.ErrRetryable
				require.False(t, stderrs.As(firstErr, &retryable))
				var deadlock *tikverr.ErrDeadlock
				require.False(t, stderrs.As(firstErr, &deadlock))

				var firstConflict *tikverr.ErrLockUpgradeConflict
				require.ErrorAs(t, firstErr, &firstConflict)
				require.Equal(t, upgradeKey, firstConflict.Key)
				require.Equal(t, uint64(1), firstConflict.StartTs)
				require.Equal(t, uint64(2), firstConflict.OwnerStartTs)
				require.Equal(t, tt.reason, firstConflict.Reason)

				flags, err := txn.GetMemBuffer().GetFlags(upgradeKey)
				require.NoError(t, err)
				require.True(t, flags.HasLocked())
				require.True(t, flags.HasLockedInShareMode())

				secondAbortErr := errors.WithStack(&tikverr.ErrSharedLockLost{
					SharedLockLost: &kvrpcpb.SharedLockLost{
						Key:     []byte("second-upgrade-key"),
						StartTs: txn.StartTS(),
					},
				})
				txn.recordSharedLockAbort(secondAbortErr)

				requestCount := len(*requests)
				laterErr := txn.LockKeys(
					context.Background(),
					kv.NewLockCtx(3, kv.LockNoWait, time.Now()),
					[]byte("later-key"),
				)
				var laterConflict *tikverr.ErrLockUpgradeConflict
				require.ErrorAs(t, laterErr, &laterConflict)
				require.Same(t, firstConflict, laterConflict)
				require.Len(t, *requests, requestCount)

				commitErr := txn.Commit(context.Background())
				var commitConflict *tikverr.ErrLockUpgradeConflict
				require.ErrorAs(t, commitErr, &commitConflict)
				require.Same(t, firstConflict, commitConflict)
				require.Len(t, *requests, requestCount)
				require.True(t, txn.Valid(), "abort commit rejection must leave rollback available")

				require.NoError(t, txn.Rollback())
				require.False(t, txn.Valid())
				rolledBack := make([][]byte, 0, 2)
				for _, request := range *requests {
					if request.cmd == tikvrpc.CmdPessimisticRollback {
						rolledBack = append(rolledBack, request.keys...)
					}
				}
				require.ElementsMatch(t, [][]byte{primaryKey, upgradeKey}, rolledBack)
			})
		}
	})

	t.Run("SharedLockLostAbortsTransactionButKeepsRollbackAvailable", func(t *testing.T) {
		primaryKey := []byte("primary-key")
		upgradeKey := []byte("upgrade-key")
		var txn *testTxn
		var requests *[]requestSummary
		txn, requests = newRecorderTxn(t, func(callIndex int, req *kvrpcpb.PessimisticLockRequest) (*tikvrpc.Response, error) {
			if len(req.Mutations) == 1 &&
				req.Mutations[0].Op == kvrpcpb.Op_PessimisticLock &&
				string(req.Mutations[0].Key) == string(upgradeKey) {
				return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticLockResponse{
					Errors: []*kvrpcpb.KeyError{{
						SharedLockLost: &kvrpcpb.SharedLockLost{
							Key:     append([]byte(nil), upgradeKey...),
							StartTs: txn.StartTS(),
						},
					}},
				}}, nil
			}
			return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticLockResponse{}}, nil
		})
		lockSharedKey(t, txn, primaryKey, upgradeKey)
		*requests = (*requests)[:0]

		lockCtx := kv.NewLockCtx(2, kv.LockNoWait, time.Now())
		lockCtx.AllowSharedLockUpgrade = true
		firstErr := txn.lockKeys(context.Background(), lockCtx, nil, upgradeKey)
		require.Error(t, firstErr)
		require.False(t, tikverr.IsErrorUndetermined(firstErr))
		require.Len(t, *requests, 1)

		var firstLost *tikverr.ErrSharedLockLost
		require.ErrorAs(t, firstErr, &firstLost)
		require.Equal(t, upgradeKey, firstLost.Key)
		require.Equal(t, txn.StartTS(), firstLost.StartTs)
		require.True(t, txn.Valid())

		flags, err := txn.GetMemBuffer().GetFlags(upgradeKey)
		require.NoError(t, err)
		require.True(t, flags.HasLocked())
		require.True(t, flags.HasLockedInShareMode())

		secondAbortErr := errors.WithStack(&tikverr.ErrLockUpgradeConflict{
			LockUpgradeConflict: &kvrpcpb.LockUpgradeConflict{
				Key:          []byte("second-upgrade-key"),
				StartTs:      txn.StartTS(),
				OwnerStartTs: 2,
				Reason:       kvrpcpb.LockUpgradeConflict_SecondUpgrader,
			},
		})
		txn.recordSharedLockAbort(secondAbortErr)

		requestCount := len(*requests)
		laterErr := txn.LockKeys(
			context.Background(),
			kv.NewLockCtx(3, kv.LockNoWait, time.Now()),
			[]byte("later-key"),
		)
		var laterLost *tikverr.ErrSharedLockLost
		require.ErrorAs(t, laterErr, &laterLost)
		require.Same(t, firstLost, laterLost)
		require.Len(t, *requests, requestCount)

		callbackCalled := false
		lockFuncErr := txn.LockKeysFunc(
			context.Background(),
			kv.NewLockCtx(3, kv.LockNoWait, time.Now()),
			func() { callbackCalled = true },
			[]byte("later-func-key"),
		)
		var lockFuncLost *tikverr.ErrSharedLockLost
		require.ErrorAs(t, lockFuncErr, &lockFuncLost)
		require.Same(t, firstLost, lockFuncLost)
		require.False(t, callbackCalled)
		require.Len(t, *requests, requestCount)

		commitErr := txn.Commit(context.Background())
		var commitLost *tikverr.ErrSharedLockLost
		require.ErrorAs(t, commitErr, &commitLost)
		require.Same(t, firstLost, commitLost)
		require.Len(t, *requests, requestCount)
		require.True(t, txn.Valid(), "abort commit rejection must leave rollback available")

		require.NoError(t, txn.Rollback())
		require.False(t, txn.Valid())
		rolledBack := make([][]byte, 0, 2)
		for _, request := range *requests {
			if request.cmd == tikvrpc.CmdPessimisticRollback {
				rolledBack = append(rolledBack, request.keys...)
			}
		}
		require.ElementsMatch(t, [][]byte{primaryKey, upgradeKey}, rolledBack)
	})

	t.Run("LegacyAbortUpgradeFailureLeavesTransactionUsable", func(t *testing.T) {
		primaryKey := []byte("primary-key")
		upgradeKey := []byte("upgrade-key")
		txn, requests := newRecorderTxn(t, func(callIndex int, req *kvrpcpb.PessimisticLockRequest) (*tikvrpc.Response, error) {
			if len(req.Mutations) == 1 &&
				req.Mutations[0].Op == kvrpcpb.Op_PessimisticLock &&
				string(req.Mutations[0].Key) == string(upgradeKey) {
				return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticLockResponse{
					Errors: []*kvrpcpb.KeyError{{
						Abort: "PessimisticLockNotFound during shared lock upgrade",
					}},
				}}, nil
			}
			return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticLockResponse{}}, nil
		})
		lockSharedKey(t, txn, primaryKey, upgradeKey)
		*requests = (*requests)[:0]

		lockCtx := kv.NewLockCtx(2, kv.LockNoWait, time.Now())
		lockCtx.AllowSharedLockUpgrade = true
		firstErr := txn.lockKeys(context.Background(), lockCtx, nil, upgradeKey)
		require.Error(t, firstErr)
		require.ErrorContains(t, firstErr, "tikv aborts txn: PessimisticLockNotFound during shared lock upgrade")
		require.False(t, tikverr.IsErrorUndetermined(firstErr))
		require.Len(t, *requests, 1)

		laterErr := txn.LockKeys(
			context.Background(),
			kv.NewLockCtx(3, kv.LockNoWait, time.Now()),
			[]byte("later-key"),
		)
		require.NoError(t, laterErr)
		require.Len(t, *requests, 2)
		require.NoError(t, txn.Rollback())
	})

	t.Run("EmptyKeyErrorUpgradeFailureLeavesTransactionUsable", func(t *testing.T) {
		primaryKey := []byte("primary-key")
		upgradeKey := []byte("upgrade-key")
		txn, requests := newRecorderTxn(t, func(callIndex int, req *kvrpcpb.PessimisticLockRequest) (*tikvrpc.Response, error) {
			if len(req.Mutations) == 1 &&
				req.Mutations[0].Op == kvrpcpb.Op_PessimisticLock &&
				string(req.Mutations[0].Key) == string(upgradeKey) {
				return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticLockResponse{
					Errors: []*kvrpcpb.KeyError{{}},
				}}, nil
			}
			return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticLockResponse{}}, nil
		})
		lockSharedKey(t, txn, primaryKey, upgradeKey)
		*requests = (*requests)[:0]

		lockCtx := kv.NewLockCtx(2, kv.LockNoWait, time.Now())
		lockCtx.AllowSharedLockUpgrade = true
		firstErr := txn.lockKeys(context.Background(), lockCtx, nil, upgradeKey)
		require.Error(t, firstErr)
		require.ErrorContains(t, firstErr, "unexpected KeyError")
		require.False(t, tikverr.IsErrorUndetermined(firstErr))
		require.Len(t, *requests, 1)

		laterErr := txn.LockKeys(
			context.Background(),
			kv.NewLockCtx(3, kv.LockNoWait, time.Now()),
			[]byte("later-key"),
		)
		require.NoError(t, laterErr)
		require.Len(t, *requests, 2)
		require.NoError(t, txn.Rollback())
	})

	t.Run("UndeterminedTakesPrecedenceOverSharedLockAbortState", func(t *testing.T) {
		primaryKey := []byte("primary-key")
		upgradeKey := []byte("upgrade-key")
		txn, requests := newRecorderTxn(t, func(callIndex int, req *kvrpcpb.PessimisticLockRequest) (*tikvrpc.Response, error) {
			return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticLockResponse{}}, nil
		})
		lockSharedKey(t, txn, primaryKey, upgradeKey)
		*requests = (*requests)[:0]

		abortErr := errors.WithStack(&tikverr.ErrSharedLockLost{
			SharedLockLost: &kvrpcpb.SharedLockLost{
				Key:     []byte("upgrade-key"),
				StartTs: txn.StartTS(),
			},
		})
		txn.recordSharedLockAbort(abortErr)
		txn.committer.setUndeterminedErr(errors.New("unknown upgrade outcome"))

		laterErr := txn.LockKeys(
			context.Background(),
			kv.NewLockCtx(3, kv.LockNoWait, time.Now()),
			[]byte("later-key"),
		)
		require.Error(t, laterErr)
		require.True(t, tikverr.IsErrorUndetermined(laterErr))
		require.Empty(t, *requests)

		commitErr := txn.Commit(context.Background())
		require.Error(t, commitErr)
		require.True(t, tikverr.IsErrorUndetermined(commitErr))
		require.Empty(t, *requests)
		require.False(t, txn.Valid())

		require.ErrorIs(t, txn.Rollback(), tikverr.ErrInvalidTxn)
	})

	t.Run("MissingResponseBodyUpgradeFailureLeavesTransactionUsable", func(t *testing.T) {
		primaryKey := []byte("primary-key")
		upgradeKey := []byte("upgrade-key")
		txn, requests := newRecorderTxn(t, func(callIndex int, req *kvrpcpb.PessimisticLockRequest) (*tikvrpc.Response, error) {
			if len(req.Mutations) == 1 &&
				req.Mutations[0].Op == kvrpcpb.Op_PessimisticLock &&
				string(req.Mutations[0].Key) == string(upgradeKey) {
				return &tikvrpc.Response{}, nil
			}
			return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticLockResponse{}}, nil
		})
		lockSharedKey(t, txn, primaryKey, upgradeKey)
		*requests = (*requests)[:0]

		lockCtx := kv.NewLockCtx(2, kv.LockNoWait, time.Now())
		lockCtx.AllowSharedLockUpgrade = true
		err := txn.lockKeys(context.TODO(), lockCtx, nil, upgradeKey)
		require.ErrorIs(t, err, tikverr.ErrBodyMissing)
		require.False(t, tikverr.IsErrorUndetermined(err))
		require.Len(t, *requests, 1)
		require.Equal(t, []string{string(upgradeKey)}, keysAsStrings((*requests)[0].keys))

		flags, err := txn.GetMemBuffer().GetFlags(upgradeKey)
		require.NoError(t, err)
		require.True(t, flags.HasLocked())
		require.True(t, flags.HasLockedInShareMode())

		err = txn.LockKeys(context.TODO(), kv.NewLockCtx(2, kv.LockNoWait, time.Now()), []byte("later-key"))
		require.NoError(t, err)
		require.Len(t, *requests, 2)
		require.Equal(t, tikvrpc.CmdPessimisticLock, (*requests)[1].cmd)
		require.Equal(t, []string{"later-key"}, keysAsStrings((*requests)[1].keys))
		require.True(t, txn.Valid())
		require.NoError(t, txn.Rollback())
		require.False(t, txn.Valid())

		rolledBack := make([][]byte, 0, 3)
		for _, request := range *requests {
			if request.cmd == tikvrpc.CmdPessimisticRollback {
				rolledBack = append(rolledBack, request.keys...)
			}
		}
		require.ElementsMatch(t, [][]byte{primaryKey, upgradeKey, []byte("later-key")}, rolledBack)
	})
}

func TestSharedLockCommitterIncompatibilities(t *testing.T) {
	t.Run("RejectSharedLockPrimaryKey", func(t *testing.T) {
		key := []byte("shared-key")
		txn := newTestTxn(t, 1)
		txn.SetPessimistic(true)
		txn.GetMemBuffer().UpdateFlags(key, kv.SetKeyLocked, kv.SetKeyLockedInShareMode)

		committer, err := newTwoPhaseCommitter(txn.KVTxn, 1)
		require.NoError(t, err)
		committer.primaryKey = key
		err = committer.initKeysAndMutations(context.Background())
		require.ErrorContains(t, err, "shared lock key cannot be used as transaction primary key")
	})

	t.Run("DisableAsyncCommitAndOnePC", func(t *testing.T) {
		startTS := uint64(1)
		newGlobalTxn := func() *testTxn {
			txn := newTestTxnWithOptions(t, startTS, &TxnOptions{
				TxnScope: oracle.GlobalTxnScope,
				StartTS:  &startTS,
			})
			txn.SetPessimistic(true)
			txn.SetEnableAsyncCommit(true)
			txn.SetEnable1PC(true)
			return txn
		}

		plainTxn := newGlobalTxn()
		plainTxn.GetMemBuffer().UpdateFlags([]byte("primary-key"), kv.SetKeyLocked)
		plainCommitter, err := TxnProbe{KVTxn: plainTxn.KVTxn}.NewCommitter(1)
		require.NoError(t, err)
		require.True(t, plainCommitter.CheckAsyncCommit())
		require.True(t, plainCommitter.CheckOnePC())

		sharedTxn := newGlobalTxn()
		sharedTxn.GetMemBuffer().UpdateFlags([]byte("primary-key"), kv.SetKeyLocked)
		sharedTxn.GetMemBuffer().UpdateFlags([]byte("shared-key"), kv.SetKeyLocked, kv.SetKeyLockedInShareMode)
		sharedCommitter, err := TxnProbe{KVTxn: sharedTxn.KVTxn}.NewCommitter(1)
		require.NoError(t, err)
		require.False(t, sharedCommitter.CheckAsyncCommit())
		require.False(t, sharedCommitter.CheckOnePC())
	})

	t.Run("RejectPipelinedFlush", func(t *testing.T) {
		startTS := uint64(1)
		key := []byte("shared-key")
		txn := newTestTxnWithOptions(t, startTS, &TxnOptions{
			StartTS: &startTS,
			PipelinedTxn: PipelinedTxnOptions{
				Enable:                 true,
				FlushConcurrency:       1,
				ResolveLockConcurrency: 1,
			},
		})
		defer txn.pipelinedCancel()
		require.NoError(t, txn.GetMemBuffer().SetWithFlags(key, []byte("value"), kv.SetKeyLocked, kv.SetKeyLockedInShareMode))

		flushed, err := txn.GetMemBuffer().Flush(true)
		require.NoError(t, err)
		require.True(t, flushed)
		err = txn.GetMemBuffer().FlushWait()
		require.ErrorContains(t, err, "shared lock is not supported in pipelined transaction")
	})
}

func TestPipelinedFlushChecksTransactionKillSignal(t *testing.T) {
	killed := uint32(7)
	handlerErr := stderrs.New("interrupted by kill signal handler")
	handlerVars := kv.NewVariables(nil)
	handlerVars.KillSignalHandler = testKillSignalHandler(func() error {
		return handlerErr
	})

	for _, tc := range []struct {
		name    string
		vars    *kv.Variables
		wantErr error
	}{
		{"legacy signal", kv.NewVariables(&killed), tikverr.ErrQueryInterruptedWithSignal{Signal: killed}},
		{"handler", handlerVars, handlerErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			startTS := uint64(1)
			txn := newTestTxnWithOptions(t, startTS, &TxnOptions{
				StartTS: &startTS,
				PipelinedTxn: PipelinedTxnOptions{
					Enable:                 true,
					FlushConcurrency:       1,
					ResolveLockConcurrency: 1,
				},
			})
			defer txn.pipelinedCancel()

			var sent atomic.Int32
			txn.store.client.onSend = func(context.Context, string, *tikvrpc.Request, time.Duration) (*tikvrpc.Response, error) {
				sent.Add(1)
				return &tikvrpc.Response{}, nil
			}
			txn.SetVars(tc.vars)
			require.NoError(t, txn.GetMemBuffer().Set([]byte("key"), []byte("value")))
			flushed, err := txn.GetMemBuffer().Flush(true)
			require.NoError(t, err)
			require.True(t, flushed)

			err = txn.GetMemBuffer().FlushWait()
			require.Zero(t, sent.Load(), "interrupted flush sent a TiKV request")
			require.ErrorIs(t, err, tc.wantErr)
		})
	}
}

// A rejected prewrite must not send rollback records for keys that were never written.
func TestCommitAdmission(t *testing.T) {
	txn := newTestTxn(t, 1)
	t.Cleanup(txn.store.cache.Close)
	txn.store.client.onSend = func(_ context.Context, _ string, req *tikvrpc.Request, _ time.Duration) (*tikvrpc.Response, error) {
		t.Errorf("unexpected request: %s", req.Type)
		return nil, errors.New("unexpected request")
	}
	require.NoError(t, txn.Set([]byte("k"), []byte("a")))
	require.NoError(t, txn.Set([]byte("k"), []byte("bb")))
	txn.SetCommitAdmission(true, func(cost CommitCost) error {
		// Primary + consolidated key/value in prewrite, then the commit key.
		require.Equal(t, float64(5), cost.WeightedWriteBytes)
		require.Equal(t, float64(2), cost.WeightedWriteRequests)
		return errors.New("rejected by admission")
	})
	c, err := newTwoPhaseCommitter(txn.KVTxn, 0)
	require.NoError(t, err)
	txn.committer = c
	require.NoError(t, c.initKeysAndMutations(context.Background()))
	require.ErrorContains(t, c.execute(context.Background()), "rejected by admission")
	c.cleanWg.Wait()
	require.False(t, c.prewriteStarted)
}

type discardCommitMutations struct{}

func (discardCommitMutations) IsUnnecessaryKeyValue([]byte, []byte, kv.KeyFlags) (bool, error) {
	return true, nil
}

func TestEmptyCommitAdmission(t *testing.T) {
	rejected := errors.New("rejected by admission")
	for _, tc := range []struct {
		name    string
		filter  bool
		check   bool
		wantErr error
	}{
		{name: "without callback"},
		{name: "accepted", check: true},
		{name: "rejected", check: true, wantErr: rejected},
		{name: "filtered", filter: true, check: true, wantErr: rejected},
	} {
		t.Run(tc.name, func(t *testing.T) {
			txn := newTestTxn(t, 1)
			t.Cleanup(txn.store.cache.Close)
			if tc.filter {
				require.NoError(t, txn.Set([]byte("local"), []byte("value")))
				txn.SetKVFilter(discardCommitMutations{})
			}
			var check func(CommitCost) error
			calls := 0
			if tc.check {
				check = func(cost CommitCost) error {
					calls++
					require.Equal(t, CommitCost{}, cost)
					return tc.wantErr
				}
			}
			txn.SetCommitAdmission(true, check)
			require.Equal(t, tc.check, txn.estimateCommitCost)
			require.ErrorIs(t, txn.Commit(context.Background()), tc.wantErr)
			if tc.check {
				require.Equal(t, 1, calls)
			}
		})
	}
}

func TestCommitAdmissionRollsBackPessimisticLocks(t *testing.T) {
	txn := newTestTxn(t, 1)
	t.Cleanup(txn.store.cache.Close)
	txn.KVTxn.store = &recorderStore{mockStore: txn.store}
	txn.SetPessimistic(true)
	key := []byte("key")
	var rollbackRequests atomic.Int32
	txn.store.client.onSend = func(_ context.Context, _ string, req *tikvrpc.Request, _ time.Duration) (*tikvrpc.Response, error) {
		switch req.Type {
		case tikvrpc.CmdPessimisticLock:
			return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticLockResponse{}}, nil
		case tikvrpc.CmdPessimisticRollback:
			rollbackRequests.Add(1)
			require.Equal(t, [][]byte{key}, req.PessimisticRollback().GetKeys())
			return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticRollbackResponse{}}, nil
		default:
			t.Errorf("unexpected request: %s", req.Type)
			return nil, errors.New("unexpected request")
		}
	}
	require.NoError(t, txn.LockKeys(context.Background(), kv.NewLockCtx(2, kv.LockNoWait, time.Now()), key))
	require.NoError(t, txn.Set(key, []byte("value")))
	rejected := errors.New("rejected by admission")
	txn.SetCommitAdmission(false, func(cost CommitCost) error {
		require.Equal(t, CommitCost{}, cost)
		return rejected
	})
	c := txn.committer
	require.NoError(t, c.initKeysAndMutations(context.Background()))
	require.ErrorIs(t, c.execute(context.Background()), rejected)
	require.EqualValues(t, 1, rollbackRequests.Load())
	c.cleanWg.Wait()
	require.False(t, c.prewriteStarted)
}

func TestCommitTimestampFailureWithAdmission(t *testing.T) {
	startTS := uint64(1)
	txn := newTestTxnWithOptions(t, startTS, &TxnOptions{StartTS: &startTS, TxnScope: oracle.GlobalTxnScope})
	t.Cleanup(txn.store.cache.Close)
	txn.SetEnable1PC(true)
	timestampErr := errors.New("timestamp unavailable")
	txn.KVTxn.store = &recorderStore{
		mockStore: txn.store,
		getTimestampWithRetry: func(*retry.Backoffer, string) (uint64, error) {
			return 0, timestampErr
		},
	}
	txn.SetCommitAdmission(false, func(CommitCost) error {
		t.Error("admission ran after timestamp failure")
		return nil
	})
	require.NoError(t, txn.Set([]byte("key"), []byte("value")))
	c, err := newTwoPhaseCommitter(txn.KVTxn, 0)
	require.NoError(t, err)
	txn.committer = c
	require.NoError(t, c.initKeysAndMutations(context.Background()))

	var before, after dto.Metric
	require.NoError(t, metrics.OnePCTxnCounterError.Write(&before))
	require.ErrorIs(t, c.execute(context.Background()), timestampErr)
	c.cleanWg.Wait()
	require.NoError(t, metrics.OnePCTxnCounterError.Write(&after))
	require.Equal(t, before.GetCounter().GetValue()+1, after.GetCounter().GetValue())
	require.False(t, c.prewriteStarted)
}

func TestCommitAdmissionWithColdRegionCache(t *testing.T) {
	txn := newTestTxn(t, 1)
	txn.store.cache.SetPDClient(&mockPDClient{
		extraPeers: []*metapb.Peer{{Id: 2, StoreId: 2}, {Id: 3, StoreId: 3}},
	})
	require.Nil(t, txn.store.cache.TryLocateKey([]byte("k")))
	require.NoError(t, txn.Set([]byte("k"), []byte("bb")))
	var actual CommitCost
	txn.SetCommitAdmission(true, func(cost CommitCost) error {
		actual = cost
		return errors.New("rejected by admission")
	})
	c, err := newTwoPhaseCommitter(txn.KVTxn, 0)
	require.NoError(t, err)
	txn.committer = c
	require.NoError(t, c.initKeysAndMutations(context.Background()))
	require.ErrorContains(t, c.execute(context.Background()), "rejected by admission")
	require.False(t, c.prewriteStarted)
	require.Equal(t, CommitCost{WeightedWriteBytes: 15, WeightedWriteRequests: 6}, actual)
}

func TestCleanupUsesResourceControlContext(t *testing.T) {
	txn := newTestTxn(t, 1)
	t.Cleanup(txn.store.cache.Close)
	txn.KVTxn.store = &recorderStore{mockStore: txn.store}
	txn.SetResourceGroupName("original")
	txn.SetResourceControlContextProvider(func() (string, uint64) { return "switched", 1 })
	txn.store.client.onSend = func(_ context.Context, _ string, req *tikvrpc.Request, _ time.Duration) (*tikvrpc.Response, error) {
		require.Equal(t, tikvrpc.CmdBatchRollback, req.Type)
		require.Equal(t, "switched", req.ResourceControlContext.GetResourceGroupName())
		require.EqualValues(t, 1, req.ResourceControlContext.GetOverridePriority())
		return &tikvrpc.Response{Resp: &kvrpcpb.BatchRollbackResponse{}}, nil
	}
	c, err := newTwoPhaseCommitter(txn.KVTxn, 0)
	require.NoError(t, err)
	bo := retry.NewBackofferWithVars(context.Background(), 1000, txn.vars)
	require.NoError(t, c.cleanupMutations(bo, &PlainMutations{keys: [][]byte{[]byte("key")}}))
}

func TestPrewriteResourceContextPerBatch(t *testing.T) {
	txn := newTestTxn(t, 1)
	txn.SetResourceGroupName("source")
	var group string
	var priority uint64
	provider := tikvrpc.ResourceControlContextProvider(func() (string, uint64) { return group, priority })
	txn.SetResourceControlContextProvider(provider)
	require.NoError(t, txn.Set([]byte("k"), []byte("v")))
	c, err := newTwoPhaseCommitter(txn.KVTxn, 0)
	require.NoError(t, err)
	require.NoError(t, c.initKeysAndMutations(context.Background()))
	batch := batchMutations{mutations: c.mutations, isPrimary: true}
	first := c.buildPrewriteRequest(batch, 1)
	group = "target"
	second := c.buildPrewriteRequest(batch, 1)
	group, priority = "", 1
	third := c.buildPrewriteRequest(batch, 1)
	require.Equal(t, "source", first.ResourceControlContext.ResourceGroupName)
	require.Zero(t, first.ResourceControlContext.OverridePriority)
	require.Equal(t, "target", second.ResourceControlContext.ResourceGroupName)
	require.Zero(t, second.ResourceControlContext.OverridePriority)
	require.Equal(t, "source", third.ResourceControlContext.ResourceGroupName)
	require.EqualValues(t, 1, third.ResourceControlContext.OverridePriority)
	require.Empty(t, provider.Context("").ResourceGroupName)
	require.Zero(t, provider.Context("").OverridePriority)
}

type snapshotScanTestStore struct{ *mockStore }

func (snapshotScanTestStore) GetLockResolver() *txnlock.LockResolver { return nil }

func TestSnapshotScanCarriesStatementContext(t *testing.T) {
	txn := newTestTxn(t, 1)
	t.Cleanup(txn.store.cache.Close)
	txn.store.readOracle = oracles.NewLocalOracle()
	snapshot := txnsnapshot.NewTiKVSnapshot(snapshotScanTestStore{txn.store}, 1, 0)
	ru := util.NewRUDetails()
	tracer := mocktracer.New()
	span := tracer.StartSpan("statement")
	defer span.Finish()
	ctx := opentracing.ContextWithSpan(context.WithValue(context.Background(), util.RUDetailsCtxKey, ru), span)
	snapshot.SetScanContext(ctx)
	var requests []tikvrpc.CmdType
	txn.store.client.onSend = func(ctx context.Context, _ string, req *tikvrpc.Request, _ time.Duration) (*tikvrpc.Response, error) {
		requests = append(requests, req.Type)
		require.Same(t, ru, ctx.Value(util.RUDetailsCtxKey))
		switch req.Type {
		case tikvrpc.CmdScan:
			key := []byte("a")
			return &tikvrpc.Response{Resp: &kvrpcpb.ScanResponse{Pairs: []*kvrpcpb.KvPair{
				{Key: key, Error: &kvrpcpb.KeyError{Locked: &kvrpcpb.LockInfo{Key: key}}},
			}}}, nil
		case tikvrpc.CmdGet:
			return &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{Value: []byte("value")}}, nil
		default:
			t.Fatalf("unexpected request: %s", req.Type)
			return nil, nil
		}
	}
	iter, err := snapshot.Iter([]byte("a"), []byte("b"))
	require.NoError(t, err)
	defer iter.Close()
	require.Equal(t, []tikvrpc.CmdType{tikvrpc.CmdScan, tikvrpc.CmdGet}, requests)
	require.Equal(t, []byte("value"), iter.Value())
	var lockRead *mocktracer.MockSpan
	for _, span := range tracer.FinishedSpans() {
		if span.OperationName == "tikvSnapshot.get" {
			lockRead = span
		}
	}
	require.NotNil(t, lockRead)
	require.Equal(t, span.Context().(mocktracer.MockSpanContext).TraceID, lockRead.SpanContext.TraceID)
}

func TestSnapshotScanContextCanBeCleared(t *testing.T) {
	txn := newTestTxn(t, 1)
	t.Cleanup(txn.store.cache.Close)
	txn.store.readOracle = oracles.NewLocalOracle()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	txn.snapshot.SetScanContext(ctx)
	txn.store.client.onSend = func(ctx context.Context, _ string, _ *tikvrpc.Request, _ time.Duration) (*tikvrpc.Response, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return &tikvrpc.Response{Resp: &kvrpcpb.ScanResponse{}}, nil
	}

	_, err := txn.snapshot.Iter([]byte("a"), []byte("b"))
	require.ErrorIs(t, err, context.Canceled)
	txn.snapshot.SetScanContext(nil) //nolint:staticcheck // A nil context exercises the documented scan context reset.
	iter, err := txn.snapshot.Iter([]byte("a"), []byte("b"))
	require.NoError(t, err)
	iter.Close()
}

func TestCommitRUReplicaFactor(t *testing.T) {
	region := &metapb.Region{Peers: []*metapb.Peer{
		{Role: metapb.PeerRole_Voter}, {Role: metapb.PeerRole_Learner},
	}}
	require.EqualValues(t, 2, locate.ResourceControlReplicaCount(region))
	require.EqualValues(t, 1, txnFileReplicaCount(region))
	require.EqualValues(t, 1, locate.ResourceControlReplicaCount(nil))
	require.EqualValues(t, 1, txnFileReplicaCount(nil))
}

func TestAsyncPessimisticRollbackReadsVarsBeforeReturning(t *testing.T) {
	key := []byte("key")
	txn := newTestTxn(t, 1)
	txn.KVTxn.store = &recorderStore{mockStore: txn.store, ctx: context.Background()}
	txn.SetPessimistic(true)
	txn.store.client.onSend = func(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
		switch req.Type {
		case tikvrpc.CmdPessimisticLock:
			return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticLockResponse{}}, nil
		case tikvrpc.CmdPessimisticRollback:
			return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticRollbackResponse{}}, nil
		default:
			return nil, errors.Errorf("unexpected RPC command: %s", req.Type)
		}
	}
	lockCtx := kv.NewLockCtx(2, kv.LockNoWait, time.Now())
	require.NoError(t, txn.lockKeys(context.Background(), lockCtx, nil, key))
	txn.committer.close()

	// The caller does not always wait for the rollback, so it can change the variables while the rollback is still
	// running. The race detector reports the rollback goroutine if it reads them.
	done := txn.asyncPessimisticRollback(context.Background(), [][]byte{key}, 0)
	killed := uint32(0)
	txn.SetVars(kv.NewVariables(&killed))
	<-done
}

func TestAsyncPessimisticRollbackCopiesKeysBeforeReturning(t *testing.T) {
	key := []byte("key-a")
	txn := newTestTxn(t, 1)
	txn.KVTxn.store = &recorderStore{mockStore: txn.store, ctx: context.Background()}
	txn.SetPessimistic(true)
	keyReused := make(chan struct{})
	var rollbackKeys [][]byte
	txn.store.client.onSend = func(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
		switch req.Type {
		case tikvrpc.CmdPessimisticLock:
			return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticLockResponse{}}, nil
		case tikvrpc.CmdPessimisticRollback:
			// Read the keys of the request only after the caller has reused its buffer.
			<-keyReused
			for _, k := range req.PessimisticRollback().Keys {
				rollbackKeys = append(rollbackKeys, append([]byte(nil), k...))
			}
			return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticRollbackResponse{}}, nil
		default:
			return nil, errors.Errorf("unexpected RPC command: %s", req.Type)
		}
	}
	lockCtx := kv.NewLockCtx(2, kv.LockNoWait, time.Now())
	require.NoError(t, txn.lockKeys(context.Background(), lockCtx, nil, key))
	txn.committer.close()

	// The caller does not always wait for the rollback, so it can reuse the buffers of the keys while the rollback
	// is still running. The rollback must still unlock the keys it was given.
	done := txn.asyncPessimisticRollback(context.Background(), [][]byte{key}, 0)
	copy(key, "key-b")
	close(keyReused)
	<-done
	require.Equal(t, [][]byte{[]byte("key-a")}, rollbackKeys)
}

func TestCloneKeys(t *testing.T) {
	keys := [][]byte{[]byte("a"), {}, []byte("bcd")}
	cloned := cloneKeys(keys)
	require.Equal(t, keys, cloned)

	// The copy shares no memory with the original keys, and its keys share no memory with each other.
	keys[0][0] = 'x'
	require.Equal(t, []byte("a"), cloned[0])
	cloned[0] = append(cloned[0], 'y')
	require.Equal(t, []byte("bcd"), cloned[2])

	require.Empty(t, cloneKeys(nil))
}
