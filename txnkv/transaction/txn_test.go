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
	"github.com/tikv/client-go/v2/internal/latch"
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

	ctx        context.Context
	cache      *locate.RegionCache
	client     fnClient
	readOracle oracle.Oracle
}

func (m *mockStore) Ctx() context.Context {
	if m.ctx != nil {
		return m.ctx
	}
	return context.Background()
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

	t.Run("SharedPrimaryKeepsProtocolAfterUpgrade", func(t *testing.T) {
		primary := []byte("primary")
		var upgradeFlags []bool
		txn, _ := newRecorderTxn(t, func(_ int, req *kvrpcpb.PessimisticLockRequest) (*tikvrpc.Response, error) {
			require.Equal(t, primary, req.PrimaryLock)
			require.Equal(t, uint64(1), req.StartVersion)
			upgradeFlags = append(upgradeFlags, req.IsSharedLockUpgrade)
			return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticLockResponse{}}, nil
		})
		txn.StartAggressiveLocking()
		require.NoError(t, txn.LockKeys(context.Background(), sharedReadCtx(2), primary))
		require.True(t, txn.usesSharedLockPrimary)
		require.False(t, txn.IsInAggressiveLockingMode())
		require.NoError(t, txn.committer.initKeysAndMutations(context.Background()))
		require.Equal(t, kvrpcpb.Op_SharedLock, txn.committer.mutations.GetOp(0))
		// The session option may be turned off while this transaction is open.
		txn.StartAggressiveLocking()
		require.False(t, txn.IsInAggressiveLockingMode())
		require.NoError(t, txn.LockKeys(context.Background(), kv.NewLockCtx(3, kv.LockNoWait, time.Now()), primary))
		require.NoError(t, txn.LockKeys(context.Background(), kv.NewLockCtx(4, kv.LockNoWait, time.Now()), []byte("other")))
		require.Equal(t, []bool{false, true, false}, upgradeFlags)
		require.NoError(t, txn.committer.initKeysAndMutations(context.Background()))
		require.True(t, txn.committer.hasSharedLocks)
		require.Equal(t, primary, txn.committer.primaryKey)
		require.NoError(t, txn.Rollback())
	})

	t.Run("MissingRCKeyDoesNotSelectSharedPrimary", func(t *testing.T) {
		txn, _ := newRecorderTxn(t, func(_ int, req *kvrpcpb.PessimisticLockRequest) (*tikvrpc.Response, error) {
			return notFoundLockResp(), nil
		})
		lock := sharedReadCtx(2)
		lock.LockOnlyIfExists = true
		lock.InitReturnValues(1)
		require.NoError(t, txn.LockKeys(context.Background(), lock, []byte("missing")))
		require.Empty(t, txn.committer.primaryKey)
		require.False(t, txn.usesSharedLockPrimary)
		require.Empty(t, txn.collectLockedKeys())
	})
	for _, upgrade := range []bool{false, true} {
		name := "DeadlockOnNewKeyAbortsSharedTransaction"
		if upgrade {
			name = "UpgradeDeadlockAbortsSharedTransaction"
		}
		t.Run(name, func(t *testing.T) {
			txn, requests := newRecorderTxn(t, func(call int, req *kvrpcpb.PessimisticLockRequest) (*tikvrpc.Response, error) {
				response := &kvrpcpb.PessimisticLockResponse{}
				if call == 1 {
					response.Errors = []*kvrpcpb.KeyError{{Deadlock: &kvrpcpb.Deadlock{
						LockKey: req.Mutations[0].Key, DeadlockKeyHash: farm.Fingerprint64(req.Mutations[0].Key),
					}}}
				}
				return &tikvrpc.Response{Resp: response}, nil
			})
			key := []byte("primary")
			require.NoError(t, txn.LockKeys(context.Background(), sharedReadCtx(2), key))
			if !upgrade {
				key = []byte("new-key")
			}
			err := txn.LockKeys(context.Background(), kv.NewLockCtx(3, kv.LockNoWait, time.Now()), key)
			var deadlock *tikverr.ErrDeadlock
			require.ErrorAs(t, err, &deadlock)
			require.False(t, deadlock.IsRetryable)
			txn.KVTxn.store.WaitGroup().Wait()
			reqBeforeCommit := len(*requests)
			require.Same(t, deadlock, txn.Commit(context.Background()))
			require.False(t, txn.Valid())
			require.Equal(t, uint32(stateClosed), atomic.LoadUint32((*uint32)(&txn.committer.state)))
			require.ErrorIs(t, txn.Rollback(), tikverr.ErrInvalidTxn)
			require.Greater(t, len(*requests), reqBeforeCommit)
			var rolledBack [][]byte
			for _, req := range (*requests)[reqBeforeCommit:] {
				require.Equal(t, tikvrpc.CmdPessimisticRollback, req.cmd)
				rolledBack = append(rolledBack, req.keys...)
			}
			require.ElementsMatch(t, [][]byte{[]byte("primary")}, rolledBack)
		})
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
		require.False(t, txn.IsReadOnly())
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

	type upgradeAbortCase struct {
		name        string
		keyErr      func(startTS uint64, key []byte) *kvrpcpb.KeyError
		secondAbort func(startTS uint64) error
		checkCause  func(t *testing.T, startTS uint64, key []byte, err error) func(*testing.T, error)
	}
	newConflictCase := func(name string, reason kvrpcpb.LockUpgradeConflict_Reason) upgradeAbortCase {
		return upgradeAbortCase{
			name: "LockUpgradeConflict/" + name,
			keyErr: func(_ uint64, key []byte) *kvrpcpb.KeyError {
				return &kvrpcpb.KeyError{LockUpgradeConflict: &kvrpcpb.LockUpgradeConflict{
					Key: key, StartTs: 1, OwnerStartTs: 2, Reason: reason,
				}}
			},
			secondAbort: func(startTS uint64) error {
				return errors.WithStack(&tikverr.ErrSharedLockLost{
					SharedLockLost: &kvrpcpb.SharedLockLost{Key: []byte("second-upgrade-key"), StartTs: startTS},
				})
			},
			checkCause: func(t *testing.T, _ uint64, key []byte, err error) func(*testing.T, error) {
				var first *tikverr.ErrLockUpgradeConflict
				require.ErrorAs(t, err, &first)
				require.Equal(t, key, first.Key)
				require.Equal(t, uint64(1), first.StartTs)
				require.Equal(t, uint64(2), first.OwnerStartTs)
				require.Equal(t, reason, first.Reason)
				return func(t *testing.T, gotErr error) {
					var got *tikverr.ErrLockUpgradeConflict
					require.ErrorAs(t, gotErr, &got)
					require.Same(t, first, got)
				}
			},
		}
	}
	upgradeAbortCases := []upgradeAbortCase{
		newConflictCase("SecondUpgrader", kvrpcpb.LockUpgradeConflict_SecondUpgrader),
		newConflictCase("DuplicateInFlight", kvrpcpb.LockUpgradeConflict_DuplicateInFlight),
		newConflictCase("Unknown", kvrpcpb.LockUpgradeConflict_Unknown),
		{
			name: "SharedLockLost",
			keyErr: func(startTS uint64, key []byte) *kvrpcpb.KeyError {
				return &kvrpcpb.KeyError{SharedLockLost: &kvrpcpb.SharedLockLost{
					Key: append([]byte(nil), key...), StartTs: startTS,
				}}
			},
			secondAbort: func(startTS uint64) error {
				return errors.WithStack(&tikverr.ErrLockUpgradeConflict{
					LockUpgradeConflict: &kvrpcpb.LockUpgradeConflict{
						Key: []byte("second-upgrade-key"), StartTs: startTS, OwnerStartTs: 2, Reason: kvrpcpb.LockUpgradeConflict_SecondUpgrader,
					},
				})
			},
			checkCause: func(t *testing.T, startTS uint64, key []byte, err error) func(*testing.T, error) {
				var first *tikverr.ErrSharedLockLost
				require.ErrorAs(t, err, &first)
				require.Equal(t, key, first.Key)
				require.Equal(t, startTS, first.StartTs)
				return func(t *testing.T, gotErr error) {
					var got *tikverr.ErrSharedLockLost
					require.ErrorAs(t, gotErr, &got)
					require.Same(t, first, got)
				}
			},
		},
	}
	for _, tt := range upgradeAbortCases {
		for _, viaCommit := range []bool{false, true} {
			subName := tt.name + "/DirectRollback"
			if viaCommit {
				subName = tt.name + "/CommitCleansUp"
			}
			t.Run(subName, func(t *testing.T) {
				primaryKey := []byte("primary-key")
				upgradeKey := []byte("upgrade-key")
				var txn *testTxn
				var requests *[]requestSummary
				txn, requests = newRecorderTxn(t, func(_ int, req *kvrpcpb.PessimisticLockRequest) (*tikvrpc.Response, error) {
					if len(req.Mutations) == 1 &&
						req.Mutations[0].Op == kvrpcpb.Op_PessimisticLock &&
						string(req.Mutations[0].Key) == string(upgradeKey) {
						return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticLockResponse{
							Errors: []*kvrpcpb.KeyError{tt.keyErr(txn.StartTS(), upgradeKey)},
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
				assertSameCause := tt.checkCause(t, txn.StartTS(), upgradeKey, firstErr)
				require.True(t, txn.Valid())

				flags, err := txn.GetMemBuffer().GetFlags(upgradeKey)
				require.NoError(t, err)
				require.True(t, flags.HasLocked())
				require.True(t, flags.HasLockedInShareMode())

				txn.recordSharedLockAbort(tt.secondAbort(txn.StartTS()))

				requestCount := len(*requests)
				laterErr := txn.LockKeys(
					context.Background(),
					kv.NewLockCtx(3, kv.LockNoWait, time.Now()),
					[]byte("later-key"),
				)
				assertSameCause(t, laterErr)
				require.Len(t, *requests, requestCount)

				callbackCalled := false
				lockFuncErr := txn.LockKeysFunc(
					context.Background(),
					kv.NewLockCtx(3, kv.LockNoWait, time.Now()),
					func() { callbackCalled = true },
					[]byte("later-func-key"),
				)
				assertSameCause(t, lockFuncErr)
				require.True(t, callbackCalled, "LockKeysFunc must run cleanup callback even on early abort return")
				require.Len(t, *requests, requestCount)
				require.True(t, txn.Valid(), "lock abort must keep direct rollback available until Commit")

				if viaCommit {
					assertSameCause(t, txn.Commit(context.Background()))
					require.False(t, txn.Valid())
					require.ErrorIs(t, txn.Rollback(), tikverr.ErrInvalidTxn)
				} else {
					require.NoError(t, txn.Rollback())
					require.False(t, txn.Valid())
				}
				require.Equal(t, uint32(stateClosed), atomic.LoadUint32((*uint32)(&txn.committer.state)))
				require.Greater(t, len(*requests), requestCount)
				rolledBack := make([][]byte, 0, 2)
				for _, request := range (*requests)[requestCount:] {
					require.Equal(t, tikvrpc.CmdPessimisticRollback, request.cmd)
					rolledBack = append(rolledBack, request.keys...)
				}
				require.ElementsMatch(t, [][]byte{primaryKey, upgradeKey}, rolledBack)
			})
		}
	}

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
		require.Equal(t, uint32(stateClosed), atomic.LoadUint32((*uint32)(&txn.committer.state)))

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

func TestUpgradeRecentBlockersHonorWaitBudget(t *testing.T) {
	txn := newTestTxn(t, 1)
	txn.SetPessimistic(true)
	c, err := newTwoPhaseCommitter(txn.KVTxn, 0)
	require.NoError(t, err)
	key := []byte("k")
	resp := &tikvrpc.Response{Resp: &kvrpcpb.PessimisticLockResponse{Errors: []*kvrpcpb.KeyError{{Locked: &kvrpcpb.LockInfo{
		Key: key, LockType: kvrpcpb.Op_SharedLock, SharedLockInfos: []*kvrpcpb.LockInfo{
			{Key: key, LockVersion: 1}, {Key: key, LockVersion: 2, DurationToLastUpdateMs: 1},
		},
	}}}}}
	for _, tc := range []struct {
		wait     int64
		expected error
	}{{kv.LockNoWait, tikverr.ErrLockAcquireFailAndNoWaitSet}, {10, tikverr.ErrLockWaitTimeout}} {
		a := actionPessimisticLock{LockCtx: kv.NewLockCtx(2, tc.wait, time.Now().Add(-time.Second)), isSharedLockUpgrade: true}
		done, err := a.handlePessimisticLockResponseNormalMode(c, nil, nil, nil, resp, nil)
		require.True(t, done)
		require.ErrorIs(t, err, tc.expected)
	}
}

type sharedPrimaryCommitStore struct {
	*recorderStore
	oracle   oracle.Oracle
	resolver *txnlock.LockResolver
}

func (s *sharedPrimaryCommitStore) GetLockResolver() *txnlock.LockResolver { return s.resolver }
func (*sharedPrimaryCommitStore) TxnLatches() *latch.LatchesScheduler      { return nil }
func (s *sharedPrimaryCommitStore) GetOracle() oracle.Oracle               { return s.oracle }
func (*sharedPrimaryCommitStore) Go(f func()) error                        { go f(); return nil }
func (*sharedPrimaryCommitStore) IsClose() bool                            { return false }

func newSharedPrimaryTestTxn(t *testing.T) (*testTxn, *sharedPrimaryCommitStore) {
	t.Helper()
	startTS := oracle.GoTimeToTS(time.Now())
	txn := newTestTxnWithOptions(t, startTS, &TxnOptions{
		StartTS:  &startTS,
		TxnScope: oracle.GlobalTxnScope,
	})
	txn.SetPessimistic(true)
	store := &sharedPrimaryCommitStore{
		recorderStore: &recorderStore{mockStore: txn.store},
		oracle:        oracles.NewLocalOracle(),
	}
	store.getTimestampWithRetry = func(*retry.Backoffer, string) (uint64, error) { return startTS + 10, nil }
	txn.KVTxn.store = store
	t.Cleanup(func() {
		store.WaitGroup().Wait()
		if txn.committer != nil {
			txn.committer.close()
		}
		store.oracle.Close()
		store.cache.Close()
	})
	return txn, store
}

func TestSharedPrimaryCommitsWithOrdinary2PC(t *testing.T) {
	tests := []struct {
		name      string
		upgrade   bool
		wantOp    kvrpcpb.Op
		wantCalls []tikvrpc.CmdType
	}{
		{
			name:      "RetainedSharedLock",
			wantOp:    kvrpcpb.Op_SharedLock,
			wantCalls: []tikvrpc.CmdType{tikvrpc.CmdPessimisticLock, tikvrpc.CmdPrewrite, tikvrpc.CmdCommit},
		},
		{
			name:      "AllUpgradedToExclusive",
			upgrade:   true,
			wantOp:    kvrpcpb.Op_Lock,
			wantCalls: []tikvrpc.CmdType{tikvrpc.CmdPessimisticLock, tikvrpc.CmdPessimisticLock, tikvrpc.CmdPrewrite, tikvrpc.CmdCommit},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			m := newSharedPrimaryMock(t)
			m.txn.SetEnable1PC(true)
			m.txn.SetEnableAsyncCommit(true)
			key := []byte("primary")
			m.onPre = func(prewrite *kvrpcpb.PrewriteRequest) (*tikvrpc.Response, error) {
				require.False(t, prewrite.UseAsyncCommit)
				require.False(t, prewrite.TryOnePc)
				require.Equal(t, key, prewrite.PrimaryLock)
				require.Len(t, prewrite.Mutations, 1)
				require.Equal(t, tt.wantOp, prewrite.Mutations[0].Op)
				require.Equal(t, key, prewrite.Mutations[0].Key)
				return &tikvrpc.Response{Resp: &kvrpcpb.PrewriteResponse{}}, nil
			}
			m.onCommit = func(commit *kvrpcpb.CommitRequest) (*tikvrpc.Response, error) {
				require.Equal(t, [][]byte{key}, commit.Keys)
				require.Equal(t, m.txn.StartTS()+10, commit.CommitVersion)
				return &tikvrpc.Response{Resp: &kvrpcpb.CommitResponse{}}, nil
			}
			require.NoError(t, m.txn.LockKeys(ctx, sharedReadCtx(m.txn.StartTS()+1), key))
			if tt.upgrade {
				upgradeCtx := xLockCtx(m.txn.StartTS()+2, kv.LockNoWait)
				upgradeCtx.AllowSharedLockUpgrade = true
				require.NoError(t, m.txn.LockKeys(ctx, upgradeCtx, key))
				flags, err := m.txn.GetMemBuffer().GetFlags(key)
				require.NoError(t, err)
				require.True(t, flags.HasLocked())
				require.False(t, flags.HasLockedInShareMode())
			}
			err := m.txn.Commit(ctx)
			m.store.WaitGroup().Wait()
			require.NoError(t, err)
			require.Equal(t, tt.wantCalls, m.recordedCalls())
			require.Equal(t, oracle.GlobalTxnScope, m.txn.GetScope())
			require.True(t, m.txn.committer.hasSharedLocks)
		})
	}
}

func rowVersionErrorCount(t *testing.T, reason string) float64 {
	t.Helper()
	var metric dto.Metric
	require.NoError(t, metrics.TiKVTxnRowVersionErrorCounter.WithLabelValues(reason).Write(&metric))
	return metric.GetCounter().GetValue()
}

func TestRowVersionRetry(t *testing.T) {
	txn := newTestTxn(t, 120)
	t.Cleanup(txn.store.cache.Close)
	var tracked uint64
	txn.SetMemoryFootprintChangeHook(func(mem uint64) { tracked = mem })
	r := new(RowVersions)
	txn.SetRowVersions(r, func(key []byte) bool { return key[0] == 'r' })
	initial := r.Savepoint()
	a, b, c := []byte("ra"), []byte("rb"), []byte("rc")
	batch := []*kvrpcpb.Mutation{{Key: []byte("index")}, {Key: a}, {Key: b}, {Key: c}}
	lockMem := txn.Mem() + 3*uint64(len(a)+lockEntryBytes)
	r.recordLockAttempt(batch[:2], false)
	r.recordLockResult(a, 0, false)
	require.Nil(t, r.locks)
	r.recordLockAttempt(batch[1:3], false)
	r.recordLockAttempt(batch[3:], true) // c was retried inside SendReq.
	r.recordLockResult(c, 0, false)
	require.Equal(t, lockMem, txn.Mem())

	for _, key := range [][]byte{a, b, c} {
		require.NoError(t, r.Observe(key, 90))
		r.recordLockResult(key, 90, true)
		require.Equal(t, !bytes.Equal(key, c), r.expectedRowVersion(key, true).SkipIfLocked)
	}
	require.False(t, r.expectedRowVersion(a, false).SkipIfLocked)
	r.FinishStatement(true, func(k []byte) bool { return bytes.Equal(k, a) })
	saved, size := r.Savepoint(), txn.Mem()
	before := rowVersionErrorCount(t, "local_mismatch")
	require.NoError(t, r.Observe(a, 90))
	require.Error(t, r.Observe(a, 110))
	require.Equal(t, before+1, rowVersionErrorCount(t, "local_mismatch"))

	// The lock for b survived statement cleanup. A different version or
	// a second dispatch with the same version must both force a recheck.
	for _, ts := range []uint64{110, 90} {
		if ts == 90 {
			r.recordLockAttempt(batch[2:3], false)
			r.recordLockResult(b, 90, true)
		}
		require.NoError(t, r.Observe(b, ts))
		r.FinishStatement(true, nil)
		require.Equal(t, &kvrpcpb.ExpectedRowVersion{CommitTs: ts}, r.expectedRowVersion(b, true))
		r.Restore(saved)
		require.Nil(t, r.expectedRowVersion(b, true))
		require.True(t, r.expectedRowVersion(a, true).SkipIfLocked)
		require.Equal(t, size, tracked)
	}
	require.NoError(t, r.Observe(b, 0))
	require.Greater(t, tracked, size)
	r.FinishStatement(false, nil)
	require.Equal(t, size, tracked)
	r.Restore(initial)
	require.Equal(t, lockMem, tracked)

	require.NoError(t, r.Observe(a, 90))
	r.FinishStatement(true, nil)
	size = tracked
	r.ReleaseSavepoints()
	require.Less(t, tracked, size)
	require.True(t, r.expectedRowVersion(a, true).SkipIfLocked)
	require.NoError(t, r.Observe(b, 110))
	r.FinishStatement(true, nil)
	require.Nil(t, r.undo)
}

func TestPipelinedRowVersions(t *testing.T) {
	t.Run("buffer first", func(t *testing.T) { testPipelinedRowVersions(t, true) })
	t.Run("versions first", func(t *testing.T) { testPipelinedRowVersions(t, false) })
}

func testPipelinedRowVersions(t *testing.T, bufferFirst bool) {
	txn := newTestTxnWithOptions(t, 120, &TxnOptions{
		PipelinedTxn: PipelinedTxnOptions{Enable: bufferFirst, FlushConcurrency: 1, ResolveLockConcurrency: 1},
	})
	t.Cleanup(txn.store.cache.Close)
	r := new(RowVersions)
	txn.SetRowVersions(r, nil)
	var tracked uint64
	txn.SetMemoryFootprintChangeHook(func(mem uint64) { tracked = mem })
	if !bufferFirst {
		require.NoError(t, txn.InitPipelinedMemDB())
	}
	defer txn.pipelinedCancel()
	defer txn.committer.close()
	buf := txn.GetMemBuffer()
	a, b := []byte("a"), []byte("b")
	// b is read ahead. Its absence must survive the first flush.
	require.NoError(t, r.Observe(a, 90))
	require.NoError(t, r.Observe(b, 0))
	require.NoError(t, buf.Set(a, []byte("first")))
	require.NoError(t, buf.Set([]byte("index"), []byte("value")))
	resume := make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	var requests []*kvrpcpb.FlushRequest
	txn.store.client.onSend = func(_ context.Context, _ string, req *tikvrpc.Request, _ time.Duration) (*tikvrpc.Response, error) {
		requests = append(requests, req.Req.(*kvrpcpb.FlushRequest))
		if len(requests) == 1 {
			<-resume
			return &tikvrpc.Response{Resp: &kvrpcpb.FlushResponse{
				RegionError: &errorpb.Error{EpochNotMatch: &errorpb.EpochNotMatch{}},
			}}, nil
		}
		return &tikvrpc.Response{Resp: &kvrpcpb.FlushResponse{}}, nil
	}
	flush := func() {
		ok, err := buf.Flush(true)
		require.NoError(t, err)
		require.True(t, ok)
	}
	flush()
	// Flush switches buffers synchronously. Hold its first response until
	// SQL has recorded a new input that the retry must not see.
	require.Error(t, r.Observe(b, 100))
	require.NoError(t, r.Observe(a, 110))
	require.NoError(t, buf.Set(a, []byte("second")))
	require.NoError(t, buf.Set(b, []byte("insert")))
	r.FinishStatement(true, nil)
	release()
	require.NoError(t, buf.FlushWait())
	require.Len(t, requests, 2)
	require.Equal(t, requests[0].Generation, requests[1].Generation)
	for _, req := range requests {
		require.Equal(t, &kvrpcpb.ExpectedRowVersion{CommitTs: 90}, req.Mutations[0].ExpectedRowVersion)
		require.Nil(t, req.Mutations[1].ExpectedRowVersion)
	}
	require.Greater(t, txn.Mem(), buf.Mem())
	require.Equal(t, txn.Mem(), tracked)
	flush()
	require.NoError(t, buf.FlushWait())
	require.Len(t, requests, 3)
	second := requests[2]
	require.Len(t, second.Mutations, 2)
	require.Equal(t, &kvrpcpb.ExpectedRowVersion{CommitTs: 110}, second.Mutations[0].ExpectedRowVersion)
	require.Equal(t, &kvrpcpb.ExpectedRowVersion{}, second.Mutations[1].ExpectedRowVersion)
	require.Empty(t, r.committed.entries)
	require.Zero(t, txn.Mem())
	require.Zero(t, tracked)

	// FlushWait must not restore inputs discarded by rollback or filtering.
	for _, commit := range []bool{false, true} {
		require.NoError(t, r.Observe(b, 0))
		require.NoError(t, buf.Delete(a))
		flush()
		r.FinishStatement(commit, func(key []byte) bool { return bytes.Equal(key, a) })
		require.NoError(t, buf.FlushWait())
		require.Zero(t, txn.Mem())
	}
}

func TestMissingLockVersion(t *testing.T) {
	txn := newTestTxn(t, 120)
	t.Cleanup(txn.store.cache.Close)
	txn.SetRowVersions(new(RowVersions), nil)
	c := &twoPhaseCommitter{txn: txn.KVTxn}
	mutations := []*kvrpcpb.Mutation{{Key: []byte("k")}}
	action := actionPessimisticLock{LockCtx: kv.NewLockCtx(120, kv.LockNoWait, time.Now())}
	action.InitReturnValues(1)
	before := rowVersionErrorCount(t, "missing_lock_version")
	batch := &batchMutations{}
	normal := &kvrpcpb.PessimisticLockResponse{Values: [][]byte{[]byte("v")}, NotFounds: []bool{false}}
	resp := &tikvrpc.Response{Resp: normal}
	for _, versions := range [][]uint64{nil, {0}} {
		normal.ValueCommitTs = versions
		_, err := action.handlePessimisticLockResponseNormalMode(c, nil, batch, mutations, resp, nil)
		require.ErrorContains(t, err, "missing row version")
	}
	// Zero is a valid version when the key was absent.
	normal.NotFounds[0], normal.Values[0] = true, nil
	_, err := action.handlePessimisticLockResponseNormalMode(c, nil, batch, mutations, resp, nil)
	require.NoError(t, err)
	require.Equal(t, before+2, rowVersionErrorCount(t, "missing_lock_version"))

	// Force Lock returns a value on conflict even without ReturnValues.
	action.ReturnValues = false
	resp.Resp = &kvrpcpb.PessimisticLockResponse{Results: []*kvrpcpb.PessimisticLockKeyResult{{
		Type: kvrpcpb.PessimisticLockKeyResultType_LockResultLockedWithConflict, LockedWithConflictTs: 150,
		Existence: true, Value: []byte("v"),
	}}}
	_, err = action.handlePessimisticLockResponseForceLockMode(c, nil, batch, mutations, resp, nil)
	require.ErrorContains(t, err, "missing row version")
	require.Equal(t, uint64(150), action.MaxLockedWithConflictTS)
	require.Empty(t, action.Values["k"].Value)
	require.Equal(t, before+3, rowVersionErrorCount(t, "missing_lock_version"))
}

func TestLockValueCommitTSOptIn(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		m := newSharedPrimaryMock(t)
		key := []byte("k")
		var tracked uint64
		var reportedUnderLock bool
		m.txn.SetMemoryFootprintChangeHook(func(mem uint64) {
			tracked = mem
			reportedUnderLock = !m.txn.mu.TryLock()
			if !reportedUnderLock {
				m.txn.mu.Unlock()
			}
		})
		if enabled {
			m.txn.SetRowVersions(new(RowVersions), nil)
		}
		m.onLock = func(_ context.Context, req *tikvrpc.Request) (*tikvrpc.Response, error) {
			lock := req.PessimisticLock()
			require.Equal(t, enabled, lock.ReturnValueCommitTs)
			require.Equal(t, m.lockCalls.Load() == 2, lock.IsSharedLockUpgrade)
			if enabled && lock.IsSharedLockUpgrade {
				require.Equal(t, &kvrpcpb.ExpectedRowVersion{CommitTs: 90}, lock.Mutations[0].ExpectedRowVersion)
			} else {
				require.Nil(t, lock.Mutations[0].ExpectedRowVersion)
			}
			res := &kvrpcpb.PessimisticLockResponse{Values: [][]byte{[]byte("v")}, NotFounds: []bool{false}}
			if enabled {
				res.ValueCommitTs = []uint64{90}
			}
			return lockResp(res), nil
		}
		shared := sharedReadCtx(m.txn.StartTS() + 1)
		upgrade := xLockCtx(m.txn.StartTS()+2, kv.LockNoWait)
		upgrade.AllowSharedLockUpgrade = true
		for _, lock := range []*kv.LockCtx{shared, upgrade} {
			lock.InitReturnValues(1)
			require.NoError(t, m.txn.LockKeys(context.Background(), lock, key))
			ts := lock.Values["k"].ValueCommitTS
			if enabled {
				require.Equal(t, uint64(90), ts)
				require.True(t, reportedUnderLock, "LockKeys must report memory before releasing txn.mu")
				require.Equal(t, m.txn.Mem(), tracked)
				require.NoError(t, m.txn.rowVersions.Observe(key, ts))
				require.Equal(t, lock == shared, m.txn.rowVersions.expectedRowVersion(key, true).SkipIfLocked)
			} else {
				require.Zero(t, ts)
				require.Equal(t, m.txn.GetMemBuffer().Mem(), m.txn.Mem())
			}
		}
	}
}
