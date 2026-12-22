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
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/txnkv/txnsnapshot"
	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/clients/router"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/caller"
)

type mockPDClient struct {
	unimplementedPDClient
}

func (c *mockPDClient) GetRegion(ctx context.Context, key []byte, opts ...opt.GetRegionOption) (*router.Region, error) {
	peer := &metapb.Peer{Id: 1, StoreId: 1}
	return &router.Region{
		Meta: &metapb.Region{
			Id:       1,
			StartKey: []byte{},
			EndKey:   []byte{},
			Peers:    []*metapb.Peer{peer},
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

	cache  *locate.RegionCache
	client fnClient
}

func (m *mockStore) GetRegionCache() *locate.RegionCache {
	return m.cache
}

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
	return nil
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
					txn.asyncPessimisticRollback(context.Background(), [][]byte{key}, 0).Wait()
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

func rowVersionErrorCount(t *testing.T, reason string) float64 {
	t.Helper()
	var metric dto.Metric
	require.NoError(t, metrics.TiKVTxnRowVersionErrorCounter.WithLabelValues(reason).Write(&metric))
	return metric.GetCounter().GetValue()
}

type testRowKeyFilter struct{ KVFilter }

func (testRowKeyFilter) IsRowKey(key []byte) bool { return key[0] == 'r' }

func TestRowVersionRetry(t *testing.T) {
	txn := newTestTxn(t, 120)
	txn.SetKVFilter(testRowKeyFilter{})
	r := new(RowVersions)
	txn.SetRowVersions(r)
	a, b, c := []byte("ra"), []byte("rb"), []byte("rc")
	batch := []*kvrpcpb.Mutation{{Key: []byte("index")}, {Key: a}, {Key: c}, {Key: b}}
	base := txn.Mem()
	r.recordLockAttempt(batch[:1])
	require.Nil(t, r.locks)
	require.Equal(t, base, txn.Mem())
	r.recordLockAttempt(batch)
	require.Len(t, r.locks, 3)
	require.Equal(t, base+3*uint64(len(a)+lockEntryBytes), txn.Mem())

	// Only a has a confirmed lock that matches the SQL input.
	require.NoError(t, r.Observe(a, 90))
	require.NoError(t, r.Observe(c, 90))
	r.recordLockedVersion(a, 90)
	r.recordLockedVersion(c, 110)
	require.True(t, r.expectedRowVersion(a, true).SkipIfLocked)
	require.False(t, r.expectedRowVersion(a, false).SkipIfLocked)
	require.False(t, r.expectedRowVersion(c, true).SkipIfLocked)
	r.FinishStatement(true, nil)
	saved := r.Savepoint()
	// Relocation resends b. Rolling back SQL inputs must not erase its RPC history.
	for _, ts := range []uint64{90, 0} {
		before := txn.Mem()
		r.recordLockAttempt(batch[3:])
		r.recordLockedVersion(b, ts)
		require.Equal(t, before, txn.Mem())
		require.NoError(t, r.Observe(b, ts))
		require.Equal(t, &kvrpcpb.ExpectedRowVersion{CommitTs: ts}, r.expectedRowVersion(b, true))
		require.True(t, r.expectedRowVersion(a, true).SkipIfLocked)
		r.Restore(saved)
		require.Nil(t, r.expectedRowVersion(b, true))
	}
}

func TestRowVersionMemory(t *testing.T) {
	txn := newTestTxn(t, 120)
	var tracked uint64
	txn.SetMemoryFootprintChangeHook(func(mem uint64) { tracked = mem })
	r := new(RowVersions)
	txn.SetRowVersions(r)
	a, b := []byte("a"), []byte("b")
	base := txn.Mem()
	require.NoError(t, r.Observe(a, 90))
	one := txn.Mem()
	require.Greater(t, one, base)
	require.Equal(t, one, tracked)
	r.FinishStatement(true, nil)
	saved := r.Savepoint()
	before := rowVersionErrorCount(t, "local_mismatch")
	require.NoError(t, r.Observe(a, 90))
	require.Equal(t, one, txn.Mem())
	require.Equal(t, before, rowVersionErrorCount(t, "local_mismatch"))
	require.Error(t, r.Observe(a, 110))
	require.Equal(t, before+1, rowVersionErrorCount(t, "local_mismatch"))

	require.NoError(t, r.Observe(b, 0))
	r.FinishStatement(false, nil)
	require.Equal(t, one, tracked)
	require.NoError(t, r.Observe(b, 0))
	r.FinishStatement(true, func([]byte) bool { return false })
	require.Equal(t, one, tracked)
	require.NoError(t, r.Observe(b, 0))
	r.FinishStatement(true, nil)
	require.Greater(t, tracked, one)
	r.Restore(saved)
	require.Equal(t, one, tracked)
	r.Restore(nil)
	require.Equal(t, base, tracked)
}

func TestPipelinedRowVersions(t *testing.T) {
	txn := newTestTxnWithOptions(t, 120, &TxnOptions{
		PipelinedTxn: PipelinedTxnOptions{Enable: true, FlushConcurrency: 1, ResolveLockConcurrency: 1},
	})
	defer txn.pipelinedCancel()
	defer txn.committer.close()
	r := new(RowVersions)
	txn.SetRowVersions(r)
	var tracked uint64
	txn.SetMemoryFootprintChangeHook(func(mem uint64) { tracked = mem })
	buf := txn.GetMemBuffer()
	a, b := []byte("a"), []byte("b")
	// b is read ahead. Its absence must survive the first flush.
	require.NoError(t, r.Observe(a, 90))
	require.NoError(t, r.Observe(b, 0))
	require.NoError(t, buf.Set(a, []byte("first")))
	firstSent, resume := make(chan struct{}), make(chan struct{})
	var requests []*kvrpcpb.FlushRequest
	txn.store.client.onSend = func(_ context.Context, _ string, req *tikvrpc.Request, _ time.Duration) (*tikvrpc.Response, error) {
		requests = append(requests, req.Req.(*kvrpcpb.FlushRequest))
		if len(requests) == 1 {
			close(firstSent)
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
	select {
	case <-firstSent:
	case <-time.After(5 * time.Second):
		t.Fatal("first flush was not sent")
	}
	// The next generation records another input while the first RPC is
	// pending. Its version must not be used by the retry.
	require.NoError(t, r.Observe(a, 110))
	require.NoError(t, buf.Set(a, []byte("second")))
	require.NoError(t, buf.Set(b, []byte("insert")))
	close(resume)
	require.NoError(t, buf.FlushWait())
	require.Len(t, requests, 2)
	require.Equal(t, requests[0].Generation, requests[1].Generation)
	for _, req := range requests {
		require.Equal(t, &kvrpcpb.ExpectedRowVersion{CommitTs: 90}, req.Mutations[0].ExpectedRowVersion)
	}
	require.Greater(t, txn.Mem(), buf.Mem())
	require.Equal(t, txn.Mem(), tracked)
	r.FinishStatement(true, nil)
	flush()
	require.NoError(t, buf.FlushWait())
	require.Len(t, requests, 3)
	second := requests[2]
	require.Len(t, second.Mutations, 2)
	require.Equal(t, &kvrpcpb.ExpectedRowVersion{CommitTs: 110}, second.Mutations[0].ExpectedRowVersion)
	require.Equal(t, &kvrpcpb.ExpectedRowVersion{}, second.Mutations[1].ExpectedRowVersion)
	require.Empty(t, r.Savepoint())
	require.Zero(t, txn.Mem())
	require.Zero(t, tracked)
}

func TestMissingLockVersion(t *testing.T) {
	txn := newTestTxn(t, 120)
	txn.SetRowVersions(new(RowVersions))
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
		Type: kvrpcpb.PessimisticLockKeyResultType_LockResultLockedWithConflict, Existence: true, Value: []byte("v"),
	}}}
	_, err = action.handlePessimisticLockResponseForceLockMode(c, nil, batch, mutations, resp, nil)
	require.ErrorContains(t, err, "missing row version")
	require.Equal(t, before+3, rowVersionErrorCount(t, "missing_lock_version"))
}

func TestLockValueCommitTSOptIn(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		txn := newTestTxn(t, 120)
		txn.SetPessimistic(true)
		if enabled {
			txn.SetRowVersions(new(RowVersions))
		}
		var tracked uint64
		txn.SetMemoryFootprintChangeHook(func(mem uint64) { tracked = mem })
		txn.store.client.onSend = func(_ context.Context, _ string, req *tikvrpc.Request, _ time.Duration) (*tikvrpc.Response, error) {
			lock := req.PessimisticLock()
			require.Equal(t, enabled, lock.ReturnValueCommitTs)
			require.Nil(t, lock.Mutations[0].ExpectedRowVersion)
			res := &kvrpcpb.PessimisticLockResponse{Values: [][]byte{[]byte("v")}, NotFounds: []bool{false}}
			if lock.ReturnValueCommitTs {
				res.ValueCommitTs = []uint64{90}
			}
			return &tikvrpc.Response{Resp: res}, nil
		}
		lockCtx := kv.NewLockCtx(120, kv.LockNoWait, time.Now())
		lockCtx.InitReturnValues(1)
		require.NoError(t, txn.LockKeys(context.Background(), lockCtx, []byte("k")))
		t.Cleanup(txn.committer.close)
		if enabled {
			require.Equal(t, txn.Mem(), tracked)
			require.Equal(t, uint64(90), lockCtx.Values["k"].ValueCommitTS)
			require.Greater(t, tracked, txn.GetMemBuffer().Mem())
		} else {
			require.Equal(t, uint64(0), lockCtx.Values["k"].ValueCommitTS)
			require.Equal(t, txn.Mem(), txn.GetMemBuffer().Mem())
		}
	}
}
