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

// NOTE: The code in this file is based on code from the
// TiDB project, licensed under the Apache License v 2.0
//
// https://github.com/pingcap/tidb/tree/cc5e161ac06827589c4966674597c137cc9e809c/store/tikv/tests/snapshot_test.go
//

// Copyright 2016 PingCAP, Inc.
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
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/errorpb"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/config"
	"github.com/tikv/client-go/v2/config/retry"
	"github.com/tikv/client-go/v2/internal/locate"
	"github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/oracle"
	"github.com/tikv/client-go/v2/tikvrpc"
)

type cleanupTestStore struct {
	*recorderStore
	ctx context.Context
}

func (s *cleanupTestStore) Ctx() context.Context { return s.ctx }
func (s *cleanupTestStore) IsClose() bool        { return false }

// TestCommitterCleanupIgnoresKillSignal covers cleanup retries after a failed commit,
// including preservation of the existing store-context cancellation boundary.
func TestCommitterCleanupIgnoresKillSignal(t *testing.T) {
	for _, mode := range []struct {
		name        string
		pessimistic bool
		onePC       bool
		asyncCommit bool
	}{
		{name: "optimistic 2PC"},
		{name: "pessimistic 2PC", pessimistic: true},
		{name: "async commit", asyncCommit: true},
		{name: "pessimistic 1PC", pessimistic: true, onePC: true},
	} {
		for _, useHandler := range []bool{false, true} {
			for _, cancelStore := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/handler=%t/cancelStore=%t", mode.name, useHandler, cancelStore), func(t *testing.T) {
					txn := newTestTxn(t, 1)
					storeCtx, cancel := context.WithCancel(context.Background())
					defer cancel()
					store := &cleanupTestStore{recorderStore: &recorderStore{mockStore: txn.store}, ctx: storeCtx}
					txn.KVTxn.store = store
					txn.SetPessimistic(mode.pessimistic)
					defer store.WaitGroup().Wait()

					killed := uint32(1)
					vars := kv.NewVariables(&killed)
					if useHandler {
						killed = 0
						vars.KillSignalHandler = testKillSignalHandler(func() error { return fmt.Errorf("query interrupted") })
					}
					txn.SetVars(vars)

					key := []byte("key")
					require.NoError(t, txn.Set(key, []byte("value")))
					committer, err := newTwoPhaseCommitter(txn.KVTxn, 0)
					require.NoError(t, err)
					require.NoError(t, committer.initKeysAndMutations(context.Background()))
					committer.forUpdateTS = 2
					committer.setOnePC(mode.onePC)
					committer.setAsyncCommit(mode.asyncCommit)
					txn.committer = committer

					rollbackRequests := 0
					txn.store.client.onSend = func(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
						assert.NoError(t, ctx.Err(), "cleanup must not inherit request cancellation")
						assert.Equal(t, txn.StartTS(), ctx.Value(retry.TxnStartKey))
						rollbackRequests++
						var regionErr *errorpb.Error
						if rollbackRequests == 1 {
							regionErr = &errorpb.Error{NotLeader: &errorpb.NotLeader{RegionId: 1}}
							if cancelStore {
								cancel()
							}
						}
						if mode.onePC {
							assert.Equal(t, tikvrpc.CmdPessimisticRollback, req.Type)
							assert.Equal(t, txn.StartTS(), req.PessimisticRollback().StartVersion)
							assert.Equal(t, uint64(2), req.PessimisticRollback().ForUpdateTs)
							assert.Equal(t, [][]byte{key}, req.PessimisticRollback().Keys)
							return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticRollbackResponse{RegionError: regionErr}}, nil
						}
						assert.Equal(t, tikvrpc.CmdBatchRollback, req.Type)
						assert.Equal(t, txn.StartTS(), req.BatchRollback().StartVersion)
						assert.Equal(t, [][]byte{key}, req.BatchRollback().Keys)
						return &tikvrpc.Response{Resp: &kvrpcpb.BatchRollbackResponse{RegionError: regionErr}}, nil
					}

					// Commit-failure cleanup already uses the store context. Keep that
					// behavior even when the original request has been canceled.
					ctx, cancelRequest := context.WithCancel(context.WithValue(context.Background(), retry.TxnStartKey, txn.StartTS()))
					cancelRequest()
					committer.cleanup(ctx)
					committer.cleanWg.Wait()
					if cancelStore {
						require.Equal(t, 1, rollbackRequests, "store cancellation must still stop cleanup retries")
					} else {
						require.Equal(t, 2, rollbackRequests, "the kill signal must not stop cleanup retries")
					}
					require.Error(t, retry.NewBackofferWithVars(context.Background(), 1, vars).CheckKilled(), "the transaction's kill state must remain intact")
				})
			}
		}
	}
}

func TestMinCommitTsManager(t *testing.T) {
	t.Run(
		"Initial state", func(t *testing.T) {
			manager := newMinCommitTsManager()
			assert.Equal(t, uint64(0), manager.get(), "Initial value should be 0")
			assert.Equal(
				t,
				ttlAccess,
				manager.getRequiredWriteAccess(),
				"Initial write access should be ttlAccess",
			)
		},
	)

	t.Run(
		"TTL updates", func(t *testing.T) {
			manager := newMinCommitTsManager()

			manager.tryUpdate(10, ttlAccess)
			assert.Equal(t, uint64(10), manager.get(), "Value should be 10")

			manager.tryUpdate(5, ttlAccess)
			assert.Equal(t, uint64(10), manager.get(), "Value should remain 10")
		},
	)

	t.Run(
		"Elevate write access", func(t *testing.T) {
			manager := newMinCommitTsManager()
			manager.tryUpdate(10, ttlAccess)

			currentValue := manager.elevateWriteAccess(twoPCAccess)
			assert.Equal(t, uint64(10), currentValue, "Current value should be 10")
			assert.Equal(
				t,
				twoPCAccess,
				manager.getRequiredWriteAccess(),
				"Required write access should be twoPCAccess",
			)
		},
	)

	t.Run(
		"Updates after elevation", func(t *testing.T) {
			manager := newMinCommitTsManager()
			manager.tryUpdate(10, ttlAccess)
			manager.elevateWriteAccess(twoPCAccess)

			manager.tryUpdate(20, ttlAccess)
			assert.Equal(t, uint64(10), manager.get(), "Value should remain 10")

			manager.tryUpdate(30, twoPCAccess)
			assert.Equal(t, uint64(30), manager.get(), "Value should be 30")
		},
	)

	t.Run(
		"Concurrent updates", func(t *testing.T) {
			manager := newMinCommitTsManager()
			done := make(chan bool)

			go func() {
				for i := 0; i < 1000; i++ {
					manager.tryUpdate(uint64(i), ttlAccess)
				}
				done <- true
			}()

			go func() {
				for i := 0; i < 1000; i++ {
					manager.tryUpdate(uint64(1000+i), ttlAccess)
				}
				done <- true
			}()

			<-done
			<-done

			assert.Equal(t, manager.get(), uint64(1999))
		},
	)
}

func TestMutationsHasDataInRange(t *testing.T) {
	assert := assert.New(t)

	iToKey := func(i int) []byte {
		if i < 0 {
			return nil
		}
		return []byte(fmt.Sprintf("%04d", i))
	}

	muts := NewPlainMutations(10)
	for i := 10; i < 20; i += 2 {
		key := iToKey(i)
		var op kvrpcpb.Op
		if i%4 == 2 {
			op = kvrpcpb.Op_CheckNotExists
		} else {
			op = kvrpcpb.Op_Put
		}
		muts.Push(op, key, key, false, false, false, false)
	}

	type Case struct {
		start        int
		end          int
		expectd      bool
		firstKey     int
		firstDataKey int
	}
	cases := []Case{
		{-1, -1, true, 10, 12},
		{-1, 5, false, -1, -1},
		{0, 10, false, -1, -1},
		{0, 11, true, 10, -1},
		{0, 30, true, 10, 12},
		{0, -1, true, 10, 12},
		{10, 20, true, 10, 12},
		{15, 16, false, -1, -1},
		{15, 17, true, 16, 16},
		{15, -1, true, 16, 16},
		{20, 30, false, -1, -1},
		{21, 30, false, -1, -1},
		{21, -1, false, -1, -1},
	}

	for _, c := range cases {
		firstKey, firstDataKey, got := MutationsHasDataInRange(&muts, iToKey(c.start), iToKey(c.end))
		assert.Equal(c.expectd, got)
		if got {
			assert.Equal(iToKey(c.firstKey), firstKey)
			assert.Equal(iToKey(c.firstDataKey), firstDataKey)
		}
	}
}

type tsoTestStore struct {
	kvstore
	tsoCalls atomic.Int32
	nowTS    func() uint64
}

func (s *tsoTestStore) GetTimestampWithRetry(_ *retry.Backoffer, _ string) (uint64, error) {
	s.tsoCalls.Add(1)
	return s.nowTS(), nil
}

func (s *tsoTestStore) SendReq(_ *retry.Backoffer, _ *tikvrpc.Request, _ locate.RegionVerID, _ time.Duration) (*tikvrpc.Response, error) {
	return &tikvrpc.Response{Resp: &kvrpcpb.TxnHeartBeatResponse{LockTtl: 100}}, nil
}

func TestTTLManagerKeepAliveAfterLockCtxReset(t *testing.T) {
	origManagedTTL := atomic.SwapUint64(&ManagedLockTTL, 20)
	t.Cleanup(func() {
		atomic.StoreUint64(&ManagedLockTTL, origManagedTTL)
	})

	t.Run("kill delivery uses original Killed pointer after LockCtx.Reset", func(t *testing.T) {
		now := time.Now().UnixMilli()
		txn := newTestTxn(t, oracle.ComposeTS(now, 0))
		store := &tsoTestStore{
			kvstore: txn.KVTxn.store,
			nowTS:   func() uint64 { return oracle.ComposeTS(now, 1) },
		}
		txn.KVTxn.store = store
		txn.SetPessimistic(true)
		require.NoError(t, txn.Set([]byte("k1"), []byte("v1")))
		committer, err := newTwoPhaseCommitter(txn.KVTxn, 0)
		require.NoError(t, err)
		require.NoError(t, committer.initKeysAndMutations(context.Background()))

		var origKilled, origLockExpired, newKilled, newLockExpired uint32
		lockCtx := kv.NewLockCtx(10, 100, time.Now())
		lockCtx.Killed = &origKilled
		lockCtx.LockExpired = &origLockExpired

		var tm ttlManager
		tm.run(committer, lockCtx, false)
		t.Cleanup(tm.close)

		// Reset and rebind LockCtx to a new killed flag already set to 1.
		// keepAlive must not race on LockCtx and must not be stopped by newKilled.
		atomic.StoreUint32(&newKilled, 1)
		lockCtx.Reset(20, 200, time.Now())
		lockCtx.Killed = &newKilled
		lockCtx.LockExpired = &newLockExpired

		// Verify keepAlive still ticks despite newKilled == 1.
		require.Eventually(t, func() bool {
			return store.tsoCalls.Load() >= 2
		}, 2*time.Second, 5*time.Millisecond)

		// Signaling origKilled stops keepAlive.
		atomic.StoreUint32(&origKilled, 1)
		time.Sleep(40 * time.Millisecond)
		callsAfterKill := store.tsoCalls.Load()
		time.Sleep(40 * time.Millisecond)
		require.Equal(t, callsAfterKill, store.tsoCalls.Load())
		require.Zero(t, atomic.LoadUint32(&origLockExpired))
		require.Zero(t, atomic.LoadUint32(&newLockExpired))
	})

	t.Run("pessimistic lock expiry updates original LockExpired pointer after LockCtx.Reset", func(t *testing.T) {
		origCfg := config.GetGlobalConfig()
		newCfg := *origCfg
		newCfg.MaxTxnTTL = 1
		config.StoreGlobalConfig(&newCfg)
		t.Cleanup(func() {
			config.StoreGlobalConfig(origCfg)
		})

		// Use an old startTS so uptime > MaxTxnTTL on the first keepAlive tick.
		txn := newTestTxn(t, oracle.ComposeTS(1, 0))
		store := &tsoTestStore{
			kvstore: txn.KVTxn.store,
			nowTS:   func() uint64 { return oracle.ComposeTS(1000, 0) },
		}
		txn.KVTxn.store = store
		txn.SetPessimistic(true)
		require.NoError(t, txn.Set([]byte("k1"), []byte("v1")))
		committer, err := newTwoPhaseCommitter(txn.KVTxn, 0)
		require.NoError(t, err)
		require.NoError(t, committer.initKeysAndMutations(context.Background()))

		var origKilled, origLockExpired, newKilled, newLockExpired uint32
		lockCtx := kv.NewLockCtx(10, 100, time.Now())
		lockCtx.Killed = &origKilled
		lockCtx.LockExpired = &origLockExpired

		var tm ttlManager
		tm.run(committer, lockCtx, false)
		t.Cleanup(tm.close)

		// Reset and rebind LockCtx immediately after run().
		lockCtx.Reset(20, 200, time.Now())
		lockCtx.Killed = &newKilled
		lockCtx.LockExpired = &newLockExpired

		require.Eventually(t, func() bool {
			return atomic.LoadUint32(&origLockExpired) == 1
		}, 2*time.Second, 5*time.Millisecond)
		require.Zero(t, atomic.LoadUint32(&newLockExpired))
	})
}
