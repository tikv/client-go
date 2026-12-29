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

package tikv_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/errorpb"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/stretchr/testify/suite"
	tikverr "github.com/tikv/client-go/v2/error"
	"github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/oracle"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/tikvrpc/interceptor"
	"github.com/tikv/client-go/v2/txnkv/transaction"
	"github.com/tikv/client-go/v2/txnkv/txnlock"
	"github.com/tikv/client-go/v2/util/codec"
)

func TestSharedLock(t *testing.T) {
	if !*withTiKV {
		t.Skip("skipping TestSharedLock because with-tikv is not enabled")
		return
	}
	suite.Run(t, new(testSharedLockSuite))
}

type testSharedLockSuite struct {
	suite.Suite
	store tikv.StoreProbe
}

func (s *testSharedLockSuite) SetupSuite() {
	atomic.StoreUint64(&transaction.ManagedLockTTL, 3000) // 3s
	atomic.StoreUint64(&transaction.CommitMaxBackoff, 1000)
	s.Nil(failpoint.Enable("tikvclient/injectLiveness", `return("reachable")`))
}

func (s *testSharedLockSuite) TearDownSuite() {
	s.Nil(failpoint.Disable("tikvclient/injectLiveness"))
	atomic.StoreUint64(&transaction.ManagedLockTTL, 20000)
	atomic.StoreUint64(&transaction.CommitMaxBackoff, 40000)
}

const sharedLockTestPrefix = "~shared_lock"

func (s *testSharedLockSuite) SetupTest() {
	// This suite only owns keys produced by s.key. Other clients may be using
	// the same cluster to inspect transaction outcomes and lock diagnostics.
	prefix := []byte(sharedLockTestPrefix + "_")
	s.store = tikv.StoreProbe{KVStore: newTiKVStore(s.T(), codec.EncodeBytes(nil, prefix), codec.EncodeBytes(nil, kv.PrefixNextKey(prefix)))}
}

func (s *testSharedLockSuite) TearDownTest() {
	s.store.Close()
}

func (s *testSharedLockSuite) key(name string) []byte {
	return encodeKey(sharedLockTestPrefix, name)
}

func (s *testSharedLockSuite) begin() transaction.TxnProbe {
	txn, err := s.store.Begin()
	s.Require().Nil(err)
	txn.SetPessimistic(true)
	return txn
}

func (s *testSharedLockSuite) getTS() uint64 {
	ts, err := s.store.GetOracle().GetTimestamp(context.Background(), &oracle.Option{})
	s.Nil(err)
	return ts
}

func (s *testSharedLockSuite) scanLocks(key []byte, maxTS uint64) []*txnlock.Lock {
	locks, err := s.store.ScanLocks(context.Background(), key, append(key, 0), maxTS)
	s.Nil(err)
	if len(locks) == 0 {
		return nil
	}
	return locks
}

func (s *testSharedLockSuite) rollbackPessimisticKey(startTS, forUpdateTS uint64, key []byte) {
	bo := tikv.NewBackofferWithVars(context.Background(), getMaxBackoff, nil)
	req := tikvrpc.NewRequest(tikvrpc.CmdPessimisticRollback, &kvrpcpb.PessimisticRollbackRequest{
		StartVersion: startTS,
		ForUpdateTs:  forUpdateTS,
		Keys:         [][]byte{key},
	})
	loc, err := s.store.GetRegionCache().LocateKey(bo, key)
	s.Require().NoError(err)
	resp, err := s.store.SendReq(bo, req, loc.Region, tikv.ReadTimeoutShort)
	s.Require().NoError(err)
	regionErr, err := resp.GetRegionError()
	s.Require().NoError(err)
	s.Require().Nil(regionErr)
	s.Require().NotNil(resp.Resp)
	rollbackResp, ok := resp.Resp.(*kvrpcpb.PessimisticRollbackResponse)
	s.Require().True(ok)
	s.Empty(rollbackResp.GetErrors())
}

func (s *testSharedLockSuite) TestSharedLockBlockExclusiveLock() {
	for _, commit := range []bool{true, false} {
		txn1 := s.begin()
		txn2 := s.begin()
		txn3 := s.begin()

		pk1 := s.key("TestSharedLockBlockExclusiveLock_pk1")
		pk2 := s.key("TestSharedLockBlockExclusiveLock_pk2")
		pk3 := s.key("TestSharedLockBlockExclusiveLock_pk3")
		key := s.key("TestSharedLockBlockExclusiveLock_shared_key")

		s.Nil(txn1.LockKeys(context.Background(), kv.NewLockCtx(s.getTS(), 1000, time.Now()), pk1))
		s.Equal(txn1.GetCommitter().GetPrimaryKey(), pk1)
		lockctx1 := kv.NewLockCtx(s.getTS(), 1000, time.Now())
		lockctx1.InShareMode = true
		s.Nil(txn1.LockKeys(context.Background(), lockctx1, key))

		s.Nil(txn2.LockKeys(context.Background(), kv.NewLockCtx(s.getTS(), 1000, time.Now()), pk2))
		s.Equal(txn2.GetCommitter().GetPrimaryKey(), pk2)
		lockctx2 := kv.NewLockCtx(s.getTS(), 1000, time.Now())
		lockctx2.InShareMode = true
		s.Nil(txn2.LockKeys(context.Background(), lockctx2, key))

		flags, err := txn2.GetMemBuffer().GetFlags(key)
		s.Nil(err)
		s.True(flags.HasLockedInShareMode())

		s.Nil(txn3.LockKeys(context.Background(), kv.NewLockCtx(s.getTS(), 1000, time.Now()), pk3))
		s.Equal(txn3.GetCommitter().GetPrimaryKey(), pk3)
		lockDone := make(chan time.Time)
		go func() {
			s.NotNil(txn3.LockKeys(context.Background(), kv.NewLockCtx(s.getTS(), 1000, time.Now()), key)) // should block and return conflict
			lockDone <- time.Now()
		}()

		time.Sleep(500 * time.Millisecond)
		beforeRelease := time.Now()

		if commit {
			s.Nil(txn1.Commit(context.Background()))
			s.Nil(txn2.Commit(context.Background()))
		} else {
			s.Nil(txn1.Rollback())
			s.Nil(txn2.Rollback())
		}

		afterRelease := <-lockDone
		s.True(afterRelease.After(beforeRelease), "txn3(exclusive lock) should block until txn1(shared lock) and txn2(shared lock) commit")
		s.Nil(txn3.Rollback())
	}
}

func (s *testSharedLockSuite) TestExclusiveLockBlockSharedLock() {
	for _, commit := range []bool{true, false} {
		txn1 := s.begin()
		txn2 := s.begin()
		txn3 := s.begin()

		pk1 := s.key("TestExclusiveLockBlockSharedLock_pk1")
		pk2 := s.key("TestExclusiveLockBlockSharedLock_pk2")
		pk3 := s.key("TestExclusiveLockBlockSharedLock_pk3")
		key := s.key("TestExclusiveLockBlockSharedLock_shared_key")

		s.Nil(txn1.LockKeys(context.Background(), kv.NewLockCtx(s.getTS(), 1000, time.Now()), pk1))
		s.Equal(txn1.GetCommitter().GetPrimaryKey(), pk1)
		s.Nil(txn1.LockKeys(context.Background(), kv.NewLockCtx(s.getTS(), 1000, time.Now()), key))

		s.Nil(txn2.LockKeys(context.Background(), kv.NewLockCtx(s.getTS(), 1000, time.Now()), pk2))
		s.Equal(txn2.GetCommitter().GetPrimaryKey(), pk2)
		s.Nil(txn3.LockKeys(context.Background(), kv.NewLockCtx(s.getTS(), 1000, time.Now()), pk3))
		s.Equal(txn3.GetCommitter().GetPrimaryKey(), pk3)

		txn2LockDone := make(chan time.Time)
		go func() {
			lockctx := kv.NewLockCtx(s.getTS(), 1000, time.Now())
			lockctx.InShareMode = true
			s.NotNil(txn2.LockKeys(context.Background(), lockctx, key)) // should block and return conflict
			txn2LockDone <- time.Now()
		}()
		txn3LockDone := make(chan time.Time)
		go func() {
			lockctx := kv.NewLockCtx(s.getTS(), 1000, time.Now())
			lockctx.InShareMode = true
			s.NotNil(txn3.LockKeys(context.Background(), lockctx, key)) // should block and return conflict
			txn3LockDone <- time.Now()
		}()

		time.Sleep(500 * time.Millisecond)
		beforeRelease := time.Now()

		if commit {
			s.Nil(txn1.Commit(context.Background()))
		} else {
			s.Nil(txn1.Rollback())
		}

		txn2Locked := <-txn2LockDone
		txn3Locked := <-txn3LockDone
		s.True(txn2Locked.After(beforeRelease), "txn2(shared lock) should block until txn1(exclusive lock) commit/rollback")
		s.True(txn3Locked.After(beforeRelease), "txn3(shared lock) should block until txn1(exclusive lock) commit/rollback")
		s.Nil(txn2.Rollback())
		s.Nil(txn3.Rollback())
	}
}

func (s *testSharedLockSuite) TestResolveSharedLock() {
	txn1 := s.begin()

	pk := s.key("TestResolveSharedLock_pk")
	key := s.key("TestResolveSharedLock_shared_key")
	_, err := s.store.SplitRegions(context.Background(), [][]byte{pk, key}, false, nil)
	s.Nil(err)

	s.Nil(txn1.LockKeys(context.Background(), kv.NewLockCtx(s.getTS(), 1000, time.Now()), pk))
	s.Equal(pk, txn1.GetCommitter().GetPrimaryKey())
	lockCtx := kv.NewLockCtx(s.getTS(), 1000, time.Now())
	lockCtx.InShareMode = true
	s.Nil(txn1.LockKeys(context.Background(), lockCtx, key))

	s.Nil(failpoint.Enable("tikvclient/beforeCommitSecondaries", `return("skip")`))
	txn1.SetSessionID(1)
	s.Nil(txn1.Commit(context.Background()))

	locks := s.scanLocks(key, s.getTS())
	s.Len(locks, 1)
	lock := locks[0]
	s.Equal(key, lock.Key)
	s.Equal(pk, lock.Primary)

	s.Equal(txn1.StartTS(), lock.TxnID)
	s.Equal(lock.LockType, kvrpcpb.Op_Lock)

	txn2 := s.begin()
	s.Nil(txn2.LockKeys(context.Background(), kv.NewLockCtx(s.getTS(), 1000, time.Now()), pk))
	s.Equal(pk, txn2.GetCommitter().GetPrimaryKey())
	s.Nil(txn2.LockKeys(context.Background(), kv.NewLockCtx(s.getTS(), 1000, time.Now()), key))

	locks = s.scanLocks(key, s.getTS())
	s.Len(locks, 1)
	lock = locks[0]
	s.NotNil(lock)
	s.Equal(key, lock.Key)
	s.Equal(pk, lock.Primary)
	s.Equal(txn2.StartTS(), lock.TxnID)
	s.Equal(lock.LockType, kvrpcpb.Op_PessimisticLock)

	s.Nil(txn2.Rollback())
	s.Len(s.scanLocks(key, s.getTS()), 0)
	s.Nil(failpoint.Disable("tikvclient/beforeCommitSecondaries"))
}

func (s *testSharedLockSuite) TestScanSharedLock() {
	pk1 := s.key("TestScanSharedLock_pk_1")
	pk2 := s.key("TestScanSharedLock_pk_2")
	pk3 := s.key("TestScanSharedLock_pk_3")
	sharedKey := s.key("TestScanSharedLock_shared_key")
	txn1 := s.begin()
	txn2 := s.begin()
	txn3 := s.begin()

	pks := [][]byte{pk1, pk2, pk3}
	txns := []transaction.TxnProbe{txn1, txn2, txn3}

	for i, txn := range txns {
		s.Nil(txn.LockKeys(context.Background(), kv.NewLockCtx(s.getTS(), 1000, time.Now()), pks[i]))
		s.Equal(pks[i], txn.GetCommitter().GetPrimaryKey())
		lockCtx := kv.NewLockCtx(s.getTS(), 1000, time.Now())
		lockCtx.InShareMode = true
		s.Nil(txn.LockKeys(context.Background(), lockCtx, sharedKey))
	}

	maxTS2LockNum := map[uint64]int{
		txn1.StartTS() - 1: 0,
		txn1.StartTS():     1,
		txn2.StartTS():     2,
		txn3.StartTS():     3,
	}
	for maxTS, lockNum := range maxTS2LockNum {
		locks := s.scanLocks(sharedKey, maxTS)
		s.Equal(len(locks), lockNum, fmt.Sprintf("when maxTS=%d, expect %d locks", maxTS, lockNum))
		for _, lock := range locks {
			s.Equal(sharedKey, lock.Key)
			s.LessOrEqual(lock.TxnID, maxTS)
		}
	}

	for _, txn := range txns {
		s.Nil(txn.Rollback())
	}
	locks, err := s.store.ScanLocks(context.Background(), sharedKey, append(sharedKey, 0), txn3.StartTS())
	s.Nil(err)
	s.Equal(len(locks), 0, "no locks after rollback")
}

func (s *testSharedLockSuite) TestGCSharedLock() {
	originManagedLockTTL := atomic.LoadUint64(&transaction.ManagedLockTTL)
	atomic.StoreUint64(&transaction.ManagedLockTTL, 1000) // 1000ms, increased for test stability in busy environments
	defer atomic.StoreUint64(&transaction.ManagedLockTTL, originManagedLockTTL)

	txn1 := s.begin()
	txn2 := s.begin()
	txn3 := s.begin()
	pk1 := s.key("TestGCSharedLock_pk1")
	pk2 := s.key("TestGCSharedLock_pk2")
	pk3 := s.key("TestGCSharedLock_pk3")
	sharedKey := s.key("TestGCSharedLock_shared_key")

	pks := [][]byte{pk1, pk2, pk3}
	txns := []transaction.TxnProbe{txn1, txn2, txn3}

	for i, txn := range txns {
		s.Nil(txn.LockKeys(context.Background(), kv.NewLockCtx(s.getTS(), 1000, time.Now()), pks[i]))
		s.Equal(pks[i], txn.GetCommitter().GetPrimaryKey())
		lockCtx := kv.NewLockCtx(s.getTS(), 1000, time.Now())
		lockCtx.InShareMode = true
		s.Nil(txn.LockKeys(context.Background(), lockCtx, sharedKey))
	}
	// keep heartbeat for txn3 only
	txn1.GetCommitter().CloseTTLManager()
	txn2.GetCommitter().CloseTTLManager()

	// Verify txn3's TTL manager is still running
	s.True(txn3.GetCommitter().IsTTLRunning(), "txn3's TTL manager should be running")

	var locks []*txnlock.Lock
	s.Eventually(func() bool {
		locks = s.scanLocks(sharedKey, s.getTS())
		return len(locks) == 3
	}, 5*time.Second, 100*time.Millisecond, "expect 3 locks after pipelined locks being applied")

	s.Len(locks, 3)
	for _, lock := range locks {
		s.Equal(sharedKey, lock.Key)
		s.Equal(lock.LockType, kvrpcpb.Op_PessimisticLock)
	}

	// wait managed lock ttl to expire for txn1 and txn2
	time.Sleep(time.Duration(atomic.LoadUint64(&transaction.ManagedLockTTL))*time.Millisecond + 200*time.Millisecond)

	// Verify txn3's TTL manager is still running after the sleep
	s.True(txn3.GetCommitter().IsTTLRunning(), "txn3's TTL manager should still be running after sleep")

	lr := s.store.NewLockResolver()
	bo := tikv.NewGcResolveLockMaxBackoffer(context.Background())
	ttl, err := lr.ResolveLocks(bo, 0, locks)
	s.Nil(err)
	s.Zero(ttl)

	locks = s.scanLocks(sharedKey, s.getTS())
	s.Len(locks, 1, "expected 1 lock (txn3's) to remain, but got %d; txn3 TTL running: %v", len(locks), txn3.GetCommitter().IsTTLRunning())
	s.Equal(txn3.StartTS(), locks[0].TxnID)
	s.Equal(sharedKey, locks[0].Key)
	s.Nil(txn3.Rollback())
}

func (s *testSharedLockSuite) TestSharedLockCommitAndRollback() {
	for _, commit := range []bool{true, false} {
		txn1 := s.begin()
		txn2 := s.begin()
		txn3 := s.begin()

		pk1 := s.key("TestSharedLockCommitAndRollback_pk1")
		pk2 := s.key("TestSharedLockCommitAndRollback_pk2")
		pk3 := s.key("TestSharedLockCommitAndRollback_pk3")
		key := s.key("TestSharedLockCommitAndRollback_shared_key")

		s.Nil(txn1.LockKeys(context.Background(), kv.NewLockCtx(s.getTS(), 1000, time.Now()), pk1))
		s.Equal(txn1.GetCommitter().GetPrimaryKey(), pk1)
		s.Nil(txn2.LockKeys(context.Background(), kv.NewLockCtx(s.getTS(), 1000, time.Now()), pk2))
		s.Equal(txn2.GetCommitter().GetPrimaryKey(), pk2)
		s.Nil(txn3.LockKeys(context.Background(), kv.NewLockCtx(s.getTS(), 1000, time.Now()), pk3))
		s.Equal(txn3.GetCommitter().GetPrimaryKey(), pk3)

		for _, txn := range []transaction.TxnProbe{txn1, txn2, txn3} {
			lockctx := kv.NewLockCtx(s.getTS(), 1000, time.Now())
			lockctx.InShareMode = true
			s.Nil(txn.LockKeys(context.Background(), lockctx, key))
		}

		var locks []*txnlock.Lock
		s.Eventually(func() bool {
			locks = s.scanLocks(key, s.getTS())
			return len(locks) == 3
		}, 5*time.Second, 100*time.Millisecond, "expect 3 locks after pipelined locks being applied")
		s.Len(locks, 3)

		for i, txn := range []transaction.TxnProbe{txn1, txn2, txn3} {
			if commit {
				s.Nil(txn.Commit(context.Background()))
			} else {
				s.Nil(txn.Rollback())
			}

			currLocks := 3 - i
			s.Eventually(func() bool {
				locks = s.scanLocks(key, s.getTS())
				s.LessOrEqual(len(locks), currLocks)
				if len(locks) == currLocks {
					return false
				}
				return len(locks) == currLocks-1
			}, 5*time.Second, 100*time.Millisecond, "after txn %d commit/rollback, expect %d locks remain", i+1, currLocks-1)

			for _, lock := range locks {
				s.Equal(key, lock.Key)
				s.NotEqual(lock.TxnID, txn.StartTS())
			}
		}
		locks = s.scanLocks(key, s.getTS())
		s.Len(locks, 0)
	}
}

func (s *testSharedLockSuite) TestPrewriteResolveExpiredSharedLock() {
	// Set short ManagedLockTTL so locks expire quickly
	originManagedLockTTL := atomic.LoadUint64(&transaction.ManagedLockTTL)
	atomic.StoreUint64(&transaction.ManagedLockTTL, 500) // 500ms, increased for test stability
	defer atomic.StoreUint64(&transaction.ManagedLockTTL, originManagedLockTTL)

	pk := s.key("TestPrewriteResolveExpiredSharedLock_pk")
	key := s.key("TestPrewriteResolveExpiredSharedLock_key")

	// Step 1: Create a pessimistic transaction with shared lock
	txn1 := s.begin()
	s.Nil(txn1.LockKeys(context.Background(), kv.NewLockCtx(s.getTS(), 1000, time.Now()), pk))
	s.Equal(pk, txn1.GetCommitter().GetPrimaryKey())

	lockCtx := kv.NewLockCtx(s.getTS(), 1000, time.Now())
	lockCtx.InShareMode = true
	s.Nil(txn1.LockKeys(context.Background(), lockCtx, key))

	// Wait for the shared lock to be visible
	s.Eventually(func() bool {
		locks := s.scanLocks(key, s.getTS())
		return len(locks) == 1
	}, 5*time.Second, 100*time.Millisecond, "expect 1 shared lock")

	// Step 2: Close TTL manager and wait for lock to expire
	txn1.GetCommitter().CloseTTLManager()
	time.Sleep(time.Duration(atomic.LoadUint64(&transaction.ManagedLockTTL))*time.Millisecond + 200*time.Millisecond)

	// Verify the shared lock still exists (but is expired)
	locks := s.scanLocks(key, s.getTS())
	s.Len(locks, 1)
	s.Equal(key, locks[0].Key)

	// Step 3: Create an optimistic transaction to write to the same key
	txn2, err := s.store.Begin()
	s.Nil(err)
	txn2.SetPessimistic(false) // Make it optimistic

	value := []byte("value_from_txn2")
	s.Nil(txn2.Set(key, value))

	// Step 4: Commit should succeed after resolving the expired shared lock
	// This exercises the extractKeyErrs -> GetSharedLockInfos() code path
	err = txn2.Commit(context.Background())
	s.Nil(err, "optimistic transaction should successfully resolve expired shared lock and commit")

	// Step 5: Verify the write succeeded
	snapshot := s.store.GetSnapshot(s.getTS())
	v, err := snapshot.Get(context.Background(), key)
	s.Nil(err)
	s.Equal(value, v.Value)

	// Step 6: Verify the shared lock is gone
	locks = s.scanLocks(key, s.getTS())
	s.Len(locks, 0, "shared lock should have been resolved")

	// Cleanup
	s.Nil(txn1.Rollback())
}

func (s *testSharedLockSuite) TestForceLockRetryOnSharedLock() {
	pk1 := s.key("TestForceLockRetryOnSharedLock_pk1")
	pk2 := s.key("TestForceLockRetryOnSharedLock_pk2")
	key := s.key("TestForceLockRetryOnSharedLock_key")

	// Step 1: txn1 acquires a shared lock on key
	txn1 := s.begin()
	s.Nil(txn1.LockKeys(context.Background(), kv.NewLockCtx(s.getTS(), 1000, time.Now()), pk1))
	s.Equal(pk1, txn1.GetCommitter().GetPrimaryKey())
	lockCtx1 := kv.NewLockCtx(s.getTS(), 1000, time.Now())
	lockCtx1.InShareMode = true
	s.Nil(txn1.LockKeys(context.Background(), lockCtx1, key))

	// Wait for the shared lock to be visible
	s.Eventually(func() bool {
		return len(s.scanLocks(key, s.getTS())) == 1
	}, 5*time.Second, 100*time.Millisecond, "expect 1 shared lock")

	// Step 2: txn2 in aggressive locking mode (ForceLock) acquires exclusive lock on the same key
	txn2 := s.begin()
	s.Nil(txn2.LockKeys(context.Background(), kv.NewLockCtx(s.getTS(), 1000, time.Now()), pk2))
	s.Equal(pk2, txn2.GetCommitter().GetPrimaryKey())

	txn2.StartAggressiveLocking()
	lockCtx2 := kv.NewLockCtx(s.getTS(), 1000, time.Now())
	errCh := make(chan error, 1)
	go func() {
		// Single key + aggressive locking → ForceLock mode
		errCh <- txn2.LockKeys(context.Background(), lockCtx2, key)
	}()

	time.Sleep(100 * time.Millisecond)
	select {
	case <-errCh:
		s.Fail("ForceLock should block on shared lock, not return immediately")
		return
	default:
	}

	s.Nil(txn1.Rollback())
	s.Nil(<-errCh, "ForceLock mode should resolve expired shared lock and succeed")

	txn2.DoneAggressiveLocking(context.Background())

	// Verify txn2 holds the exclusive lock
	locks := s.scanLocks(key, s.getTS())
	s.Len(locks, 1)
	s.Equal(txn2.StartTS(), locks[0].TxnID)

	// Cleanup
	s.Nil(txn2.Rollback())
}

// Replay from the normal region retry loop after the store has already applied
// the lock. SQL relies on the SDK to return the same RC value on this path.
func (s *testSharedLockSuite) TestClassicSharedPrimaryReplayReturnsValue() {
	ctx := context.Background()
	key := s.key("classic_shared_primary_replay")
	seed, err := s.store.Begin()
	s.Require().NoError(err)
	s.Require().NoError(seed.Set(key, []byte("watermark")))
	s.Require().NoError(seed.Commit(ctx))
	txn := s.begin()
	defer func() {
		if txn.Valid() {
			s.NoError(txn.Rollback())
		}
	}()
	readTS := s.getTS()
	upgradeTS := s.getTS()
	var reads, upgrades atomic.Int32
	txn.SetRPCInterceptor(interceptor.NewRPCInterceptor("shared-primary-replay", func(next interceptor.RPCInterceptorFunc) interceptor.RPCInterceptorFunc {
		return func(target string, req *tikvrpc.Request) (*tikvrpc.Response, error) {
			resp, err := next(target, req)
			if err != nil || req.Type != tikvrpc.CmdPessimisticLock || resp == nil {
				return resp, err
			}
			response, ok := resp.Resp.(*kvrpcpb.PessimisticLockResponse)
			if !ok || response.RegionError != nil || len(response.Errors) > 0 {
				return resp, err
			}
			lock := req.PessimisticLock()
			var calls int32
			if lock.IsSharedLockUpgrade {
				s.Equal(upgradeTS, lock.ForUpdateTs)
				calls = upgrades.Add(1)
			} else {
				s.Equal(kvrpcpb.Op_SharedPessimisticLock, lock.Mutations[0].Op)
				s.Equal(readTS, lock.ForUpdateTs)
				s.True(lock.LockOnlyIfExists)
				calls = reads.Add(1)
			}
			s.Equal(txn.StartTS(), lock.StartVersion)
			if calls == 1 {
				return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticLockResponse{RegionError: &errorpb.Error{
					StaleCommand: &errorpb.StaleCommand{},
				}}}, nil
			}
			return resp, nil
		}
	}))
	lock := kv.NewLockCtx(readTS, kv.LockAlwaysWait, time.Now())
	lock.InShareMode = true
	lock.AllowSharedLockPrimary = true
	lock.LockOnlyIfExists = true
	lock.InitReturnValues(1)
	s.Require().NoError(txn.LockKeys(ctx, lock, key))
	s.Equal(int32(2), reads.Load())
	s.Equal([]byte("watermark"), lock.Values[string(key)].Value)
	s.True(lock.Values[string(key)].Exists)
	holders := s.scanLocks(key, s.getTS())
	s.Require().Len(holders, 1)
	s.Equal(txn.StartTS(), holders[0].TxnID)
	s.Equal(key, txn.GetCommitter().GetPrimaryKey())
	s.Require().NoError(txn.LockKeys(ctx, kv.NewLockCtx(upgradeTS, kv.LockAlwaysWait, time.Now()), key))
	s.Equal(int32(2), upgrades.Load())
	flags, err := txn.GetMemBuffer().GetFlags(key)
	s.Require().NoError(err)
	s.True(flags.HasLocked())
	s.False(flags.HasLockedInShareMode())
	s.Require().NoError(txn.Commit(ctx))
	s.Empty(s.scanLocks(key, s.getTS()))
}

// Both prewrite and upgrade require the original shared holder even when no
// writer acquired the key after its removal.
func (s *testSharedLockSuite) TestClassicSharedPrimaryRejectsMissingSharedLock() {
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		writer  bool
		upgrade bool
	}{
		{name: "prewrite"},
		{name: "prewrite_after_lock_only_writer", writer: true},
		{name: "upgrade", upgrade: true},
		{name: "upgrade_after_lock_only_writer", writer: true, upgrade: true},
	} {
		s.Run(tc.name, func() {
			owner := s.begin()
			defer func() {
				if owner.Valid() {
					s.NoError(owner.Rollback())
				}
			}()
			primary := s.key("classic_missing_shared_primary_" + tc.name)
			read := s.key("classic_missing_shared_read_" + tc.name)
			ts := s.getTS()
			lock := kv.NewLockCtx(ts, kv.LockAlwaysWait, time.Now())
			lock.InShareMode = true
			lock.AllowSharedLockPrimary = true
			s.Require().NoError(owner.LockKeys(ctx, lock, primary))
			s.Require().NoError(owner.LockKeys(ctx, lock, read))
			s.rollbackPessimisticKey(owner.StartTS(), ts, read)
			s.Require().Empty(s.scanLocks(read, s.getTS()))
			if tc.writer {
				writer := s.begin()
				s.Require().NoError(writer.LockKeys(ctx, kv.NewLockCtx(s.getTS(), kv.LockNoWait, time.Now()), read))
				s.Require().NoError(writer.Commit(ctx))
			}
			if tc.upgrade {
				err := owner.LockKeys(ctx, kv.NewLockCtx(s.getTS(), kv.LockNoWait, time.Now()), read)
				var lost *tikverr.ErrSharedLockLost
				s.Require().ErrorAs(err, &lost)
				s.Equal(read, lost.GetKey())
				s.Require().ErrorIs(owner.Commit(ctx), err)
			} else {
				written := s.key("classic_missing_shared_written_" + tc.name)
				s.Require().NoError(owner.LockKeys(ctx, kv.NewLockCtx(s.getTS(), kv.LockNoWait, time.Now()), written))
				s.Require().NoError(owner.Set(written, []byte("v")))
				err := owner.Commit(ctx)
				s.Require().ErrorContains(err, "PessimisticLockNotFound")
				_, err = s.store.GetSnapshot(s.getTS()).Get(ctx, written)
				s.Require().True(tikverr.IsErrNotFound(err))
			}
		})
	}
}

type observedSharedWrite struct {
	mode      string
	holders   []uint64
	optimized bool
}
type traceSharedWriteClient struct {
	tikv.Client
	writer uint64
	events chan observedSharedWrite
}

func (c *traceSharedWriteClient) SendRequest(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
	resp, err := c.Client.SendRequest(ctx, addr, req, timeout)
	if err != nil || resp == nil || resp.Resp == nil {
		return resp, err
	}
	event := observedSharedWrite{optimized: true}
	var errs []*kvrpcpb.KeyError
	switch req.Type {
	case tikvrpc.CmdPrewrite:
		request := req.Prewrite()
		if request.StartVersion != c.writer {
			return resp, err
		}
		reply := resp.Resp.(*kvrpcpb.PrewriteResponse)
		if reply.RegionError != nil {
			return resp, err
		}
		errs = reply.Errors
		switch {
		case request.TryOnePc:
			event.mode = "1pc"
			event.optimized = reply.OnePcCommitTs != 0
		case request.UseAsyncCommit:
			event.mode = "async"
			event.optimized = reply.MinCommitTs != 0
		default:
			event.mode = "2pc"
		}
	case tikvrpc.CmdFlush:
		request := req.Flush()
		if request.StartTs != c.writer {
			return resp, err
		}
		reply := resp.Resp.(*kvrpcpb.FlushResponse)
		if reply.RegionError != nil {
			return resp, err
		}
		event.mode = "flush"
		event.optimized = request.Generation > 0
		errs = reply.Errors
	default:
		return resp, err
	}
	for _, keyErr := range errs {
		for _, holder := range keyErr.GetLocked().GetSharedLockInfos() {
			event.holders = append(event.holders, holder.LockVersion)
		}
	}
	// Only expose confirmed lock conflicts and successful writes.
	if len(event.holders) > 0 || len(errs) == 0 {
		select {
		case c.events <- event:
		case <-ctx.Done():
		}
	}
	return resp, err
}

func (s *testSharedLockSuite) TestOrdinaryWriteProtocolsWaitForSharedHolders() {
	for _, mode := range []string{"2pc", "1pc", "async", "flush"} {
		s.Run(mode, func() {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			key := s.key("writer_wait_" + mode)
			first, second := s.begin(), s.begin()
			for _, txn := range []transaction.TxnProbe{first, second} {
				defer func() {
					if txn.Valid() {
						s.NoError(txn.Rollback())
					}
				}()
				read := kv.NewLockCtx(s.getTS(), kv.LockAlwaysWait, time.Now())
				read.InShareMode = true
				read.AllowSharedLockPrimary = true
				s.Require().NoError(txn.LockKeys(ctx, read, key))
			}
			var opts []tikv.TxnOption
			if mode == "flush" {
				opts = append(opts, tikv.WithPipelinedMemDB())
			}
			writer, err := s.store.Begin(opts...)
			s.Require().NoError(err)
			writer.SetEnableAsyncCommit(mode == "async")
			writer.SetEnable1PC(mode == "1pc")
			s.Require().NoError(writer.Set(key, []byte(mode)))
			original := s.store.GetTiKVClient()
			trace := &traceSharedWriteClient{Client: original, writer: writer.StartTS(), events: make(chan observedSharedWrite, 8)}
			s.store.SetTiKVClient(trace)
			defer s.store.SetTiKVClient(original)
			writerDone := false
			done := make(chan error, 1)
			go func() { done <- writer.Commit(ctx) }()
			defer func() {
				if writerDone {
					return
				}
				cancel()
				for _, txn := range []transaction.TxnProbe{first, second} {
					if txn.Valid() {
						s.NoError(txn.Rollback())
					}
				}
				for !writerDone {
					select {
					case <-trace.events:
					case <-done:
						writerDone = true
					}
				}
			}()
			waitForConflict := func(ids ...uint64) {
				for {
					select {
					case event := <-trace.events:
						s.Require().Equal(mode, event.mode)
						if len(event.holders) == len(ids) {
							s.Require().ElementsMatch(ids, event.holders)
							return
						}
						s.Require().NotEmpty(event.holders, "write succeeded while a shared holder remained")
					case err := <-done:
						writerDone = true
						s.FailNow("writer finished while shared holders remained", err)
					case <-ctx.Done():
						s.FailNow("did not observe shared holder conflict", ctx.Err())
					}
				}
			}
			waitForConflict(first.StartTS(), second.StartTS())
			s.Require().NoError(first.Rollback())
			waitForConflict(second.StartTS())
			s.Require().NoError(second.Rollback())
			var committed *observedSharedWrite
			for !writerDone {
				select {
				case event := <-trace.events:
					if len(event.holders) == 0 {
						e := event
						committed = &e
					}
				case err := <-done:
					writerDone = true
					s.Require().NoError(err)
				case <-ctx.Done():
					s.FailNow("writer did not finish after release", ctx.Err())
				}
			}
			for committed == nil {
				select {
				case event := <-trace.events:
					if len(event.holders) == 0 {
						e := event
						committed = &e
					}
				default:
					s.FailNow("missing successful write RPC")
				}
			}
			s.Require().Equal(mode, committed.mode)
			s.Require().True(committed.optimized, "requested write protocol fell back")
			s.T().Logf("%s write RPC: observed both shared holders, the last holder, then a successful write without fallback", committed.mode)
			val, err := s.store.GetSnapshot(writer.GetCommitTS()).Get(ctx, key)
			s.Require().NoError(err)
			s.Equal([]byte(mode), val.Value)
		})
	}
}
