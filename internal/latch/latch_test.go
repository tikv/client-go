// Copyright 2021 TiKV Authors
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
// https://github.com/pingcap/tidb/tree/cc5e161ac06827589c4966674597c137cc9e809c/store/tikv/latch/latch_test.go
//

// Copyright 2018 PingCAP, Inc.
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

package latch

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/oracle"
	"go.uber.org/atomic"
)

var tso atomic.Uint64

func getTso() uint64 {
	return tso.Inc()
}

func newLock(latches *Latches, keys [][]byte) (startTs uint64, lock *Lock) {
	startTs = getTso()
	lock = latches.genLock(startTs, keys)
	return
}

func TestWakeUp(t *testing.T) {
	latches := NewLatches(256)

	keysA := [][]byte{[]byte("a"), []byte("b"), []byte("c")}
	_, lockA := newLock(latches, keysA)

	keysB := [][]byte{[]byte("d"), []byte("e"), []byte("a"), []byte("c")}
	startTSB, lockB := newLock(latches, keysB)

	// A acquire lock success.
	result := latches.acquire(lockA)
	assert.Equal(t, acquireSuccess, result)

	// B acquire lock failed.
	result = latches.acquire(lockB)
	assert.Equal(t, acquireLocked, result)

	// A release lock, and get wakeup list.
	commitTSA := getTso()
	wakeupList := make([]*Lock, 0)
	lockA.SetCommitTS(commitTSA)
	wakeupList = latches.release(lockA, wakeupList)
	assert.Equal(t, startTSB, wakeupList[0].startTS)

	// B acquire failed since startTSB has stale for some keys.
	result = latches.acquire(lockB)
	assert.Equal(t, acquireStale, result)

	// B release lock since it received a stale.
	wakeupList = latches.release(lockB, wakeupList)
	assert.Len(t, wakeupList, 0)

	// B restart:get a new startTS.
	startTSB = getTso()
	lockB = latches.genLock(startTSB, keysB)
	result = latches.acquire(lockB)
	assert.Equal(t, acquireSuccess, result)
}

func TestFirstAcquireFailedWithStale(t *testing.T) {
	latches := NewLatches(256)

	keys := [][]byte{[]byte("a"), []byte("b"), []byte("c")}
	_, lockA := newLock(latches, keys)
	startTSB, lockB := newLock(latches, keys)

	// acquire lockA success
	result := latches.acquire(lockA)
	assert.Equal(t, acquireSuccess, result)

	// release lockA
	commitTSA := getTso()
	wakeupList := make([]*Lock, 0)
	lockA.SetCommitTS(commitTSA)
	latches.release(lockA, wakeupList)
	assert.Greater(t, commitTSA, startTSB)

	// acquire lockB first time, should be failed with stale since commitTSA > startTSB
	result = latches.acquire(lockB)
	assert.Equal(t, acquireStale, result)
	latches.release(lockB, wakeupList)
}

func TestRecycle(t *testing.T) {
	latches := NewLatches(8)
	now := time.Now()
	startTS := oracle.GoTimeToTS(now)
	lock := latches.genLock(startTS, [][]byte{
		[]byte("a"), []byte("b"),
	})
	lock1 := latches.genLock(startTS, [][]byte{
		[]byte("b"), []byte("c"),
	})
	assert.Equal(t, acquireSuccess, latches.acquire(lock))
	assert.Equal(t, acquireLocked, latches.acquire(lock1))
	lock.SetCommitTS(startTS + 1)
	var wakeupList []*Lock
	latches.release(lock, wakeupList)
	// Release lock will grant latch to lock1 automatically,
	// so release lock1 is called here.
	latches.release(lock1, wakeupList)

	lock2 := latches.genLock(startTS+3, [][]byte{
		[]byte("b"), []byte("c"),
	})
	assert.Equal(t, acquireSuccess, latches.acquire(lock2))
	wakeupList = wakeupList[:0]
	latches.release(lock2, wakeupList)

	allEmpty := true
	for i := 0; i < len(latches.slots); i++ {
		latch := &latches.slots[i]
		if latch.queue != nil {
			allEmpty = false
		}
	}
	assert.False(t, allEmpty)

	currentTS := oracle.GoTimeToTS(now.Add(expireDuration)) + 3
	latches.recycle(currentTS)

	for i := 0; i < len(latches.slots); i++ {
		latch := &latches.slots[i]
		assert.Nil(t, latch.queue)
	}
}

func TestCancelLatchWaitReleasesAcquiredKeys(t *testing.T) {
	scheduler := NewScheduler(16)
	defer scheduler.Close()
	heldKey := []byte("b")
	held := scheduler.Lock(1, [][]byte{heldKey})
	defer scheduler.UnLock(held)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() {
		lock, err := scheduler.LockWithContext(ctx, 2, [][]byte{[]byte("a"), heldKey})
		if lock != nil {
			scheduler.UnLock(lock)
		}
		result <- err
	}()

	slot := &scheduler.latches.slots[scheduler.latches.slotID(heldKey)]
	require.Eventually(t, func() bool {
		slot.Lock()
		defer slot.Unlock()
		return len(slot.waiting) == 1
	}, time.Second, time.Millisecond)
	cancel()
	select {
	case err := <-result:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("cancellation waited for the blocking latch")
	}

	afterCtx, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	next, err := scheduler.LockWithContext(afterCtx, 3, [][]byte{[]byte("a")})
	require.NoError(t, err)
	scheduler.UnLock(next)
}

func TestLatchCancellationRacesWithRelease(t *testing.T) {
	scheduler := NewScheduler(16)
	defer scheduler.Close()
	heldKey := []byte("b")
	keys := [][]byte{[]byte("a"), heldKey}
	slot := &scheduler.latches.slots[scheduler.latches.slotID(heldKey)]
	baseTS := oracle.GoTimeToTS(time.Now())

	for i := range 40 {
		startTS := baseTS + uint64(4*i)
		holder := scheduler.Lock(startTS, [][]byte{heldKey})
		expectStale := i%2 == 0
		if expectStale {
			holder.SetCommitTS(startTS + 2)
		}

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			defer close(done)
			lock, err := scheduler.LockWithContext(ctx, startTS+1, keys)
			if err != nil {
				assert.ErrorIs(t, err, context.Canceled)
				return
			}
			assert.Equal(t, expectStale, lock.IsStale())
			scheduler.UnLock(lock)
		}()
		require.Eventually(t, func() bool {
			slot.Lock()
			defer slot.Unlock()
			return len(slot.waiting) == 1
		}, time.Second, time.Millisecond)

		released := make(chan struct{})
		go func() {
			scheduler.UnLock(holder)
			close(released)
		}()
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("latch waiter did not exit")
		}
		<-released

		nextCtx, stop := context.WithTimeout(context.Background(), time.Second)
		next, err := scheduler.LockWithContext(nextCtx, startTS+3, keys)
		stop()
		require.NoError(t, err)
		require.False(t, next.IsStale())
		scheduler.UnLock(next)
	}
}
