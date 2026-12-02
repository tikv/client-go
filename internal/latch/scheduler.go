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
// https://github.com/pingcap/tidb/tree/cc5e161ac06827589c4966674597c137cc9e809c/store/tikv/latch/scheduler.go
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
	"sync"
	"time"

	"github.com/tikv/client-go/v2/oracle"
)

const lockChanSize = 100

type latchEvent struct {
	lock   *Lock
	cancel bool
}

// LatchesScheduler is used to schedule latches for transactions.
type LatchesScheduler struct {
	latches         *Latches
	events          chan latchEvent
	closed          bool
	lastRecycleTime uint64
	sync.RWMutex
}

// NewScheduler create the LatchesScheduler.
func NewScheduler(size uint) *LatchesScheduler {
	latches := NewLatches(size)
	events := make(chan latchEvent, lockChanSize)
	scheduler := &LatchesScheduler{
		latches: latches,
		events:  events,
		closed:  false,
	}
	go scheduler.run()
	return scheduler
}

const expireDuration = 2 * time.Minute
const checkInterval = 1 * time.Minute
const checkCounter = 50000
const latchListCount = 5

func (scheduler *LatchesScheduler) run() {
	var counter int
	wakeupList := make([]*Lock, 0)
	for event := range scheduler.events {
		lock := event.lock
		if event.cancel {
			select {
			case <-lock.ready:
				// The caller releases a lock that was granted before cancellation.
				continue
			default:
			}
			scheduler.latches.removeWaiter(lock)
		}
		wakeupList = scheduler.latches.release(lock, wakeupList)
		if len(wakeupList) > 0 {
			scheduler.wakeup(wakeupList)
		}

		if event.cancel {
			lock.canceled = true
			close(lock.ready)
			continue
		}
		if lock.commitTS > lock.startTS {
			currentTS := lock.commitTS
			elapsed := tsoSub(currentTS, scheduler.lastRecycleTime)
			if elapsed > checkInterval || counter > checkCounter {
				go scheduler.latches.recycle(lock.commitTS)
				scheduler.lastRecycleTime = currentTS
				counter = 0
			}
		}
		counter++
	}
}

func (scheduler *LatchesScheduler) wakeup(wakeupList []*Lock) {
	for _, lock := range wakeupList {
		if scheduler.latches.acquire(lock) != acquireLocked {
			if lock.ready != nil {
				close(lock.ready)
			} else {
				lock.wg.Done()
			}
		}
	}
}

// Close closes LatchesScheduler.
func (scheduler *LatchesScheduler) Close() {
	scheduler.RWMutex.Lock()
	defer scheduler.Unlock()
	if !scheduler.closed {
		close(scheduler.events)
		scheduler.closed = true
	}
}

// Lock acquire the lock for transaction with startTS and keys. The caller goroutine
// would be blocked if the lock can't be obtained now. When this function returns,
// the lock state would be either success or stale(call lock.IsStale)
func (scheduler *LatchesScheduler) Lock(startTS uint64, keys [][]byte) *Lock {
	lock := scheduler.latches.genLock(startTS, keys)
	lock.wg.Add(1)
	if scheduler.latches.acquire(lock) == acquireLocked {
		lock.wg.Wait()
	}
	if lock.isLocked() {
		panic("should never run here")
	}
	return lock
}

// LockWithContext acquires the latches or withdraws the request on cancellation.
func (scheduler *LatchesScheduler) LockWithContext(ctx context.Context, startTS uint64, keys [][]byte) (*Lock, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	lock := scheduler.latches.genLock(startTS, keys)
	lock.ready = make(chan struct{})
	if scheduler.latches.acquire(lock) == acquireLocked {
		select {
		case <-lock.ready:
		case <-ctx.Done():
			if !scheduler.submit(latchEvent{lock: lock, cancel: true}) {
				return nil, ctx.Err()
			}
			<-lock.ready
		}
	}
	if err := ctx.Err(); err != nil {
		if !lock.canceled {
			scheduler.UnLock(lock)
		}
		return nil, err
	}
	return lock, nil
}

// UnLock unlocks a lock.
func (scheduler *LatchesScheduler) UnLock(lock *Lock) {
	scheduler.submit(latchEvent{lock: lock})
}

func (scheduler *LatchesScheduler) submit(event latchEvent) bool {
	scheduler.RLock()
	defer scheduler.RUnlock()
	if scheduler.closed {
		return false
	}
	scheduler.events <- event
	return true
}

func tsoSub(ts1, ts2 uint64) time.Duration {
	t1 := oracle.GetTimeFromTS(ts1)
	t2 := oracle.GetTimeFromTS(ts2)
	return t1.Sub(t2)
}
