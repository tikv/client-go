// Copyright 2026 TiKV Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

package tikv

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"runtime/pprof"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/errorpb"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/internal/locate"
	"github.com/tikv/client-go/v2/internal/mockstore/mocktikv"
	"github.com/tikv/client-go/v2/testutils"
	"github.com/tikv/client-go/v2/tikvrpc"
	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/clients/router"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/caller"
	"go.uber.org/goleak"
)

// The stack confirms that the caller reached the blocking operation.
// synctest.Wait does not recognize a sync.Mutex wait as durably blocked.
func waitForRefreshGoroutine(t *testing.T, state, method string) {
	t.Helper()
	headerSuffix := []byte("[" + state + "]:")
	framePrefix := []byte("\ngithub.com/tikv/client-go/v2/tikv.(*KVStore)." + method + "(")
	require.Eventually(t, func() bool {
		var stacks bytes.Buffer
		if err := pprof.Lookup("goroutine").WriteTo(&stacks, 2); err != nil {
			return false
		}
		for stack := range bytes.SplitSeq(stacks.Bytes(), []byte("\n\n")) {
			header, _, _ := bytes.Cut(stack, []byte("\n"))
			if bytes.HasSuffix(header, headerSuffix) && bytes.Contains(stack, framePrefix) {
				return true
			}
		}
		return false
	}, 5*time.Second, time.Millisecond, "%s did not block in %s", method, state)
}

func TestStoreCacheRefreshUpdatesLeaderFromNotLeader(t *testing.T) {
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	store, err := NewTestTiKVStore(client, pdClient, nil, nil, 0)
	require.NoError(t, err)
	defer store.Close()

	storeIDs, peerIDs, regionID, _ := mocktikv.BootstrapWithMultiStores(cluster, 3)
	oldStore := storeIDs[0]
	newStore := storeIDs[1]

	bo := NewBackofferWithVars(context.Background(), 5000, nil)
	loc, err := store.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)
	require.Equal(t, regionID, loc.Region.GetID())
	cached := store.GetRegionCache().GetCachedRegionWithRLock(loc.Region)
	require.NotNil(t, cached)
	require.Equal(t, oldStore, cached.GetLeaderStoreID())

	status := store.GetStoreCacheStatus(oldStore)
	require.Greater(t, status.Matched, 0)
	require.False(t, status.Ready)

	cluster.ChangeLeader(regionID, peerIDs[1])

	res := store.RefreshStoreCache(context.Background(), oldStore)
	require.Equal(t, 0, res.Remaining, "errors=%v updated=%d matched=%d failed=%d", res.Errors, res.Updated, res.Matched, res.Failed)
	require.Equal(t, 0, res.Failed)
	require.True(t, res.Ready)
	require.Greater(t, res.Updated, 0)
	cached = store.GetRegionCache().GetCachedRegionWithRLock(loc.Region)
	require.Equal(t, newStore, cached.GetLeaderStoreID())
	n := 0
	store.refreshTasks.Range(func(_, _ any) bool {
		n++
		return true
	})
	require.Zero(t, n, "ready refresh should drop the store task")
}

func TestStartRefreshStoreCacheAsyncSemantics(t *testing.T) {
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseProbe := func() { releaseOnce.Do(func() { close(release) }) }
	store, err := NewTestTiKVStore(client, pdClient, func(c Client) Client {
		return &refreshInterceptClient{
			Client: c,
			onGet: func() {
				select {
				case <-entered:
				default:
					close(entered)
				}
				<-release
			},
		}
	}, nil, 0)
	require.NoError(t, err)
	defer store.Close()
	// Unblock the probe before Close waits for the refresh, even on Fatal.
	defer releaseProbe()

	storeIDs, peerIDs, regionID, _ := mocktikv.BootstrapWithMultiStores(cluster, 3)
	bo := NewBackofferWithVars(context.Background(), 5000, nil)
	_, err = store.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)
	cluster.ChangeLeader(regionID, peerIDs[1])

	first := store.StartRefreshStoreCache(storeIDs[0])
	require.True(t, first.InProgress, "first start must report an in-flight refresh: %+v", first)
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("refresh probe did not start")
	}
	existingGoroutines := goleak.IgnoreCurrent()

	secondDone := make(chan struct{})
	var second StoreCacheStatus
	go func() {
		second = store.StartRefreshStoreCache(storeIDs[0])
		close(secondDone)
	}()
	select {
	case <-secondDone:
	case <-time.After(time.Second):
		t.Fatal("second start waited for the first refresh round")
	}
	require.True(t, second.InProgress, "second start must reuse the running task: %+v", second)
	for i := 0; i < 32; i++ {
		require.True(t, store.StartRefreshStoreCache(storeIDs[0]).InProgress)
	}
	require.NoError(t, goleak.Find(existingGoroutines), "reused starts must not leave goroutines waiting for the round")

	releaseProbe()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if store.GetStoreCacheStatus(storeIDs[0]).Ready {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("refresh did not become ready after the probe completed")
}

func TestStartRefreshStoreCacheEmptyAndClosed(t *testing.T) {
	client, _, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	store, err := NewTestTiKVStore(client, pdClient, nil, nil, 0)
	require.NoError(t, err)
	t.Cleanup(func() {
		if !store.IsClose() {
			require.NoError(t, store.Close())
		}
	})
	for i := 0; i < 32; i++ {
		status := store.StartRefreshStoreCache(7)
		require.True(t, status.InProgress, "even an empty round returns its startup snapshot")
		require.False(t, status.Ready)
	}
	require.Eventually(t, func() bool { return store.GetStoreCacheStatus(7).Ready }, time.Second, time.Millisecond)
	require.NoError(t, store.Close())
	closed := store.StartRefreshStoreCache(7)
	require.False(t, closed.Ready)
	require.False(t, closed.InProgress)
	require.True(t, store.StartRefreshStoreCache(0).Ready)
}

func TestStoreCacheRefreshStaleTaskDoesNotStartAfterRecycle(t *testing.T) {
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)

	var inFlight, maxInFlight atomic.Int64
	holdProbe := make(chan struct{})
	var blockProbe atomic.Bool
	entered := make(chan struct{}, 8)
	store, err := NewTestTiKVStore(client, pdClient, func(c Client) Client {
		return &refreshInterceptClient{
			Client: c,
			onGet: func() {
				n := inFlight.Add(1)
				for {
					old := maxInFlight.Load()
					if n <= old || maxInFlight.CompareAndSwap(old, n) {
						break
					}
				}
				if blockProbe.Load() {
					select {
					case entered <- struct{}{}:
					default:
					}
					<-holdProbe
				}
				inFlight.Add(-1)
			},
		}
	}, nil, 0)
	require.NoError(t, err)
	defer store.Close()
	releaseProbe := sync.OnceFunc(func() { close(holdProbe) })
	defer releaseProbe()

	storeIDs, peerIDs, regionID, _ := mocktikv.BootstrapWithMultiStores(cluster, 3)
	bo := NewBackofferWithVars(context.Background(), 5000, nil)
	oldLoc, err := store.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)
	cluster.ChangeLeader(regionID, peerIDs[1])

	storeID := storeIDs[0]
	completed := store.RefreshStoreCache(context.Background(), storeID)
	require.True(t, completed.Ready, "first completing refresh should recycle: %+v", completed)
	require.Nil(t, store.getRefreshTaskIfAny(storeID))

	oldTask := store.getRefreshTask(storeID)
	firstCh := make(chan StoreCacheRefreshResult, 1)
	replacementCh := make(chan StoreCacheRefreshResult, 1)
	func() {
		oldTask.mu.Lock()
		defer oldTask.mu.Unlock()
		go func() {
			firstCh <- store.RefreshStoreCache(context.Background(), storeID)
		}()
		waitForRefreshGoroutine(t, "sync.Mutex.Lock", "acquireRefreshRound")
		cache := store.GetRegionCache()
		store.recycleIfIdleReadyLocked(storeID, oldTask, cache.CountWorkStoreMatches(storeID), len(oldTask.unresolved))
		require.Nil(t, store.getRefreshTaskIfAny(storeID))

		childPeers := cluster.AllocIDs(3)
		childID := cluster.AllocID()
		cluster.Split(regionID, childID, []byte("m"), childPeers, childPeers[0])
		cache.InvalidateCachedRegion(oldLoc.Region)
		zloc, err := cache.LocateKey(bo, []byte("z"))
		require.NoError(t, err)
		require.Equal(t, storeID, cache.GetCachedRegionWithRLock(zloc.Region).GetLeaderStoreID())
		require.Greater(t, store.GetStoreCacheStatus(storeID).Matched, 0)

		blockProbe.Store(true)
		go func() {
			replacementCh <- store.RefreshStoreCache(context.Background(), storeID)
		}()
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("new-round refresh did not enter a blocking probe")
		}
	}()

	waitForRefreshGoroutine(t, "select", "RefreshStoreCache")
	seen := maxInFlight.Load()
	releaseProbe()
	require.Equal(t, <-replacementCh, <-firstCh)
	require.Equal(t, int64(1), seen, "stale recycled task started a second worker set")
	require.Equal(t, int64(1), maxInFlight.Load())
}

func TestStoreCacheRefreshEmptyStoreID(t *testing.T) {
	client, _, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	store, err := NewTestTiKVStore(client, pdClient, nil, nil, 0)
	require.NoError(t, err)
	defer store.Close()
	res := store.RefreshStoreCache(context.Background(), 0)
	require.True(t, res.Ready)
	require.Equal(t, 0, res.Matched)
}

func setupStoreCacheStatusTest(t *testing.T) (*KVStore, uint64, func()) {
	t.Helper()
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	store, err := NewTestTiKVStore(client, pdClient, nil, nil, 0)
	require.NoError(t, err)
	t.Cleanup(func() { store.Close() })

	storeIDs, peerIDs, _, _ := mocktikv.BootstrapWithMultiStores(cluster, 3)
	storeID := storeIDs[0]
	cache := store.GetRegionCache()
	bo := NewBackofferWithVars(context.Background(), 5000, nil)
	loc, err := cache.LocateKey(bo, []byte("a"))
	require.NoError(t, err)
	cache.UpdateLeader(loc.Region, &metapb.Peer{Id: peerIDs[1], StoreId: storeIDs[1]}, 0)
	require.Zero(t, cache.CountWorkStoreMatches(storeID))
	return store, storeID, func() {
		cache.UpdateLeader(loc.Region, &metapb.Peer{Id: peerIDs[0], StoreId: storeID}, 0)
	}
}

func TestStoreCacheRefreshStatusCountsRoutesAfterLocking(t *testing.T) {
	for _, tc := range []struct {
		name        string
		replaceTask bool
	}{
		{name: "round finished"},
		{name: "replacement round running", replaceTask: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, storeID, moveRouteBack := setupStoreCacheStatusTest(t)
			task := store.getRefreshTask(storeID)
			statusCh := make(chan StoreCacheStatus, 1)
			func() {
				task.mu.Lock()
				defer task.mu.Unlock()
				task.running = true
				go func() { statusCh <- store.GetStoreCacheStatus(storeID) }()
				waitForRefreshGoroutine(t, "sync.Mutex.Lock", "GetStoreCacheStatus")
				moveRouteBack()
				task.running = false
				if tc.replaceTask {
					require.True(t, store.refreshTasks.CompareAndDelete(storeID, task))
					replacement := store.getRefreshTask(storeID)
					replacement.mu.Lock()
					replacement.running = true
					replacement.mu.Unlock()
				}
			}()
			status := <-statusCh
			require.False(t, status.Ready)
			require.Equal(t, 1, status.Matched)
			require.Equal(t, tc.replaceTask, status.InProgress)
		})
	}
}

func TestStoreCacheRefreshStatusDuringRoundCompletion(t *testing.T) {
	for _, tc := range []struct {
		name             string
		moveBeforeFinish bool
	}{
		{name: "route returns before round finishes", moveBeforeFinish: true},
		{name: "route returns after round recycles"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, storeID, moveRouteBack := setupStoreCacheStatusTest(t)
			require.Nil(t, store.getRefreshTaskIfAny(storeID))
			epoch := store.refreshCompletionEpoch(storeID)

			var routeReturned atomic.Bool
			returnRoute := func() {
				moveRouteBack()
				routeReturned.Store(true)
			}
			firstStatus := make(chan StoreCacheStatus, 1)
			polledAfterReturn := make(chan struct{})
			signalPollAfterReturn := sync.OnceFunc(func() { close(polledAfterReturn) })
			pollDone := make(chan struct{})
			pollCtx, stopPolling := context.WithCancel(context.Background())
			defer func() {
				stopPolling()
				<-pollDone
			}()
			go func() {
				defer close(pollDone)
				firstStatus <- store.GetStoreCacheStatus(storeID)
				for pollCtx.Err() == nil {
					// A poll that starts earlier can still report the prior route.
					returned := routeReturned.Load()
					status := store.GetStoreCacheStatus(storeID)
					if returned {
						signalPollAfterReturn()
						if status.Ready {
							t.Errorf("status reported ready after the route returned: %+v", status)
							return
						}
					}
				}
			}()
			require.True(t, (<-firstStatus).Ready)

			if tc.moveBeforeFinish {
				_, task, round, owner := store.acquireRefreshRound(context.Background(), storeID)
				require.True(t, owner)
				stopAfter := round.stopAfter
				round.stopAfter = func() bool {
					// The probes have finished and the task is still running.
					returnRoute()
					<-polledAfterReturn
					return stopAfter()
				}
				res := store.executeRefreshRound(storeID, task, round)
				require.Equal(t, 1, res.Remaining)
				require.Zero(t, res.Failed)
				require.False(t, res.Ready)
				require.Same(t, task, store.getRefreshTaskIfAny(storeID))
			} else {
				res := store.RefreshStoreCache(context.Background(), storeID)
				require.True(t, res.Ready)
				require.Nil(t, store.getRefreshTaskIfAny(storeID))
				returnRoute()
				<-polledAfterReturn
			}
			require.Equal(t, epoch+1, store.refreshCompletionEpoch(storeID))
			status := store.GetStoreCacheStatus(storeID)
			require.Equal(t, 1, status.Matched)
			require.Zero(t, status.Failed)
			require.False(t, status.InProgress)
			require.False(t, status.Ready)
		})
	}
}

func TestStoreCacheRefreshCompletionEpochIsPerStore(t *testing.T) {
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	store, err := NewTestTiKVStore(client, pdClient, nil, nil, 0)
	require.NoError(t, err)
	t.Cleanup(func() { store.Close() })
	storeIDs, _, _, _ := mocktikv.BootstrapWithMultiStores(cluster, 2)
	storeA, storeB := storeIDs[0], storeIDs[1]

	ctx := context.Background()
	require.True(t, store.RefreshStoreCache(ctx, storeA).Ready)
	require.Nil(t, store.getRefreshTaskIfAny(storeA))
	epochA, epochB := store.refreshCompletionEpoch(storeA), store.refreshCompletionEpoch(storeB)

	require.True(t, store.RefreshStoreCache(ctx, storeB).Ready)
	require.Nil(t, store.getRefreshTaskIfAny(storeB))
	require.Equal(t, epochB+1, store.refreshCompletionEpoch(storeB))
	require.Equal(t, epochA, store.refreshCompletionEpoch(storeA))
}

func TestStoreCacheStatusDoesNotCountOtherStore(t *testing.T) {
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	store, err := NewTestTiKVStore(client, pdClient, nil, nil, 0)
	require.NoError(t, err)
	defer store.Close()
	storeIDs, _, _, _ := mocktikv.BootstrapWithMultiStores(cluster, 3)
	bo := NewBackofferWithVars(context.Background(), 5000, nil)
	_, err = store.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)
	st := store.GetStoreCacheStatus(storeIDs[2])
	require.Equal(t, 0, st.Matched)
	require.True(t, st.Ready)
}

func TestApplyLeaderIfOnStoreDoesNotOverrideNewerLeader(t *testing.T) {
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	store, err := NewTestTiKVStore(client, pdClient, nil, nil, 0)
	require.NoError(t, err)
	defer store.Close()

	storeIDs, peerIDs, _, _ := mocktikv.BootstrapWithMultiStores(cluster, 3)
	bo := NewBackofferWithVars(context.Background(), 5000, nil)
	loc, err := store.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)

	cache := store.GetRegionCache()
	cache.UpdateLeader(loc.Region, &metapb.Peer{Id: peerIDs[2], StoreId: storeIDs[2]}, 0)
	require.Equal(t, storeIDs[2], cache.GetCachedRegionWithRLock(loc.Region).GetLeaderStoreID())

	applied, moved := cache.ApplyLeaderIfOnStore(loc.Region, &metapb.Peer{Id: peerIDs[1], StoreId: storeIDs[1]}, storeIDs[0])
	require.False(t, applied)
	require.True(t, moved)
	require.Equal(t, storeIDs[2], cache.GetCachedRegionWithRLock(loc.Region).GetLeaderStoreID())
}

func TestStoreCacheRefreshDoesNotOverrideNewerLeaderDuringRPC(t *testing.T) {
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)

	storeIDs, peerIDs, regionID, _ := mocktikv.BootstrapWithMultiStores(cluster, 3)
	var store *KVStore
	store, err = NewTestTiKVStore(client, pdClient, func(c Client) Client {
		return &refreshInterceptClient{
			Client: c,
			onGet: func() {
				if store == nil {
					return
				}
				cache := store.GetRegionCache()
				bo := NewBackofferWithVars(context.Background(), 5000, nil)
				loc, locErr := cache.LocateKey(bo, []byte("a"))
				if locErr != nil {
					return
				}
				cache.UpdateLeader(loc.Region, &metapb.Peer{Id: peerIDs[2], StoreId: storeIDs[2]}, 0)
			},
		}
	}, nil, 0)
	require.NoError(t, err)
	defer store.Close()

	bo := NewBackofferWithVars(context.Background(), 5000, nil)
	loc, err := store.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)
	require.Equal(t, storeIDs[0], store.GetRegionCache().GetCachedRegionWithRLock(loc.Region).GetLeaderStoreID())

	cluster.ChangeLeader(regionID, peerIDs[1])
	res := store.RefreshStoreCache(context.Background(), storeIDs[0])
	require.Equal(t, 0, res.Updated, "errors=%v remaining=%d failed=%d", res.Errors, res.Remaining, res.Failed)
	require.Equal(t, storeIDs[2], store.GetRegionCache().GetCachedRegionWithRLock(loc.Region).GetLeaderStoreID())
}

func TestStoreCacheRefreshFailedThenExpiredNotReady(t *testing.T) {
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	store, err := NewTestTiKVStore(client, pdClient, nil, nil, 0)
	require.NoError(t, err)
	defer store.Close()

	storeIDs, _, _, _ := mocktikv.BootstrapWithMultiStores(cluster, 3)
	bo := NewBackofferWithVars(context.Background(), 5000, nil)
	loc, err := store.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)

	res := store.RefreshStoreCache(context.Background(), storeIDs[0])
	require.False(t, res.Ready)
	require.Greater(t, res.Failed, 0)
	require.Greater(t, res.Remaining, 0)

	store.GetRegionCache().InvalidateCachedRegion(loc.Region)
	status := store.GetStoreCacheStatus(storeIDs[0])
	require.Equal(t, 0, status.Matched)
	require.Greater(t, status.Failed, 0)
	require.False(t, status.Ready)
}

func TestStoreCacheRefreshConcurrentCallsShareOneJob(t *testing.T) {
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)

	var inFlight, maxInFlight atomic.Int64
	store, err := NewTestTiKVStore(client, pdClient, func(c Client) Client {
		return &refreshInterceptClient{
			Client: c,
			onGet: func() {
				n := inFlight.Add(1)
				for {
					old := maxInFlight.Load()
					if n <= old || maxInFlight.CompareAndSwap(old, n) {
						break
					}
				}
				time.Sleep(80 * time.Millisecond)
				inFlight.Add(-1)
			},
		}
	}, nil, 0)
	require.NoError(t, err)
	defer store.Close()

	storeIDs, peerIDs, regionID, _ := mocktikv.BootstrapWithMultiStores(cluster, 3)
	bo := NewBackofferWithVars(context.Background(), 5000, nil)
	_, err = store.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)
	cluster.ChangeLeader(regionID, peerIDs[1])

	var wg sync.WaitGroup
	results := make([]StoreCacheRefreshResult, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx] = store.RefreshStoreCache(context.Background(), storeIDs[0])
		}(i)
	}
	wg.Wait()
	require.Equal(t, int64(1), maxInFlight.Load())
	require.True(t, results[0].Ready)
	require.True(t, results[1].Ready)
	require.Equal(t, results[0].Updated, results[1].Updated)
}

func TestStoreCacheRefreshJobDeadline(t *testing.T) {
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	store, err := NewTestTiKVStore(client, pdClient, func(c Client) Client {
		return &refreshInterceptClient{
			Client: c,
			onGet: func() {
				time.Sleep(200 * time.Millisecond)
			},
		}
	}, nil, 0)
	require.NoError(t, err)
	defer store.Close()

	storeIDs, _, _, _ := mocktikv.BootstrapWithMultiStores(cluster, 3)
	bo := NewBackofferWithVars(context.Background(), 5000, nil)
	_, err = store.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	res := store.RefreshStoreCache(ctx, storeIDs[0])
	require.False(t, res.Ready)
	require.Greater(t, res.Failed, 0)
}

func TestStoreCacheRefreshResolvesFailureAfterBusinessMovesLeader(t *testing.T) {
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	store, err := NewTestTiKVStore(client, pdClient, nil, nil, 0)
	require.NoError(t, err)
	defer store.Close()

	storeIDs, peerIDs, _, _ := mocktikv.BootstrapWithMultiStores(cluster, 3)
	bo := NewBackofferWithVars(context.Background(), 5000, nil)
	loc, err := store.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)
	first := store.RefreshStoreCache(context.Background(), storeIDs[0])
	require.False(t, first.Ready)
	require.Greater(t, first.Failed, 0)

	store.GetRegionCache().UpdateLeader(loc.Region, &metapb.Peer{Id: peerIDs[1], StoreId: storeIDs[1]}, 0)
	result := store.RefreshStoreCache(context.Background(), storeIDs[0])
	require.True(t, result.Ready, "business corrected cached route but task never recovers: %+v", result)
	require.Equal(t, 0, result.Failed)
	status := store.GetStoreCacheStatus(storeIDs[0])
	require.True(t, status.Ready)
	require.Equal(t, 0, status.Failed)
}

func TestStoreCacheRefreshSetsInternalRequestSource(t *testing.T) {
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	var got string
	store, err := NewTestTiKVStore(client, pdClient, func(c Client) Client {
		return &refreshInterceptClient{
			Client: c,
			onReq: func(req *tikvrpc.Request) {
				got = req.GetRequestSource()
			},
		}
	}, nil, 0)
	require.NoError(t, err)
	defer store.Close()

	storeIDs, peerIDs, regionID, _ := mocktikv.BootstrapWithMultiStores(cluster, 3)
	bo := NewBackofferWithVars(context.Background(), 5000, nil)
	_, err = store.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)
	cluster.ChangeLeader(regionID, peerIDs[1])
	_ = store.RefreshStoreCache(context.Background(), storeIDs[0])
	require.Equal(t, "internal_store_cache_refresh", got)
}

func TestStoreCacheRefreshUsesMaxTimestamp(t *testing.T) {
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	var version uint64
	store, err := NewTestTiKVStore(client, pdClient, func(c Client) Client {
		return &refreshInterceptClient{
			Client: c,
			onReq: func(req *tikvrpc.Request) {
				if req.Type == tikvrpc.CmdGet {
					version = req.Get().Version
				}
			},
		}
	}, nil, 0)
	require.NoError(t, err)
	defer store.Close()

	storeIDs, peerIDs, regionID, _ := mocktikv.BootstrapWithMultiStores(cluster, 3)
	bo := NewBackofferWithVars(context.Background(), 5000, nil)
	_, err = store.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)
	cluster.ChangeLeader(regionID, peerIDs[1])

	result := store.RefreshStoreCache(context.Background(), storeIDs[0])
	require.True(t, result.Ready, "errors=%v", result.Errors)
	require.Equal(t, uint64(math.MaxUint64), version)
}

func TestStoreCacheRefreshRecoversAfterRegionVersionReplacement(t *testing.T) {
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	store, err := NewTestTiKVStore(client, pdClient, nil, nil, 0)
	require.NoError(t, err)
	defer store.Close()

	storeIDs, peers, regionID, _ := mocktikv.BootstrapWithMultiStores(cluster, 3)
	bo := NewBackofferWithVars(context.Background(), 5000, nil)
	old, err := store.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)
	require.False(t, store.RefreshStoreCache(context.Background(), storeIDs[0]).Ready)

	childPeers := cluster.AllocIDs(3)
	childID := cluster.AllocID()
	cluster.Split(regionID, childID, []byte("m"), childPeers, childPeers[1])
	cluster.ChangeLeader(regionID, peers[1])
	store.GetRegionCache().InvalidateCachedRegion(old.Region)
	newer, err := store.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)
	require.NotEqual(t, old.Region, newer.Region)
	_, err = store.GetRegionCache().LocateKey(bo, []byte("z"))
	require.NoError(t, err)
	result := store.RefreshStoreCache(context.Background(), storeIDs[0])
	require.True(t, result.Ready, "all replacement routes valid on new store but old version never resolves: %+v", result)
}

func TestStoreCacheRefreshKeepsFailureIfSplitSiblingStillOnStore(t *testing.T) {
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	store, err := NewTestTiKVStore(client, pdClient, nil, nil, 0)
	require.NoError(t, err)
	defer store.Close()

	storeIDs, peers, regionID, _ := mocktikv.BootstrapWithMultiStores(cluster, 3)
	bo := NewBackofferWithVars(context.Background(), 5000, nil)
	old, err := store.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)
	require.False(t, store.RefreshStoreCache(context.Background(), storeIDs[0]).Ready)

	childPeers := cluster.AllocIDs(3)
	childID := cluster.AllocID()
	// Right sibling keeps a leader on the original store.
	cluster.Split(regionID, childID, []byte("m"), childPeers, childPeers[0])
	cluster.ChangeLeader(regionID, peers[1])
	store.GetRegionCache().InvalidateCachedRegion(old.Region)
	_, err = store.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)
	zloc, err := store.GetRegionCache().LocateKey(bo, []byte("z"))
	require.NoError(t, err)
	zCached := store.GetRegionCache().GetCachedRegionWithRLock(zloc.Region)
	require.NotNil(t, zCached)
	require.Equal(t, storeIDs[0], zCached.GetLeaderStoreID())
	result := store.RefreshStoreCache(context.Background(), storeIDs[0])
	require.False(t, result.Ready, "right sibling still on old store but parent failure was cleared: %+v", result)
}

func TestStoreCacheRefreshKeepsFailureIfRightHalfUncached(t *testing.T) {
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	store, err := NewTestTiKVStore(client, pdClient, nil, nil, 0)
	require.NoError(t, err)
	defer store.Close()

	storeIDs, peers, regionID, _ := mocktikv.BootstrapWithMultiStores(cluster, 3)
	bo := NewBackofferWithVars(context.Background(), 5000, nil)
	old, err := store.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)
	require.False(t, store.RefreshStoreCache(context.Background(), storeIDs[0]).Ready)

	childPeers := cluster.AllocIDs(3)
	childID := cluster.AllocID()
	cluster.Split(regionID, childID, []byte("m"), childPeers, childPeers[1])
	cluster.ChangeLeader(regionID, peers[1])
	store.GetRegionCache().InvalidateCachedRegion(old.Region)
	_, err = store.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)
	status := store.GetStoreCacheStatus(storeIDs[0])
	require.False(t, status.Ready, "uncached right half must not clear the parent failure: %+v", status)
	require.Greater(t, status.Failed, 0)
	result := store.RefreshStoreCache(context.Background(), storeIDs[0])
	require.Equal(t, 0, result.Remaining, "errors=%v updated=%d failed=%d scanned=%d", result.Errors, result.Updated, result.Failed, result.Scanned)
	require.Equal(t, 0, result.Failed)
	require.True(t, result.Ready, "POST must walk past startKey and converge after both halves left: %+v", result)
}

func TestStoreCacheRefreshKeepsFailureWithTiFlashOnlyCoverage(t *testing.T) {
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	store, err := NewTestTiKVStore(client, pdClient, nil, nil, 0)
	require.NoError(t, err)
	defer store.Close()

	ctx := context.Background()
	cache := store.GetRegionCache()
	key := []byte("a")
	storeIDs, peerIDs, regionID, _ := mocktikv.BootstrapWithMultiStores(cluster, 2)
	old, err := cache.LocateKey(NewBackofferWithVars(ctx, 5000, nil), key)
	require.NoError(t, err)
	first := store.RefreshStoreCache(ctx, storeIDs[0])
	require.False(t, first.Ready)
	require.Equal(t, 1, first.Failed)

	tiFlashStore, tiFlashPeer := cluster.AllocID(), cluster.AllocID()
	cluster.AddStore(tiFlashStore, "tiflash", &metapb.StoreLabel{
		Key: tikvrpc.EngineLabelKey, Value: tikvrpc.EngineLabelTiFlash,
	})
	cluster.AddLearner(regionID, tiFlashStore, tiFlashPeer)
	cluster.MarkPeerDown(peerIDs[0])
	cluster.MarkPeerDown(peerIDs[1])
	cluster.GiveUpLeader(regionID)
	cache.InvalidateCachedRegion(old.Region)

	recovery := store.RefreshStoreCache(ctx, storeIDs[0])
	replacement := cache.TryLocateKey(key)
	require.NotNil(t, replacement)
	require.NotEqual(t, old.Region, replacement.Region)
	cached := cache.GetCachedRegionWithRLock(replacement.Region)
	require.NotNil(t, cached)
	peers := cached.GetMeta().GetPeers()
	require.Len(t, peers, 1)
	require.Equal(t, tiFlashStore, peers[0].GetStoreId())

	status := store.GetStoreCacheStatus(storeIDs[0])
	require.False(t, status.Ready)
	require.Equal(t, 1, status.Failed)
	require.Zero(t, status.Matched)
	require.False(t, recovery.Ready)
	require.Equal(t, 1, recovery.Failed)

	cluster.RemoveDownPeer(peerIDs[1])
	cluster.ChangeLeader(regionID, peerIDs[1])
	require.True(t, store.locateFailedRange(ctx, old.StartKey, old.EndKey))
	cached = cache.GetCachedRegionWithRLock(replacement.Region)
	require.NotNil(t, cached)
	require.Equal(t, storeIDs[1], cached.GetLeaderStoreID())

	status = store.GetStoreCacheStatus(storeIDs[0])
	require.True(t, status.Ready)
	require.Zero(t, status.Failed)
}

func TestStoreCacheRefreshKeepsFailureIfUncachedSplitSiblingStaysOnStore(t *testing.T) {
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	var first atomic.Bool
	first.Store(true)
	store, err := NewTestTiKVStore(client, pdClient, func(c Client) Client {
		return &refreshInterceptClient{
			Client: c,
			getResp: func(req *tikvrpc.Request) *tikvrpc.Response {
				if req.Type == tikvrpc.CmdGet && first.CompareAndSwap(true, false) {
					return regionErrorGetResp(&errorpb.Error{EpochNotMatch: &errorpb.EpochNotMatch{}})
				}
				return nil
			},
		}
	}, nil, 0)
	require.NoError(t, err)
	defer store.Close()

	storeIDs, peerIDs, regionID, _ := mocktikv.BootstrapWithMultiStores(cluster, 3)
	bo := NewBackofferWithVars(context.Background(), 5000, nil)
	_, err = store.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)

	rightPeers := cluster.AllocIDs(3)
	rightID := cluster.AllocID()
	cluster.Split(regionID, rightID, []byte("m"), rightPeers, rightPeers[0])
	cluster.ChangeLeader(regionID, peerIDs[1])

	firstResult := store.RefreshStoreCache(context.Background(), storeIDs[0])
	require.False(t, firstResult.Ready, "uncached sibling must not be hidden by start-key reload: %+v", firstResult)
	require.Greater(t, firstResult.Failed, 0)

	secondResult := store.RefreshStoreCache(context.Background(), storeIDs[0])
	require.False(t, secondResult.Ready, "right sibling still works on target store: %+v", secondResult)
	require.Greater(t, secondResult.Failed, 0)
	require.Greater(t, secondResult.Remaining, 0)

	cluster.ChangeLeader(rightID, rightPeers[1])
	done := store.RefreshStoreCache(context.Background(), storeIDs[0])
	require.True(t, done.Ready, "both split siblings moved off target store: %+v", done)
	require.Equal(t, 0, done.Remaining)
	require.Equal(t, 0, done.Failed)
}

func TestStoreCacheRefreshReloadAppliedLeftStillWalksUncachedRightSibling(t *testing.T) {
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	var leftRegionID, leftPeerID, leftStoreID uint64
	var calls atomic.Int32
	store, err := NewTestTiKVStore(client, pdClient, func(c Client) Client {
		return &refreshInterceptClient{
			Client: c,
			getResp: func(req *tikvrpc.Request) *tikvrpc.Response {
				if req.Type != tikvrpc.CmdGet || req.GetRegionId() != leftRegionID {
					return nil
				}
				switch calls.Add(1) {
				case 1:
					return regionErrorGetResp(&errorpb.Error{EpochNotMatch: &errorpb.EpochNotMatch{}})
				case 2:
					return notLeaderGetResp(&metapb.Peer{Id: leftPeerID, StoreId: leftStoreID})
				default:
					return nil
				}
			},
		}
	}, nil, 0)
	require.NoError(t, err)
	defer store.Close()

	storeIDs, peerIDs, regionID, _ := mocktikv.BootstrapWithMultiStores(cluster, 3)
	leftRegionID = regionID
	leftPeerID = peerIDs[1]
	leftStoreID = storeIDs[1]
	bo := NewBackofferWithVars(context.Background(), 5000, nil)
	_, err = store.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)

	rightPeers := cluster.AllocIDs(3)
	rightID := cluster.AllocID()
	cluster.Split(regionID, rightID, []byte("m"), rightPeers, rightPeers[0])

	result := store.RefreshStoreCache(context.Background(), storeIDs[0])
	require.False(t, result.Ready, "moving only the reloaded left half must not hide the uncached right sibling: %+v", result)
	require.Greater(t, result.Failed, 0)
	require.Greater(t, result.Remaining, 0)
	require.Equal(t, int32(1), calls.Load(), "the unresolved split range must not be probed as a single left match")

	cluster.ChangeLeader(regionID, peerIDs[1])
	cluster.ChangeLeader(rightID, rightPeers[1])
	done := store.RefreshStoreCache(context.Background(), storeIDs[0])
	require.True(t, done.Ready, "both split siblings moved off target store: %+v", done)
	require.Equal(t, 0, done.Remaining)
	require.Equal(t, 0, done.Failed)
}

func TestStoreCacheRefreshConvergesAfterMergeReplacesFailedRegion(t *testing.T) {
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	var rightID uint64
	var inject atomic.Bool
	inject.Store(true)
	store, err := NewTestTiKVStore(client, pdClient, func(c Client) Client {
		return &refreshInterceptClient{
			Client: c,
			getResp: func(req *tikvrpc.Request) *tikvrpc.Response {
				if req.Type == tikvrpc.CmdGet && req.GetRegionId() == rightID && inject.CompareAndSwap(true, false) {
					return regionErrorGetResp(&errorpb.Error{RegionNotFound: &errorpb.RegionNotFound{RegionId: rightID}})
				}
				return nil
			},
		}
	}, nil, 0)
	require.NoError(t, err)
	defer store.Close()

	storeIDs, peerIDs, leftID, _ := mocktikv.BootstrapWithMultiStores(cluster, 3)
	bo := NewBackofferWithVars(context.Background(), 5000, nil)
	oldLeft, err := store.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)

	rightPeers := cluster.AllocIDs(3)
	rightID = cluster.AllocID()
	cluster.Split(leftID, rightID, []byte("m"), rightPeers, rightPeers[0])
	cluster.ChangeLeader(leftID, peerIDs[1])
	store.GetRegionCache().InvalidateCachedRegion(oldLeft.Region)
	left, err := store.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)
	right, err := store.GetRegionCache().LocateKey(bo, []byte("z"))
	require.NoError(t, err)
	require.Equal(t, leftID, left.Region.GetID())
	require.Equal(t, rightID, right.Region.GetID())
	require.Equal(t, peerIDs[1], store.GetRegionCache().GetCachedRegionWithRLock(left.Region).GetLeaderPeerID())
	require.Equal(t, rightPeers[0], store.GetRegionCache().GetCachedRegionWithRLock(right.Region).GetLeaderPeerID())

	failed := store.RefreshStoreCache(context.Background(), storeIDs[0])
	require.False(t, failed.Ready, "injected RegionNotFound must leave the right region unresolved: %+v", failed)
	require.Greater(t, failed.Failed, 0)

	cluster.Merge(leftID, rightID)
	done := store.RefreshStoreCache(context.Background(), storeIDs[0])
	require.True(t, done.Ready, "deleted region should resolve through merged replacement: %+v", done)
	require.Equal(t, 0, done.Remaining)
	require.Equal(t, 0, done.Failed)
	merged, err := store.GetRegionCache().LocateKey(bo, []byte("z"))
	require.NoError(t, err)
	require.Equal(t, leftID, merged.Region.GetID(), "merged range should replace deleted region")
	require.Empty(t, merged.EndKey, "merged replacement should cover the original tail")
	require.Equal(t, peerIDs[1], store.GetRegionCache().GetCachedRegionWithRLock(merged.Region).GetLeaderPeerID())
}

func TestStoreCacheRefreshSplitRightHalfStaysThenConverges(t *testing.T) {
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	store, err := NewTestTiKVStore(client, pdClient, nil, nil, 0)
	require.NoError(t, err)
	defer store.Close()

	storeIDs, peers, regionID, _ := mocktikv.BootstrapWithMultiStores(cluster, 3)
	bo := NewBackofferWithVars(context.Background(), 5000, nil)
	old, err := store.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)
	require.False(t, store.RefreshStoreCache(context.Background(), storeIDs[0]).Ready)

	rightPeers := cluster.AllocIDs(3)
	rightID := cluster.AllocID()
	cluster.Split(regionID, rightID, []byte("m"), rightPeers, rightPeers[0])
	cluster.ChangeLeader(regionID, peers[1])
	store.GetRegionCache().InvalidateCachedRegion(old.Region)
	stuck := store.RefreshStoreCache(context.Background(), storeIDs[0])
	require.False(t, stuck.Ready, "right sibling still on old store but parent failure was cleared: %+v", stuck)
	require.Greater(t, stuck.Failed, 0)

	cluster.ChangeLeader(rightID, rightPeers[1])
	done := store.RefreshStoreCache(context.Background(), storeIDs[0])
	require.Equal(t, 0, done.Remaining, "errors=%v updated=%d failed=%d scanned=%d", done.Errors, done.Updated, done.Failed, done.Scanned)
	require.Equal(t, 0, done.Failed)
	require.True(t, done.Ready, "after right half leaves the store, failed range must converge: %+v", done)
}

func TestStoreCacheRefreshManySplitsConverges(t *testing.T) {
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	store, err := NewTestTiKVStore(client, pdClient, nil, nil, 0)
	require.NoError(t, err)
	defer store.Close()

	storeIDs, peerIDs, regionID, _ := mocktikv.BootstrapWithMultiStores(cluster, 3)
	bo := NewBackofferWithVars(context.Background(), 5000, nil)
	loc, err := store.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)
	require.Greater(t, store.RefreshStoreCache(context.Background(), storeIDs[0]).Failed, 0)
	store.GetRegionCache().InvalidateCachedRegion(loc.Region)
	cluster.ChangeLeader(regionID, peerIDs[1])
	for i := 0; i < 129; i++ {
		rightID, peers := cluster.AllocID(), cluster.AllocIDs(3)
		cluster.Split(regionID, rightID, []byte(fmt.Sprintf("m%03d", i)), peers, peers[1])
		regionID = rightID
	}
	last := store.RefreshStoreCache(context.Background(), storeIDs[0])
	require.True(t, last.Ready, "one refresh must cover more than 128 regions: %+v", last)
	require.Zero(t, last.Remaining)
	require.Zero(t, last.Failed)
}

type refreshInspectPDClient struct {
	pd.Client
	onBatch func([]*router.Region, int)
}

func (c *refreshInspectPDClient) WithCallerComponent(caller.Component) pd.Client { return c }

func (c *refreshInspectPDClient) BatchScanRegions(ctx context.Context, ranges []router.KeyRange, limit int, opts ...opt.GetRegionOption) ([]*router.Region, error) {
	regions, err := c.Client.BatchScanRegions(ctx, ranges, limit, opts...)
	if err == nil && c.onBatch != nil {
		c.onBatch(regions, limit)
	}
	return regions, err
}

func TestStoreCacheRefreshRecoveryPacesBatches(t *testing.T) {
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	var calls []time.Time
	var limits []int
	inspected := &refreshInspectPDClient{Client: pdClient, onBatch: func(_ []*router.Region, limit int) {
		calls = append(calls, time.Now())
		limits = append(limits, limit)
	}}
	store, err := NewTestTiKVStore(client, inspected, nil, nil, 0)
	require.NoError(t, err)
	defer store.Close()

	storeIDs, peerIDs, regionID, _ := mocktikv.BootstrapWithMultiStores(cluster, 3)
	cluster.ChangeLeader(regionID, peerIDs[1])
	for i := 0; i < 2*storeCacheRefreshRecoverMaxSpans; i++ {
		rightID, peers := cluster.AllocID(), cluster.AllocIDs(3)
		cluster.Split(regionID, rightID, []byte(fmt.Sprintf("m%03d", i)), peers, peers[1])
		regionID = rightID
	}

	require.True(t, store.locateFailedRange(context.Background(), nil, nil))
	require.Len(t, calls, 3, "257 regions require three bounded batches")
	for i, limit := range limits {
		require.Equal(t, storeCacheRefreshRecoverMaxSpans, limit)
		if i > 0 {
			require.GreaterOrEqual(t, calls[i].Sub(calls[i-1]), storeCacheRefreshRecoverInterval)
		}
	}
	require.True(t, store.GetRegionCache().IsWorkStoreRangeResolved(nil, nil, storeIDs[0]))
}

func TestStoreCacheRefreshRecoveryCancelsBetweenBatches(t *testing.T) {
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	var calls int
	inspected := &refreshInspectPDClient{Client: pdClient, onBatch: func(_ []*router.Region, _ int) { calls++ }}
	store, err := NewTestTiKVStore(client, inspected, nil, nil, 0)
	require.NoError(t, err)
	defer store.Close()

	storeIDs, peerIDs, regionID, _ := mocktikv.BootstrapWithMultiStores(cluster, 3)
	cluster.ChangeLeader(regionID, peerIDs[1])
	for i := 0; i < storeCacheRefreshRecoverMaxSpans; i++ {
		rightID, peers := cluster.AllocID(), cluster.AllocIDs(3)
		cluster.Split(regionID, rightID, []byte(fmt.Sprintf("m%03d", i)), peers, peers[1])
		regionID = rightID
	}
	ctx, cancel := context.WithTimeout(context.Background(), storeCacheRefreshRecoverInterval/2)
	defer cancel()
	require.True(t, store.locateFailedRange(ctx, nil, nil), "the first batch makes partial progress")
	require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
	require.Equal(t, 1, calls, "cancellation during pacing must prevent the next batch")
	_, complete, resolved := store.GetRegionCache().WorkStoreRangeStatus(nil, nil, storeIDs[0])
	require.False(t, complete)
	require.False(t, resolved, "partial coverage must stay unresolved")
}

func TestStoreCacheRefreshRecoveryKeepsRegionsWithoutPDLeader(t *testing.T) {
	for _, leader := range []*metapb.Peer{nil, {}} {
		t.Run(fmt.Sprintf("leader=%v", leader), func(t *testing.T) {
			client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
			require.NoError(t, err)
			inspected := &refreshInspectPDClient{Client: pdClient, onBatch: func(regions []*router.Region, _ int) {
				if len(regions) > 0 {
					regions[0].Leader = leader
				}
			}}
			store, err := NewTestTiKVStore(client, inspected, nil, nil, 0)
			require.NoError(t, err)
			defer store.Close()

			storeIDs, _, regionID, _ := mocktikv.BootstrapWithMultiStores(cluster, 3)
			rightID, peers := cluster.AllocID(), cluster.AllocIDs(3)
			cluster.Split(regionID, rightID, []byte("m"), peers, peers[1])
			require.True(t, store.locateFailedRange(context.Background(), nil, nil))
			_, complete, resolved := store.GetRegionCache().WorkStoreRangeStatus(nil, nil, storeIDs[0])
			require.True(t, complete, "PD metadata without a leader must not leave a cache hole")
			require.False(t, resolved, "the first region still works on the old store")
			require.Equal(t, 1, store.GetRegionCache().CountWorkStoreMatches(storeIDs[0]))
		})
	}
}

func TestStoreCacheRefreshRecoverGoneCancelled(t *testing.T) {
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	store, err := NewTestTiKVStore(client, pdClient, nil, nil, 0)
	require.NoError(t, err)
	defer store.Close()

	storeIDs, _, _, _ := mocktikv.BootstrapWithMultiStores(cluster, 3)
	bo := NewBackofferWithVars(context.Background(), 5000, nil)
	loc, err := store.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)
	require.False(t, store.RefreshStoreCache(context.Background(), storeIDs[0]).Ready)
	store.GetRegionCache().InvalidateCachedRegion(loc.Region)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	extra, _ := store.recoverGoneUnresolved(ctx, storeIDs[0], map[locate.RegionVerID]struct{}{})
	require.Empty(t, extra)
	status := store.GetStoreCacheStatus(storeIDs[0])
	require.Greater(t, status.Failed, 0)
	require.False(t, status.Ready)
}

func TestStoreCacheStatusReadDoesNotCreateTasks(t *testing.T) {
	client, _, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	store, err := NewTestTiKVStore(client, pdClient, nil, nil, 0)
	require.NoError(t, err)
	defer store.Close()
	for id := uint64(1); id <= 1000; id++ {
		store.GetStoreCacheStatus(id)
	}
	count := 0
	store.refreshTasks.Range(func(_, _ any) bool {
		count++
		return true
	})
	require.Zero(t, count, "read-only status queries created permanent task entries")
}

func TestStoreCacheRefreshWaiterGetsOwnRound(t *testing.T) {
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	started := make(chan struct{})
	release := make(chan struct{})
	store, err := NewTestTiKVStore(client, pdClient, func(c Client) Client {
		return &refreshInterceptClient{
			Client: c,
			onGet: func() {
				select {
				case <-started:
				default:
					close(started)
				}
				<-release
			},
		}
	}, nil, 0)
	require.NoError(t, err)
	defer store.Close()

	storeIDs, peerIDs, regionID, _ := mocktikv.BootstrapWithMultiStores(cluster, 3)
	bo := NewBackofferWithVars(context.Background(), 5000, nil)
	_, err = store.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)

	firstCh := make(chan StoreCacheRefreshResult, 1)
	waitCh := make(chan StoreCacheRefreshResult, 1)
	go func() { firstCh <- store.RefreshStoreCache(context.Background(), storeIDs[0]) }()
	<-started
	go func() { waitCh <- store.RefreshStoreCache(context.Background(), storeIDs[0]) }()
	time.Sleep(20 * time.Millisecond)
	close(release)
	first := <-firstCh
	cluster.ChangeLeader(regionID, peerIDs[1])
	second := store.RefreshStoreCache(context.Background(), storeIDs[0])
	waited := <-waitCh
	require.Equal(t, first.Failed, waited.Failed)
	require.Equal(t, first.Ready, waited.Ready)
	require.NotEqual(t, first.Ready, second.Ready)
}

func TestStoreCacheRefreshRetainsUnrelatedFailure(t *testing.T) {
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	store, err := NewTestTiKVStore(client, pdClient, nil, nil, 0)
	require.NoError(t, err)
	defer store.Close()

	storeIDs, _, regionID, _ := mocktikv.BootstrapWithMultiStores(cluster, 3)
	otherRegionID := cluster.AllocID()
	otherPeers := cluster.AllocIDs(3)
	cluster.Split(regionID, otherRegionID, []byte("m"), otherPeers, otherPeers[0])

	bo := NewBackofferWithVars(context.Background(), 5000, nil)
	oldLoc, err := store.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)
	previous := store.RefreshStoreCache(context.Background(), storeIDs[0])
	require.Greater(t, previous.Failed, 0)
	require.False(t, previous.Ready)

	store.GetRegionCache().InvalidateCachedRegion(oldLoc.Region)
	_, err = store.GetRegionCache().LocateKey(bo, []byte("z"))
	require.NoError(t, err)
	cluster.ChangeLeader(otherRegionID, otherPeers[1])
	result := store.RefreshStoreCache(context.Background(), storeIDs[0])
	require.False(t, result.Ready, "unresolved prior failure lost: %+v", result)
	require.Greater(t, result.Failed, 0)
	status := store.GetStoreCacheStatus(storeIDs[0])
	require.Greater(t, status.Failed, 0)
	require.False(t, status.Ready)
}

func TestStoreCacheRefreshCloseRefusesAndCancels(t *testing.T) {
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	started := make(chan struct{})
	store, err := NewTestTiKVStore(client, pdClient, func(c Client) Client {
		return &refreshInterceptClient{
			Client: c,
			onGet: func() {
				select {
				case <-started:
				default:
					close(started)
				}
				time.Sleep(50 * time.Millisecond)
			},
		}
	}, nil, 0)
	require.NoError(t, err)

	storeIDs, _, _, _ := mocktikv.BootstrapWithMultiStores(cluster, 3)
	bo := NewBackofferWithVars(context.Background(), 5000, nil)
	_, err = store.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)

	done := make(chan StoreCacheRefreshResult, 1)
	go func() {
		done <- store.RefreshStoreCache(context.Background(), storeIDs[0])
	}()
	<-started
	require.NoError(t, store.Close())
	res := <-done
	require.False(t, res.Ready)
	closed := store.RefreshStoreCache(context.Background(), storeIDs[0])
	require.Equal(t, []string{"store is closed"}, closed.Errors)
}

func TestStoreCacheRefreshKeepsFailureAfterCacheTTL(t *testing.T) {
	SetRegionCacheTTLWithJitter(1, 0)
	t.Cleanup(func() { SetRegionCacheTTLWithJitter(600, 60) })

	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	store, err := NewTestTiKVStore(client, pdClient, nil, nil, 0)
	require.NoError(t, err)
	defer store.Close()

	storeIDs, _, _, _ := mocktikv.BootstrapWithMultiStores(cluster, 3)
	bo := NewBackofferWithVars(context.Background(), 5000, nil)
	_, err = store.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)

	res := store.RefreshStoreCache(context.Background(), storeIDs[0])
	require.False(t, res.Ready)
	require.Greater(t, res.Failed, 0)

	time.Sleep(1200 * time.Millisecond)
	status := store.GetStoreCacheStatus(storeIDs[0])
	require.Greater(t, status.Failed, 0, "TTL expiry must not report refresh ready: %+v", status)
	require.False(t, status.Ready)
}

func TestStoreCacheRefreshRetriesAfterCacheTTLAndConverges(t *testing.T) {
	SetRegionCacheTTLWithJitter(1, 0)
	t.Cleanup(func() { SetRegionCacheTTLWithJitter(600, 60) })

	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	store, err := NewTestTiKVStore(client, pdClient, nil, nil, 0)
	require.NoError(t, err)
	defer store.Close()

	storeIDs, peerIDs, regionID, _ := mocktikv.BootstrapWithMultiStores(cluster, 3)
	bo := NewBackofferWithVars(context.Background(), 5000, nil)
	loc, err := store.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)
	first := store.RefreshStoreCache(context.Background(), storeIDs[0])
	require.False(t, first.Ready)
	require.Greater(t, first.Failed, 0)

	time.Sleep(1200 * time.Millisecond)
	status := store.GetStoreCacheStatus(storeIDs[0])
	require.Greater(t, status.Failed, 0)
	require.False(t, status.Ready)

	store.GetRegionCache().InvalidateCachedRegion(loc.Region)
	cluster.ChangeLeader(regionID, peerIDs[1])
	second := store.RefreshStoreCache(context.Background(), storeIDs[0])
	require.Equal(t, 0, second.Remaining, "errors=%v updated=%d failed=%d scanned=%d", second.Errors, second.Updated, second.Failed, second.Scanned)
	require.Equal(t, 0, second.Failed)
	require.True(t, second.Ready, "expired failure must be retried and converge: %+v", second)
}

func TestStoreCacheRefreshResetClearsFailure(t *testing.T) {
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	store, err := NewTestTiKVStore(client, pdClient, nil, nil, 0)
	require.NoError(t, err)
	defer store.Close()

	storeIDs, _, _, _ := mocktikv.BootstrapWithMultiStores(cluster, 3)
	bo := NewBackofferWithVars(context.Background(), 5000, nil)
	loc, err := store.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)

	res := store.RefreshStoreCache(context.Background(), storeIDs[0])
	require.False(t, res.Ready)
	require.Greater(t, res.Failed, 0)

	store.GetRegionCache().InvalidateCachedRegion(loc.Region)
	require.NoError(t, store.ResetStoreCacheRefresh(storeIDs[0]))
	status := store.GetStoreCacheStatus(storeIDs[0])
	require.Equal(t, 0, status.Failed)
	require.True(t, status.Ready)
	n := 0
	store.refreshTasks.Range(func(_, _ any) bool {
		n++
		return true
	})
	require.Zero(t, n)
}

func TestStoreCacheRefreshResetBusyLeavesRunningJob(t *testing.T) {
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	started := make(chan struct{})
	release := make(chan struct{})
	var inFlight atomic.Int64
	store, err := NewTestTiKVStore(client, pdClient, func(c Client) Client {
		return &refreshInterceptClient{
			Client: c,
			onGet: func() {
				inFlight.Add(1)
				select {
				case <-started:
				default:
					close(started)
				}
				<-release
				inFlight.Add(-1)
			},
		}
	}, nil, 0)
	require.NoError(t, err)
	defer store.Close()

	storeIDs, _, _, _ := mocktikv.BootstrapWithMultiStores(cluster, 3)
	bo := NewBackofferWithVars(context.Background(), 5000, nil)
	_, err = store.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)

	done := make(chan StoreCacheRefreshResult, 1)
	go func() {
		done <- store.RefreshStoreCache(context.Background(), storeIDs[0])
	}()
	<-started
	errCh := make(chan error, 1)
	go func() {
		errCh <- store.ResetStoreCacheRefresh(storeIDs[0])
	}()
	select {
	case err := <-errCh:
		require.ErrorIs(t, err, ErrStoreCacheRefreshBusy)
	case <-time.After(time.Second):
		t.Fatal("reset waited on the running refresh")
	}
	require.Equal(t, int64(1), inFlight.Load())
	close(release)
	res := <-done
	require.False(t, res.Ready)
	require.Greater(t, res.Failed, 0)
}

func TestStoreCacheRefreshCancelledWaiterDoesNotReset(t *testing.T) {
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	started := make(chan struct{})
	release := make(chan struct{})
	store, err := NewTestTiKVStore(client, pdClient, func(c Client) Client {
		return &refreshInterceptClient{
			Client: c,
			onGet: func() {
				select {
				case <-started:
				default:
					close(started)
				}
				<-release
			},
		}
	}, nil, 0)
	require.NoError(t, err)
	defer store.Close()

	storeIDs, _, _, _ := mocktikv.BootstrapWithMultiStores(cluster, 3)
	bo := NewBackofferWithVars(context.Background(), 5000, nil)
	_, err = store.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)

	done := make(chan StoreCacheRefreshResult, 1)
	go func() {
		done <- store.RefreshStoreCache(context.Background(), storeIDs[0])
	}()
	<-started
	ctx, cancel := context.WithCancel(context.Background())
	waitDone := make(chan StoreCacheRefreshResult, 1)
	go func() {
		waitDone <- store.RefreshStoreCache(ctx, storeIDs[0])
	}()
	time.Sleep(20 * time.Millisecond)
	cancel()
	waited := <-waitDone
	require.False(t, waited.Ready)
	require.Contains(t, waited.Errors, context.Canceled.Error())
	require.ErrorIs(t, store.ResetStoreCacheRefresh(storeIDs[0]), ErrStoreCacheRefreshBusy)
	close(release)
	<-done
}

func TestStoreCacheRefreshReloadsWhenNotLeaderPeerMissing(t *testing.T) {
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	var first atomic.Bool
	first.Store(true)
	var newPeer, newStore uint64
	kvstore, err := NewTestTiKVStore(client, pdClient, func(c Client) Client {
		return &refreshInterceptClient{
			Client: c,
			getResp: func(req *tikvrpc.Request) *tikvrpc.Response {
				if req.Type != tikvrpc.CmdGet || newPeer == 0 || !first.CompareAndSwap(true, false) {
					return nil
				}
				return notLeaderGetResp(&metapb.Peer{Id: newPeer, StoreId: newStore})
			},
		}
	}, nil, 0)
	require.NoError(t, err)
	defer kvstore.Close()

	storeIDs, _, regionID, _ := mocktikv.BootstrapWithMultiStores(cluster, 3)
	bo := NewBackofferWithVars(context.Background(), 5000, nil)
	loc, err := kvstore.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)
	require.Equal(t, storeIDs[0], kvstore.GetRegionCache().GetCachedRegionWithRLock(loc.Region).GetLeaderStoreID())

	newStore = cluster.AllocID()
	cluster.AddStore(newStore, "store-new")
	newPeer = cluster.AllocID()
	cluster.AddPeer(regionID, newStore, newPeer)
	cluster.ChangeLeader(regionID, newPeer)

	res := kvstore.RefreshStoreCache(context.Background(), storeIDs[0])
	require.Equal(t, 0, res.Remaining, "errors=%v", res.Errors)
	require.Equal(t, 0, res.Failed)
	require.True(t, res.Ready)
	fresh, err := kvstore.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)
	require.Equal(t, newStore, kvstore.GetRegionCache().GetCachedRegionWithRLock(fresh.Region).GetLeaderStoreID())
}

func TestStoreCacheRefreshReloadsAfterRegionError(t *testing.T) {
	for name, makeError := range map[string]func() *errorpb.Error{
		"epoch-not-match": func() *errorpb.Error {
			return &errorpb.Error{EpochNotMatch: &errorpb.EpochNotMatch{}}
		},
		"region-not-found": func() *errorpb.Error {
			return &errorpb.Error{RegionNotFound: &errorpb.RegionNotFound{}}
		},
		"key-not-in-region": func() *errorpb.Error {
			return &errorpb.Error{KeyNotInRegion: &errorpb.KeyNotInRegion{}}
		},
		"mismatch-peer-id": func() *errorpb.Error {
			return &errorpb.Error{MismatchPeerId: &errorpb.MismatchPeerId{}}
		},
		"is-witness": func() *errorpb.Error {
			return &errorpb.Error{IsWitness: &errorpb.IsWitness{}}
		},
	} {
		t.Run(name, func(t *testing.T) {
			client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
			require.NoError(t, err)
			var first atomic.Bool
			first.Store(true)
			store, err := NewTestTiKVStore(client, pdClient, func(c Client) Client {
				return &refreshInterceptClient{
					Client: c,
					getResp: func(req *tikvrpc.Request) *tikvrpc.Response {
						if req.Type == tikvrpc.CmdGet && first.CompareAndSwap(true, false) {
							return regionErrorGetResp(makeError())
						}
						return nil
					},
				}
			}, nil, 0)
			require.NoError(t, err)
			defer store.Close()

			storeIDs, peerIDs, regionID, _ := mocktikv.BootstrapWithMultiStores(cluster, 3)
			bo := NewBackofferWithVars(context.Background(), 5000, nil)
			loc, err := store.GetRegionCache().LocateKey(bo, []byte("a"))
			require.NoError(t, err)
			childPeers := cluster.AllocIDs(3)
			childID := cluster.AllocID()
			cluster.Split(regionID, childID, []byte("m"), childPeers, childPeers[1])
			cluster.ChangeLeader(regionID, peerIDs[1])

			result := store.RefreshStoreCache(context.Background(), storeIDs[0])
			require.True(t, result.Ready, "region=%s errors=%v remaining=%d failed=%d", loc.Region, result.Errors, result.Remaining, result.Failed)
			require.Equal(t, 0, result.Remaining)
			require.Equal(t, 0, result.Failed)
		})
	}
}

func TestStoreCacheRefreshKeepsFailureIfPeerStillMissingAfterReload(t *testing.T) {
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	kvstore, err := NewTestTiKVStore(client, pdClient, func(c Client) Client {
		return &refreshInterceptClient{
			Client: c,
			getResp: func(req *tikvrpc.Request) *tikvrpc.Response {
				if req.Type != tikvrpc.CmdGet {
					return nil
				}
				return notLeaderGetResp(&metapb.Peer{Id: 99999, StoreId: 99999})
			},
		}
	}, nil, 0)
	require.NoError(t, err)
	defer kvstore.Close()

	storeIDs, _, _, _ := mocktikv.BootstrapWithMultiStores(cluster, 3)
	bo := NewBackofferWithVars(context.Background(), 5000, nil)
	_, err = kvstore.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)

	res := kvstore.RefreshStoreCache(context.Background(), storeIDs[0])
	require.False(t, res.Ready)
	require.Greater(t, res.Failed, 0)
	require.Greater(t, res.Remaining, 0)
	joined := fmt.Sprintf("%v", res.Errors)
	require.Contains(t, joined, "class=new_leader_peer_not_in_cache")
	require.Contains(t, joined, "not_leader_peer=99999")
	require.Contains(t, joined, "region=")
	require.Contains(t, joined, "store=")
	require.Contains(t, joined, "peers=")
}

func TestStoreCacheRefreshDoesNotApplyStaleNotLeaderAfterReload(t *testing.T) {
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	storeIDs, peerIDs, regionID, _ := mocktikv.BootstrapWithMultiStores(cluster, 3)
	var kvstore *KVStore
	kvstore, err = NewTestTiKVStore(client, pdClient, func(c Client) Client {
		return &refreshInterceptClient{
			Client: c,
			onGet: func() {
				cluster.ChangeLeader(regionID, peerIDs[1])
				bo := NewBackofferWithVars(context.Background(), 5000, nil)
				_, _ = kvstore.GetRegionCache().LocateKey(bo, []byte("a"))
			},
			getResp: func(req *tikvrpc.Request) *tikvrpc.Response {
				if req.Type != tikvrpc.CmdGet {
					return nil
				}
				return notLeaderGetResp(&metapb.Peer{Id: 99999, StoreId: 99999})
			},
		}
	}, nil, 0)
	require.NoError(t, err)
	defer kvstore.Close()

	bo := NewBackofferWithVars(context.Background(), 5000, nil)
	loc, err := kvstore.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)
	require.Equal(t, storeIDs[0], kvstore.GetRegionCache().GetCachedRegionWithRLock(loc.Region).GetLeaderStoreID())

	res := kvstore.RefreshStoreCache(context.Background(), storeIDs[0])
	require.True(t, res.Ready, "errors=%v remaining=%d failed=%d", res.Errors, res.Remaining, res.Failed)
	fresh, err := kvstore.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)
	cached := kvstore.GetRegionCache().GetCachedRegionWithRLock(fresh.Region)
	require.NotNil(t, cached)
	require.Equal(t, storeIDs[1], cached.GetLeaderStoreID())
	require.NotEqual(t, uint64(99999), cached.GetLeaderPeerID())
}

func notLeaderGetResp(leader *metapb.Peer) *tikvrpc.Response {
	return &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{RegionError: &errorpb.Error{
		NotLeader: &errorpb.NotLeader{Leader: leader},
	}}}
}

func regionErrorGetResp(err *errorpb.Error) *tikvrpc.Response {
	return &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{RegionError: err}}
}

type refreshInterceptClient struct {
	Client
	onGet   func()
	onReq   func(req *tikvrpc.Request)
	getResp func(req *tikvrpc.Request) *tikvrpc.Response
}

func (c *refreshInterceptClient) SendRequest(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
	if req.Type == tikvrpc.CmdGet && c.onReq != nil {
		c.onReq(req)
	}
	if req.Type == tikvrpc.CmdGet && c.onGet != nil {
		c.onGet()
	}
	if req.Type == tikvrpc.CmdGet && c.getResp != nil {
		if resp := c.getResp(req); resp != nil {
			return resp, nil
		}
	}
	return c.Client.SendRequest(ctx, addr, req, timeout)
}
