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
// https://github.com/pingcap/tidb/tree/cc5e161ac06827589c4966674597c137cc9e809c/store/tikv/locate/region_cache_test.go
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

package locate

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"unsafe"

	"github.com/gogo/protobuf/proto"
	pingcaperrors "github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/errorpb"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"github.com/tikv/client-go/v2/config/retry"
	tikverr "github.com/tikv/client-go/v2/error"
	"github.com/tikv/client-go/v2/internal/apicodec"
	"github.com/tikv/client-go/v2/internal/logutil"
	"github.com/tikv/client-go/v2/internal/mockstore/mocktikv"
	"github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/oracle"
	"github.com/tikv/client-go/v2/tikvrpc"
	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/clients/router"
	"github.com/tikv/pd/client/opt"
	uatomic "go.uber.org/atomic"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

type inspectedPDClient struct {
	pd.Client
	getRegion        func(ctx context.Context, cli pd.Client, key []byte, opts ...opt.GetRegionOption) (*router.Region, error)
	getRegionByID    func(ctx context.Context, cli pd.Client, id uint64, opts ...opt.GetRegionOption) (*router.Region, error)
	batchScanRegions func(ctx context.Context, keyRanges []router.KeyRange, limit int, opts ...opt.GetRegionOption) ([]*router.Region, error)
}

func (c *inspectedPDClient) GetRegion(ctx context.Context, key []byte, opts ...opt.GetRegionOption) (*router.Region, error) {
	if c.getRegion != nil {
		return c.getRegion(ctx, c.Client, key, opts...)
	}
	return c.Client.GetRegion(ctx, key, opts...)
}

func (c *inspectedPDClient) GetRegionByID(ctx context.Context, id uint64, opts ...opt.GetRegionOption) (*router.Region, error) {
	if c.getRegionByID != nil {
		return c.getRegionByID(ctx, c.Client, id, opts...)
	}
	return c.Client.GetRegionByID(ctx, id, opts...)
}

func (c *inspectedPDClient) BatchScanRegions(ctx context.Context, keyRanges []router.KeyRange, limit int, opts ...opt.GetRegionOption) ([]*router.Region, error) {
	if c.batchScanRegions != nil {
		return c.batchScanRegions(ctx, keyRanges, limit, opts...)
	}
	return c.Client.BatchScanRegions(ctx, keyRanges, limit, opts...)
}

func TestBackgroundRunner(t *testing.T) {
	t.Run("ShutdownWait", func(t *testing.T) {
		dur := 100 * time.Millisecond
		r := newBackgroundRunner(context.Background())
		r.run(func(ctx context.Context) {
			time.Sleep(dur)
		})
		start := time.Now()
		r.shutdown(true)
		require.True(t, time.Since(start) >= dur)
	})

	t.Run("ShutdownNoWait", func(t *testing.T) {
		dur := 100 * time.Millisecond
		done := make(chan struct{})
		r := newBackgroundRunner(context.Background())
		r.run(func(ctx context.Context) {
			select {
			case <-ctx.Done():
				close(done)
			case <-time.After(dur):
				require.Fail(t, "run should be canceled by shutdown")
			}
		})
		r.shutdown(false)
		<-done
	})

	t.Run("RunAfterShutdown", func(t *testing.T) {
		var called atomic.Bool
		r := newBackgroundRunner(context.Background())
		r.shutdown(false)
		r.run(func(ctx context.Context) {
			called.Store(true)
		})
		require.False(t, called.Load())
		r.schedule(until(func() bool {
			called.Store(true)
			return true
		}), time.Second)
		require.False(t, called.Load())
		r.scheduleWithTrigger(until(func() bool {
			called.Store(true)
			return true
		}), time.Second, make(chan struct{}))
		require.False(t, called.Load())
	})

	t.Run("Schedule", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var (
				done     = make(chan struct{})
				interval = 20 * time.Millisecond
				history  = make([]time.Time, 0, 3)
				start    = time.Now()
			)
			r := newBackgroundRunner(context.Background())
			r.schedule(func(_ context.Context, t time.Time) bool {
				history = append(history, t)
				if len(history) == 3 {
					close(done)
					return true
				}
				return false
			}, interval)
			<-done
			require.Equal(t, 3, len(history))
			for i := range history {
				require.Equal(t, interval*time.Duration(i+1), history[i].Sub(start))
			}

			history = history[:0]
			start = time.Now()
			r.schedule(func(ctx context.Context, t time.Time) bool {
				history = append(history, t)
				return false
			}, interval)
			time.Sleep(interval * 3)
			synctest.Wait()
			r.shutdown(true)
			require.Equal(t, 3, len(history))
			for i := range history {
				require.Equal(t, interval*time.Duration(i+1), history[i].Sub(start))
			}
		})
	})

	t.Run("ScheduleWithTrigger", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const interval = 20 * time.Millisecond
			trigger := make(chan struct{})
			r := newBackgroundRunner(context.Background())

			var (
				done    = make(chan struct{})
				history = make([]time.Time, 0, 3)
				start   = time.Now()
			)

			r.scheduleWithTrigger(func(ctx context.Context, at time.Time) bool {
				history = append(history, at)
				if len(history) == 3 {
					close(done)
					return true
				}
				return false
			}, interval, trigger)

			trigger <- struct{}{}
			synctest.Wait()
			time.Sleep(interval + interval/2)
			synctest.Wait()
			trigger <- struct{}{}
			<-done

			require.Len(t, history, 3)
			require.True(t, history[0].IsZero())
			require.Equal(t, interval, history[1].Sub(start))
			require.True(t, history[2].IsZero())

			history = history[:0]
			start = time.Now()
			r.scheduleWithTrigger(func(ctx context.Context, at time.Time) bool {
				history = append(history, at)
				return false
			}, interval, trigger)

			trigger <- struct{}{}
			trigger <- struct{}{}
			close(trigger)
			time.Sleep(interval + interval/2)
			synctest.Wait()
			r.shutdown(true)

			require.Len(t, history, 3)
			require.True(t, history[0].IsZero())
			require.True(t, history[1].IsZero())
			require.Equal(t, interval, history[2].Sub(start))
		})
	})
}

func TestRegionCache(t *testing.T) {
	suite.Run(t, new(testRegionCacheSuite))
}

type testRegionCacheSuite struct {
	suite.Suite
	mvccStore mocktikv.MVCCStore
	cluster   *mocktikv.Cluster
	store1    uint64 // store1 is leader
	store2    uint64 // store2 is follower
	peer1     uint64 // peer1 is leader
	peer2     uint64 // peer2 is follower
	region1   uint64
	cache     *RegionCache
	bo        *retry.Backoffer
	onClosed  func()
}

func (s *testRegionCacheSuite) SetupTest() {
	s.mvccStore = mocktikv.MustNewMVCCStore()
	s.cluster = mocktikv.NewCluster(s.mvccStore)
	storeIDs, peerIDs, regionID, _ := mocktikv.BootstrapWithMultiStores(s.cluster, 2)
	s.region1 = regionID
	s.store1 = storeIDs[0]
	s.store2 = storeIDs[1]
	s.peer1 = peerIDs[0]
	s.peer2 = peerIDs[1]
	pdCli := &CodecPDClient{mocktikv.NewPDClient(s.cluster), apicodec.NewCodecV1(apicodec.ModeTxn)}
	s.cache = NewRegionCache(pdCli)
	s.bo = retry.NewBackofferWithVars(context.Background(), 5000, nil)

	s.NoError(failpoint.Enable("tikvclient/doNotRecoverStoreHealthCheckPanic", "return"))
}

func (s *testRegionCacheSuite) TearDownTest() {
	s.cache.Close()
	s.mvccStore.Close()
	if s.onClosed != nil {
		s.onClosed()
	}

	s.NoError(failpoint.Disable("tikvclient/doNotRecoverStoreHealthCheckPanic"))
}

func (s *testRegionCacheSuite) storeAddr(id uint64) string {
	return fmt.Sprintf("store%d", id)
}

func (s *testRegionCacheSuite) checkCache(len int) {
	ts := time.Now().Unix()
	s.Equal(validRegions(s.cache.mu.regions, ts), len)
	s.Equal(validRegionsSearchedByVersions(s.cache.mu.latestVersions, s.cache.mu.regions, ts), len)
	s.Equal(s.cache.mu.sorted.ValidRegionsInBtree(ts), len)
}

func validRegionsSearchedByVersions(
	versions map[uint64]RegionVerID,
	regions map[RegionVerID]*Region,
	ts int64,
) (count int) {
	for _, ver := range versions {
		region, ok := regions[ver]
		if !ok || !region.checkRegionCacheTTL(ts) {
			continue
		}
		count++
	}
	return
}

func validRegions(regions map[RegionVerID]*Region, ts int64) (len int) {
	for _, region := range regions {
		if !region.checkRegionCacheTTL(ts) {
			continue
		}
		len++
	}
	return
}

func (s *testRegionCacheSuite) getRegion(key []byte) *Region {
	_, err := s.cache.LocateKey(s.bo, key)
	s.Nil(err)
	r, expired := s.cache.searchCachedRegionByKey(key, false)
	s.False(expired)
	s.NotNil(r)
	return r
}

func (s *testRegionCacheSuite) getRegionWithEndKey(key []byte) *Region {
	_, err := s.cache.LocateEndKey(s.bo, key)
	s.Nil(err)
	r, expired := s.cache.searchCachedRegionByKey(key, true)
	s.False(expired)
	s.NotNil(r)
	return r
}

func (s *testRegionCacheSuite) getAddr(key []byte, replicaRead kv.ReplicaReadType, seed uint32) string {
	loc, err := s.cache.LocateKey(s.bo, key)
	s.Nil(err)
	ctx, err := s.cache.GetTiKVRPCContext(s.bo, loc.Region, replicaRead, seed)
	s.Nil(err)
	if ctx == nil {
		return ""
	}
	return ctx.Addr
}

func (s *testRegionCacheSuite) TestStoreLabels() {
	s.NoError(failpoint.Enable("tikvclient/mustLeader", `return`))
	s.T().Cleanup(func() {
		s.NoError(failpoint.Disable("tikvclient/mustLeader"))
	})
	testcases := []struct {
		storeID uint64
	}{
		{
			storeID: s.store1,
		},
		{
			storeID: s.store2,
		},
	}
	for _, testcase := range testcases {
		s.T().Log(testcase.storeID)
		store := s.cache.stores.getOrInsertDefault(testcase.storeID)
		_, err := store.initResolve(s.bo, s.cache.stores)
		s.Nil(err)
		labels := []*metapb.StoreLabel{
			{
				Key:   "id",
				Value: fmt.Sprintf("%v", testcase.storeID),
			},
		}
		stores := s.cache.stores.filter(nil, func(s *Store) bool { return s.IsLabelsMatch(labels) })
		s.Equal(len(stores), 1)
		s.Equal(stores[0].GetLabels(), labels)
	}
}

func (s *testRegionCacheSuite) TestSimple() {
	seed := rand.Uint32()
	r := s.getRegion([]byte("a"))
	s.NotNil(r)
	s.Equal(r.GetID(), s.region1)
	s.Equal(s.getAddr([]byte("a"), kv.ReplicaReadLeader, 0), s.storeAddr(s.store1))
	s.Equal(s.getAddr([]byte("a"), kv.ReplicaReadFollower, seed), s.storeAddr(s.store2))
	s.checkCache(1)
	s.Equal(r.GetMeta(), r.meta)
	s.Equal(r.GetLeaderPeerID(), r.meta.Peers[r.getStore().workTiKVIdx].Id)
	s.cache.mu.regions[r.VerID()].ttl = 0
	var expired bool
	r, expired = s.cache.searchCachedRegionByKey([]byte("a"), true)
	s.True(expired)
	s.NotNil(r)
}

// TestResolveStateTransition verifies store's resolve state transition. For example,
// a newly added store is in unresolved state and will be resolved soon if it's an up store,
// or in tombstone state if it's a tombstone.
func (s *testRegionCacheSuite) TestResolveStateTransition() {
	cache := s.cache
	bo := retry.NewNoopBackoff(context.Background())

	// Check resolving normal stores. The resolve state should be resolved.
	for _, storeMeta := range s.cluster.GetAllStores() {
		store := cache.stores.getOrInsertDefault(storeMeta.GetId())
		s.Equal(store.getResolveState(), unresolved)
		addr, err := store.initResolve(bo, cache.stores)
		s.Nil(err)
		s.Equal(addr, storeMeta.GetAddress())
		s.Equal(store.getResolveState(), resolved)
	}

	waitResolve := func(s *Store) {
		for i := 0; i < 10; i++ {
			if s.getResolveState() != needCheck {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
	}

	// Mark the store needCheck. The resolve state should be resolved soon.
	store := cache.stores.getOrInsertDefault(s.store1)
	cache.stores.markStoreNeedCheck(store)
	waitResolve(store)
	s.Equal(store.getResolveState(), resolved)

	// Mark the store needCheck and it becomes a tombstone. The resolve state should be tombstone.
	s.cluster.MarkTombstone(s.store1)
	cache.stores.markStoreNeedCheck(store)
	waitResolve(store)
	s.Equal(store.getResolveState(), tombstone)
	s.cluster.StartStore(s.store1)

	// Mark the store needCheck and it's deleted from PD. The resolve state should be tombstone.
	cache.clear()
	store = cache.stores.getOrInsertDefault(s.store1)
	store.initResolve(bo, cache.stores)
	s.Equal(store.getResolveState(), resolved)
	storeMeta := s.cluster.GetStore(s.store1)
	s.cluster.RemoveStore(s.store1)
	cache.stores.markStoreNeedCheck(store)
	waitResolve(store)
	s.Equal(store.getResolveState(), tombstone)
	s.cluster.AddStore(storeMeta.GetId(), storeMeta.GetAddress(), storeMeta.GetLabels()...)

	// Mark the store needCheck and its address and labels are changed.
	// The resolve state should be updated and the store pointer should be the same.
	cache.clear()
	store = cache.stores.getOrInsertDefault(s.store1)
	store.initResolve(bo, cache.stores)
	s.Equal(store.getResolveState(), resolved)
	newAddr := store.GetAddr() + "0"
	s.cluster.UpdateStoreAddr(s.store1, newAddr, &metapb.StoreLabel{Key: "k", Value: "v"})
	cache.stores.markStoreNeedCheck(store)
	waitResolve(store)
	newStore := cache.stores.getOrInsertDefault(s.store1)
	s.Equal(newStore.getResolveState(), resolved)
	s.Equal(newStore, store)
	s.Equal(newStore.GetAddr(), newAddr, "the store address should be updated")

	// Check initResolve()ing a tombstone store. The resolve state should be tombstone.
	cache.clear()
	s.cluster.MarkTombstone(s.store1)
	store = cache.stores.getOrInsertDefault(s.store1)
	for i := 0; i < 2; i++ {
		addr, err := store.initResolve(bo, cache.stores)
		s.Nil(err)
		s.Equal(addr, "")
		s.Equal(store.getResolveState(), tombstone)
	}
	s.cluster.StartStore(s.store1)
	cache.clear()

	// Check initResolve()ing a dropped store. The resolve state should be tombstone.
	cache.clear()
	storeMeta = s.cluster.GetStore(s.store1)
	s.cluster.RemoveStore(s.store1)
	store = cache.stores.getOrInsertDefault(s.store1)
	for i := 0; i < 2; i++ {
		addr, err := store.initResolve(bo, cache.stores)
		s.Nil(err)
		s.Equal(addr, "")
		s.Equal(store.getResolveState(), tombstone)
	}
	s.cluster.AddStore(storeMeta.GetId(), storeMeta.GetAddress(), storeMeta.GetLabels()...)
}

func (s *testRegionCacheSuite) TestReturnRegionWithNoLeader() {
	region := s.getRegion([]byte("x"))
	NoLeaderRegion := &router.Region{
		Meta:   region.meta,
		Leader: nil,
	}

	originalBatchScanRegions := s.cache.pdClient.BatchScanRegions

	batchScanCnt := 0
	s.cache.pdClient = &inspectedPDClient{
		Client: s.cache.pdClient,
		batchScanRegions: func(ctx context.Context, keyRanges []router.KeyRange, limit int, opts ...opt.GetRegionOption) ([]*router.Region, error) {
			if batchScanCnt == 0 {
				batchScanCnt++
				return []*router.Region{NoLeaderRegion}, nil
			} else {
				return originalBatchScanRegions(ctx, keyRanges, limit, opts...)
			}
		},
	}

	bo := retry.NewBackofferWithVars(context.Background(), 1000, nil)
	returnedRegions, err := s.cache.scanRegions(bo, nil, nil, 100, true)
	s.Nil(err)
	s.Equal(len(returnedRegions), 1)
	s.Equal(returnedRegions[0].meta.GetId(), region.GetID())

	returnedRegions, err = s.cache.batchScanRegions(bo, []router.KeyRange{{StartKey: nil, EndKey: nil}}, 100, WithNeedRegionHasLeaderPeer())
	s.Nil(err)
	s.Equal(len(returnedRegions), 1)
	s.Equal(returnedRegions[0].meta.GetId(), region.GetID())
}

func (s *testRegionCacheSuite) TestBatchScanRegionsFallbackKeepsRegionsWithoutLeader() {
	s.cluster.ChangeLeader(s.region1, 0)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	bo := retry.NewBackofferWithVars(ctx, 1000, nil)
	regions, err := s.cache.batchScanRegionsFallback(bo, []router.KeyRange{{StartKey: nil, EndKey: nil}}, 100)
	s.Require().NoError(err)
	s.Require().Len(regions, 1)
	s.Equal(s.region1, regions[0].GetID())
	s.NotZero(regions[0].GetLeaderStoreID(), "missing PD leader must select an available TiKV peer")
}

func (s *testRegionCacheSuite) TestNeedExpireRegionAfterTTL() {
	s.onClosed = func() { SetRegionCacheTTLWithJitter(600, 60) }
	SetRegionCacheTTLWithJitter(2, 0)

	cntGetRegion := 0
	s.cache.pdClient = &inspectedPDClient{
		Client: s.cache.pdClient,
		getRegion: func(ctx context.Context, cli pd.Client, key []byte, opts ...opt.GetRegionOption) (*router.Region, error) {
			cntGetRegion++
			return cli.GetRegion(ctx, key, opts...)
		},
	}

	s.Run("WithDownPeers", func() {
		cntGetRegion = 0
		s.cache.clear()
		s.cluster.MarkPeerDown(s.peer2)

		for i := 0; i < 50; i++ {
			time.Sleep(100 * time.Millisecond)
			_, err := s.cache.LocateKey(s.bo, []byte("a"))
			s.NoError(err)
		}
		s.Equal(2, cntGetRegion, "should reload region with down peers every RegionCacheTTL")
	})

	s.Run("WithStaleStores", func() {
		cntGetRegion = 0
		s.cache.clear()
		store2 := s.cache.stores.getOrInsertDefault(s.store2)

		for i := 0; i < 50; i++ {
			atomic.StoreUint32(&store2.epoch, uint32(i))
			time.Sleep(100 * time.Millisecond)
			_, err := s.cache.LocateKey(s.bo, []byte("a"))
			s.NoError(err)
		}
		s.Equal(2, cntGetRegion, "should reload region with stale stores every RegionCacheTTL")
	})

	s.Run("WithUnreachableStores", func() {
		cntGetRegion = 0
		s.cache.clear()
		store2 := s.cache.stores.getOrInsertDefault(s.store2)
		atomic.StoreUint32(&store2.livenessState, uint32(unreachable))
		defer atomic.StoreUint32(&store2.livenessState, uint32(reachable))

		for i := 0; i < 50; i++ {
			time.Sleep(100 * time.Millisecond)
			_, err := s.cache.LocateKey(s.bo, []byte("a"))
			s.NoError(err)
		}
		s.Equal(2, cntGetRegion, "should reload region with unreachable stores every RegionCacheTTL")
	})
}

func (s *testRegionCacheSuite) TestTiFlashRecoveredFromDown() {
	s.onClosed = func() { SetRegionCacheTTLWithJitter(600, 60) }
	SetRegionCacheTTLWithJitter(3, 0)

	store3 := s.cluster.AllocID()
	peer3 := s.cluster.AllocID()
	s.cluster.AddStore(store3, s.storeAddr(store3))
	s.cluster.AddPeer(s.region1, store3, peer3)
	s.cluster.UpdateStoreAddr(store3, s.storeAddr(store3), &metapb.StoreLabel{Key: "engine", Value: "tiflash"})
	store4 := s.cluster.AllocID()
	peer4 := s.cluster.AllocID()
	s.cluster.AddStore(store4, s.storeAddr(store4))
	s.cluster.AddPeer(s.region1, store4, peer4)
	s.cluster.UpdateStoreAddr(store4, s.storeAddr(store4), &metapb.StoreLabel{Key: "engine", Value: "tiflash"})

	// load region to region cache with no down tiflash peer
	loc, err := s.cache.LocateKey(s.bo, []byte("a"))
	s.Nil(err)
	s.Equal(loc.Region.id, s.region1)
	ctx, _, err := s.cache.GetTiFlashRPCContext(s.bo, loc.Region, true, LabelFilterNoTiFlashWriteNode)
	s.Nil(err)
	s.NotNil(ctx)
	region := s.cache.GetCachedRegionWithRLock(loc.Region)
	s.Equal(region.checkSyncFlags(needExpireAfterTTL), false)
	s.cache.clear()

	s.cluster.MarkPeerDown(peer3)
	loc, err = s.cache.LocateKey(s.bo, []byte("a"))
	s.Nil(err)
	s.Equal(loc.Region.id, s.region1)
	region = s.cache.GetCachedRegionWithRLock(loc.Region)
	s.Equal(region.checkSyncFlags(needExpireAfterTTL), true)

	for i := 0; i <= 3; i++ {
		time.Sleep(1 * time.Second)
		loc, err = s.cache.LocateKey(s.bo, []byte("a"))
		s.Nil(err)
		rpcCtx, _, err := s.cache.GetTiFlashRPCContext(s.bo, loc.Region, true, LabelFilterNoTiFlashWriteNode)
		s.Nil(err)
		if rpcCtx != nil {
			s.NotEqual(s.storeAddr(store3), rpcCtx.Addr, "should not access peer3 when it is down")
		}
	}
	newRegion := s.cache.GetCachedRegionWithRLock(loc.Region)
	s.NotNil(newRegion)
	s.NotEqual(region, newRegion)

	s.cluster.RemoveDownPeer(peer3)
	for i := 0; ; i++ {
		if i > 10 {
			s.Fail("should access peer3 after it is up")
			break
		}
		loc, err = s.cache.LocateKey(s.bo, []byte("a"))
		s.Nil(err)
		rpcCtx, _, err := s.cache.GetTiFlashRPCContext(s.bo, loc.Region, true, LabelFilterNoTiFlashWriteNode)
		s.Nil(err)
		if rpcCtx != nil && rpcCtx.Addr == s.storeAddr(store3) {
			break
		}
		time.Sleep(1 * time.Second)
	}
}

// TestFilterDownPeersOrPeersOnTombstoneOrDroppedStore verifies the RegionCache filter
// region's down peers and peers on tombstone or dropped stores. RegionCache shouldn't
// report errors in such cases if there are available peers.
func (s *testRegionCacheSuite) TestFilterDownPeersOrPeersOnTombstoneOrDroppedStores() {
	key := []byte("a")
	bo := retry.NewBackofferWithVars(context.Background(), 100, nil)

	verifyGetRPCCtx := func(meta *metapb.Region) {
		loc, err := s.cache.LocateKey(bo, key)
		s.NotNil(loc)
		s.Nil(err)
		ctx, err := s.cache.GetTiKVRPCContext(bo, loc.Region, kv.ReplicaReadLeader, 0)
		s.Nil(err)
		s.NotNil(ctx)
		s.Equal(ctx.Meta, meta)
		ctx, err = s.cache.GetTiKVRPCContext(bo, loc.Region, kv.ReplicaReadFollower, rand.Uint32())
		s.Nil(err)
		s.NotNil(ctx)
		s.Equal(ctx.Meta, meta)
	}

	// When all peers are normal, the cached region should contain all peers.
	reg, err := s.cache.findRegionByKey(bo, key, false)
	s.NotNil(reg)
	s.Nil(err)
	regInPD, _ := s.cluster.GetRegion(reg.GetID())
	s.Equal(reg.meta, regInPD)
	s.Equal(len(reg.meta.GetPeers()), len(reg.getStore().stores))
	verifyGetRPCCtx(reg.meta)
	s.checkCache(1)
	s.cache.clear()

	// Shouldn't contain the peer on the tombstone store.
	s.cluster.MarkTombstone(s.store1)
	reg, err = s.cache.findRegionByKey(bo, key, false)
	s.NotNil(reg)
	s.Nil(err)
	s.Equal(len(reg.meta.GetPeers()), len(regInPD.GetPeers())-1)
	s.Equal(len(reg.meta.GetPeers()), len(reg.getStore().stores))
	for _, peer := range reg.meta.GetPeers() {
		s.NotEqual(peer.GetStoreId(), s.store1)
	}
	for _, store := range reg.getStore().stores {
		s.NotEqual(store.storeID, s.store1)
	}
	verifyGetRPCCtx(reg.meta)
	s.checkCache(1)
	s.cache.clear()
	s.cluster.StartStore(s.store1)

	// Shouldn't contain the peer on the dropped store.
	store := s.cluster.GetStore(s.store1)
	s.cluster.RemoveStore(s.store1)
	reg, err = s.cache.findRegionByKey(bo, key, false)
	s.NotNil(reg)
	s.Nil(err)
	s.Equal(len(reg.meta.GetPeers()), len(regInPD.GetPeers())-1)
	s.Equal(len(reg.meta.GetPeers()), len(reg.getStore().stores))
	for _, peer := range reg.meta.GetPeers() {
		s.NotEqual(peer.GetStoreId(), s.store1)
	}
	for _, store := range reg.getStore().stores {
		s.NotEqual(store.storeID, s.store1)
	}
	verifyGetRPCCtx(reg.meta)
	s.checkCache(1)
	s.cache.clear()
	s.cluster.AddStore(store.GetId(), store.GetAddress(), store.GetLabels()...)

	// Report an error when there's no available peers.
	s.cluster.MarkTombstone(s.store1)
	s.cluster.MarkTombstone(s.store2)
	_, err = s.cache.findRegionByKey(bo, key, false)
	s.NotNil(err)
	s.Regexp(".*no available peers.", err.Error())
	s.cluster.StartStore(s.store1)
	s.cluster.StartStore(s.store2)
}

func (s *testRegionCacheSuite) TestUpdateLeader() {
	seed := rand.Uint32()
	loc, err := s.cache.LocateKey(s.bo, []byte("a"))
	s.Nil(err)
	// tikv-server reports `NotLeader`
	s.cache.UpdateLeader(loc.Region, &metapb.Peer{Id: s.peer2, StoreId: s.store2}, 0)

	r := s.getRegion([]byte("a"))
	s.NotNil(r)
	s.Equal(r.GetID(), s.region1)
	s.Equal(s.getAddr([]byte("a"), kv.ReplicaReadLeader, 0), s.storeAddr(s.store2))
	s.Equal(s.getAddr([]byte("a"), kv.ReplicaReadFollower, seed), s.storeAddr(s.store1))

	r = s.getRegionWithEndKey([]byte("z"))
	s.NotNil(r)
	s.Equal(r.GetID(), s.region1)
	s.Equal(s.getAddr([]byte("z"), kv.ReplicaReadLeader, 0), s.storeAddr(s.store2))
	s.Equal(s.getAddr([]byte("a"), kv.ReplicaReadFollower, seed), s.storeAddr(s.store1))
}

func (s *testRegionCacheSuite) TestUpdateLeader2() {
	seed := rand.Uint32()
	loc, err := s.cache.LocateKey(s.bo, []byte("a"))
	s.Nil(err)
	// new store3 becomes leader
	store3 := s.cluster.AllocID()
	peer3 := s.cluster.AllocID()
	s.cluster.AddStore(store3, s.storeAddr(store3))
	s.cluster.AddPeer(s.region1, store3, peer3)
	// tikv-server reports `NotLeader`
	s.cache.UpdateLeader(loc.Region, &metapb.Peer{Id: peer3, StoreId: store3}, 0)

	// Store3 does not exist in cache, causes a reload from PD.
	r := s.getRegion([]byte("a"))
	s.NotNil(r)
	s.Equal(r.GetID(), s.region1)
	s.Equal(s.getAddr([]byte("a"), kv.ReplicaReadLeader, 0), s.storeAddr(s.store1))
	follower := s.getAddr([]byte("a"), kv.ReplicaReadFollower, seed)
	if seed%2 == 0 {
		s.Equal(follower, s.storeAddr(s.store2))
	} else {
		s.Equal(follower, s.storeAddr(store3))
	}
	follower2 := s.getAddr([]byte("a"), kv.ReplicaReadFollower, seed+1)
	if (seed+1)%2 == 0 {
		s.Equal(follower2, s.storeAddr(s.store2))
	} else {
		s.Equal(follower2, s.storeAddr(store3))
	}
	s.NotEqual(follower, follower2)

	// tikv-server notifies new leader to pd-server.
	s.cluster.ChangeLeader(s.region1, peer3)
	// tikv-server reports `NotLeader` again.
	s.cache.UpdateLeader(r.VerID(), &metapb.Peer{Id: peer3, StoreId: store3}, 0)
	r = s.getRegion([]byte("a"))
	s.NotNil(r)
	s.Equal(r.GetID(), s.region1)
	s.Equal(s.getAddr([]byte("a"), kv.ReplicaReadLeader, 0), s.storeAddr(store3))
	follower = s.getAddr([]byte("a"), kv.ReplicaReadFollower, seed)
	if seed%2 == 0 {
		s.Equal(follower, s.storeAddr(s.store1))
	} else {
		s.Equal(follower, s.storeAddr(s.store2))
	}
	follower2 = s.getAddr([]byte("a"), kv.ReplicaReadFollower, seed+1)
	if (seed+1)%2 == 0 {
		s.Equal(follower2, s.storeAddr(s.store1))
	} else {
		s.Equal(follower2, s.storeAddr(s.store2))
	}
	s.NotEqual(follower, follower2)
}

func (s *testRegionCacheSuite) TestUpdateLeader3() {
	seed := rand.Uint32()
	loc, err := s.cache.LocateKey(s.bo, []byte("a"))
	s.Nil(err)
	// store2 becomes leader
	s.cluster.ChangeLeader(s.region1, s.peer2)
	// store2 gone, store3 becomes leader
	s.cluster.RemoveStore(s.store2)
	store3 := s.cluster.AllocID()
	peer3 := s.cluster.AllocID()
	s.cluster.AddStore(store3, s.storeAddr(store3))
	s.cluster.AddPeer(s.region1, store3, peer3)
	// tikv-server notifies new leader to pd-server.
	s.cluster.ChangeLeader(s.region1, peer3)
	// tikv-server reports `NotLeader`(store2 is the leader)
	s.cache.UpdateLeader(loc.Region, &metapb.Peer{Id: s.peer2, StoreId: s.store2}, 0)

	// Store2 does not exist any more, causes a reload from PD.
	r := s.getRegion([]byte("a"))
	s.Nil(err)
	s.NotNil(r)
	s.Equal(r.GetID(), s.region1)
	loc, err = s.cache.LocateKey(s.bo, []byte("a"))
	s.Nil(err)
	// return resolved store2 address and send fail
	ctx, err := s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadLeader, seed)
	s.Nil(err)
	s.Equal(ctx.Addr, "store2")
	s.cache.OnSendFail(retry.NewNoopBackoff(context.Background()), ctx, false, errors.New("send fail"))
	s.cache.checkAndResolve(nil, func(*Store) bool { return true })
	s.cache.UpdateLeader(loc.Region, &metapb.Peer{Id: s.peer2, StoreId: s.store2}, 0)
	addr := s.getAddr([]byte("a"), kv.ReplicaReadLeader, 0)
	s.Equal(addr, "")
	addr = s.getAddr([]byte("a"), kv.ReplicaReadLeader, 0)
	s.Equal(addr, s.storeAddr(store3))

	addr = s.getAddr([]byte("a"), kv.ReplicaReadFollower, seed)
	addr2 := s.getAddr([]byte("a"), kv.ReplicaReadFollower, seed+1)
	s.NotEqual(addr, s.storeAddr(store3))
	s.NotEqual(addr2, s.storeAddr(store3))
}

func (s *testRegionCacheSuite) TestSendFailedButLeaderNotChange() {
	// 3 nodes and no.1 is leader.
	store3 := s.cluster.AllocID()
	peer3 := s.cluster.AllocID()
	s.cluster.AddStore(store3, s.storeAddr(store3))
	s.cluster.AddPeer(s.region1, store3, peer3)
	s.cluster.ChangeLeader(s.region1, s.peer1)

	loc, err := s.cache.LocateKey(s.bo, []byte("a"))
	s.Nil(err)
	ctx, err := s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadLeader, 0)
	s.Nil(err)
	s.Equal(ctx.Peer.Id, s.peer1)
	s.Equal(len(ctx.Meta.Peers), 3)

	// verify follower to be one of store2 and store3
	seed := rand.Uint32()
	ctxFollower1, err := s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadFollower, seed)
	s.Nil(err)
	if seed%2 == 0 {
		s.Equal(ctxFollower1.Peer.Id, s.peer2)
	} else {
		s.Equal(ctxFollower1.Peer.Id, peer3)
	}
	ctxFollower2, err := s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadFollower, seed)
	s.Nil(err)
	if seed%2 == 0 {
		s.Equal(ctxFollower2.Peer.Id, s.peer2)
	} else {
		s.Equal(ctxFollower2.Peer.Id, peer3)
	}
	s.Equal(ctxFollower1.Peer.Id, ctxFollower2.Peer.Id)

	// send fail leader switch to 2
	s.cache.OnSendFail(s.bo, ctx, false, nil)
	ctx, err = s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadLeader, 0)
	s.Nil(err)
	s.Equal(ctx.Peer.Id, s.peer2)

	// verify follower to be one of store1 and store3
	ctxFollower1, err = s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadFollower, seed)
	s.Nil(err)
	if seed%2 == 0 {
		s.Equal(ctxFollower1.Peer.Id, s.peer1)
	} else {
		s.Equal(ctxFollower1.Peer.Id, peer3)
	}
	ctxFollower2, err = s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadFollower, seed+1)
	s.Nil(err)
	if (seed+1)%2 == 0 {
		s.Equal(ctxFollower2.Peer.Id, s.peer1)
	} else {
		s.Equal(ctxFollower2.Peer.Id, peer3)
	}
	s.NotEqual(ctxFollower1.Peer.Id, ctxFollower2.Peer.Id)

	// access 1 it will return NotLeader, leader back to 2 again
	s.cache.UpdateLeader(loc.Region, &metapb.Peer{Id: s.peer2, StoreId: s.store2}, ctx.AccessIdx)
	ctx, err = s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadLeader, 0)
	s.Nil(err)
	s.Equal(ctx.Peer.Id, s.peer2)

	// verify follower to be one of store1 and store3
	ctxFollower1, err = s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadFollower, seed)
	s.Nil(err)
	if seed%2 == 0 {
		s.Equal(ctxFollower1.Peer.Id, s.peer1)
	} else {
		s.Equal(ctxFollower1.Peer.Id, peer3)
	}
	ctxFollower2, err = s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadFollower, seed+1)
	s.Nil(err)
	if (seed+1)%2 == 0 {
		s.Equal(ctxFollower2.Peer.Id, s.peer1)
	} else {
		s.Equal(ctxFollower2.Peer.Id, peer3)
	}
	s.NotEqual(ctxFollower1.Peer.Id, ctxFollower2.Peer.Id)
}

func (s *testRegionCacheSuite) TestSendFailedInHibernateRegion() {
	// 3 nodes and no.1 is leader.
	store3 := s.cluster.AllocID()
	peer3 := s.cluster.AllocID()
	s.cluster.AddStore(store3, s.storeAddr(store3))
	s.cluster.AddPeer(s.region1, store3, peer3)
	s.cluster.ChangeLeader(s.region1, s.peer1)

	loc, err := s.cache.LocateKey(s.bo, []byte("a"))
	s.Nil(err)
	ctx, err := s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadLeader, 0)
	s.Nil(err)
	s.Equal(ctx.Peer.Id, s.peer1)
	s.Equal(len(ctx.Meta.Peers), 3)

	// verify follower to be one of store2 and store3
	seed := rand.Uint32()
	ctxFollower1, err := s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadFollower, seed)
	s.Nil(err)
	if seed%2 == 0 {
		s.Equal(ctxFollower1.Peer.Id, s.peer2)
	} else {
		s.Equal(ctxFollower1.Peer.Id, peer3)
	}
	ctxFollower2, err := s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadFollower, seed)
	s.Nil(err)
	if seed%2 == 0 {
		s.Equal(ctxFollower2.Peer.Id, s.peer2)
	} else {
		s.Equal(ctxFollower2.Peer.Id, peer3)
	}
	s.Equal(ctxFollower1.Peer.Id, ctxFollower2.Peer.Id)

	// send fail leader switch to 2
	s.cache.OnSendFail(s.bo, ctx, false, nil)
	ctx, err = s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadLeader, 0)
	s.Nil(err)
	s.Equal(ctx.Peer.Id, s.peer2)

	// verify follower to be one of store1 and store3
	ctxFollower1, err = s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadFollower, seed)
	s.Nil(err)
	if seed%2 == 0 {
		s.Equal(ctxFollower1.Peer.Id, s.peer1)
	} else {
		s.Equal(ctxFollower1.Peer.Id, peer3)
	}
	s.True(ctxFollower1.Peer.Id == s.peer1 || ctxFollower1.Peer.Id == peer3)
	ctxFollower2, err = s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadFollower, seed+1)
	s.Nil(err)
	if (seed+1)%2 == 0 {
		s.Equal(ctxFollower2.Peer.Id, s.peer1)
	} else {
		s.Equal(ctxFollower2.Peer.Id, peer3)
	}
	s.NotEqual(ctxFollower1.Peer.Id, ctxFollower2.Peer.Id)

	// access 2, it's in hibernate and return 0 leader, so switch to 3
	s.cache.UpdateLeader(loc.Region, nil, ctx.AccessIdx)
	ctx, err = s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadLeader, 0)
	s.Nil(err)
	s.Equal(ctx.Peer.Id, peer3)

	// verify follower to be one of store1 and store2
	ctxFollower1, err = s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadFollower, seed)
	s.Nil(err)
	if seed%2 == 0 {
		s.Equal(ctxFollower1.Peer.Id, s.peer1)
	} else {
		s.Equal(ctxFollower1.Peer.Id, s.peer2)
	}
	ctxFollower2, err = s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadFollower, seed)
	s.Nil(err)
	if seed%2 == 0 {
		s.Equal(ctxFollower2.Peer.Id, s.peer1)
	} else {
		s.Equal(ctxFollower2.Peer.Id, s.peer2)
	}
	s.Equal(ctxFollower1.Peer.Id, ctxFollower2.Peer.Id)

	// again peer back to 1
	ctx, err = s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadLeader, 0)
	s.Nil(err)
	s.cache.UpdateLeader(loc.Region, nil, ctx.AccessIdx)
	ctx, err = s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadLeader, 0)
	s.Nil(err)
	s.Equal(ctx.Peer.Id, s.peer1)

	// verify follower to be one of store2 and store3
	ctxFollower1, err = s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadFollower, seed)
	s.Nil(err)
	if seed%2 == 0 {
		s.Equal(ctxFollower1.Peer.Id, s.peer2)
	} else {
		s.Equal(ctxFollower1.Peer.Id, peer3)
	}
	ctxFollower2, err = s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadFollower, seed+1)
	s.Nil(err)
	if (seed+1)%2 == 0 {
		s.Equal(ctxFollower2.Peer.Id, s.peer2)
	} else {
		s.Equal(ctxFollower2.Peer.Id, peer3)
	}
	s.NotEqual(ctxFollower1.Peer.Id, ctxFollower2.Peer.Id)
}

func (s *testRegionCacheSuite) TestSendFailInvalidateRegionsInSameStore() {
	// key range: ['' - 'm' - 'z']
	region2 := s.cluster.AllocID()
	newPeers := s.cluster.AllocIDs(2)
	s.cluster.Split(s.region1, region2, []byte("m"), newPeers, newPeers[0])

	// Check the two regions.
	loc1, err := s.cache.LocateKey(s.bo, []byte("a"))
	s.Nil(err)
	s.Equal(loc1.Region.id, s.region1)
	loc2, err := s.cache.LocateKey(s.bo, []byte("x"))
	s.Nil(err)
	s.Equal(loc2.Region.id, region2)

	// Send fail on region1
	ctx, _ := s.cache.GetTiKVRPCContext(s.bo, loc1.Region, kv.ReplicaReadLeader, 0)
	s.checkCache(2)
	s.cache.OnSendFail(s.bo, ctx, false, errors.New("test error"))

	// Get region2 cache will get nil then reload.
	ctx2, err := s.cache.GetTiKVRPCContext(s.bo, loc2.Region, kv.ReplicaReadLeader, 0)
	s.Nil(ctx2)
	s.Nil(err)
}

func (s *testRegionCacheSuite) TestSendFailedInMultipleNode() {
	// 3 nodes and no.1 is leader.
	store3 := s.cluster.AllocID()
	peer3 := s.cluster.AllocID()
	s.cluster.AddStore(store3, s.storeAddr(store3))
	s.cluster.AddPeer(s.region1, store3, peer3)
	s.cluster.ChangeLeader(s.region1, s.peer1)

	loc, err := s.cache.LocateKey(s.bo, []byte("a"))
	s.Nil(err)
	ctx, err := s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadLeader, 0)
	s.Nil(err)
	s.Equal(ctx.Peer.Id, s.peer1)
	s.Equal(len(ctx.Meta.Peers), 3)

	// verify follower to be one of store2 and store3
	seed := rand.Uint32()
	ctxFollower1, err := s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadFollower, seed)
	s.Nil(err)
	if seed%2 == 0 {
		s.Equal(ctxFollower1.Peer.Id, s.peer2)
	} else {
		s.Equal(ctxFollower1.Peer.Id, peer3)
	}
	ctxFollower2, err := s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadFollower, seed)
	s.Nil(err)
	if seed%2 == 0 {
		s.Equal(ctxFollower2.Peer.Id, s.peer2)
	} else {
		s.Equal(ctxFollower2.Peer.Id, peer3)
	}
	s.Equal(ctxFollower1.Peer.Id, ctxFollower2.Peer.Id)

	// send fail leader switch to 2
	s.cache.OnSendFail(s.bo, ctx, false, nil)
	ctx, err = s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadLeader, 0)
	s.Nil(err)
	s.Equal(ctx.Peer.Id, s.peer2)

	// verify follower to be one of store1 and store3
	ctxFollower1, err = s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadFollower, seed)
	s.Nil(err)
	if seed%2 == 0 {
		s.Equal(ctxFollower1.Peer.Id, s.peer1)
	} else {
		s.Equal(ctxFollower1.Peer.Id, peer3)
	}
	ctxFollower2, err = s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadFollower, seed+1)
	s.Nil(err)
	if (seed+1)%2 == 0 {
		s.Equal(ctxFollower2.Peer.Id, s.peer1)
	} else {
		s.Equal(ctxFollower2.Peer.Id, peer3)
	}
	s.NotEqual(ctxFollower1.Peer.Id, ctxFollower2.Peer.Id)

	// send 2 fail leader switch to 3
	s.cache.OnSendFail(s.bo, ctx, false, nil)
	ctx, err = s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadLeader, 0)
	s.Nil(err)
	s.Equal(ctx.Peer.Id, peer3)

	// verify follower to be one of store1 and store2
	ctxFollower1, err = s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadFollower, seed)
	s.Nil(err)
	if seed%2 == 0 {
		s.Equal(ctxFollower1.Peer.Id, s.peer1)
	} else {
		s.Equal(ctxFollower1.Peer.Id, s.peer2)
	}
	s.True(ctxFollower1.Peer.Id == s.peer1 || ctxFollower1.Peer.Id == s.peer2)
	ctxFollower2, err = s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadFollower, seed)
	s.Nil(err)
	if seed%2 == 0 {
		s.Equal(ctxFollower2.Peer.Id, s.peer1)
	} else {
		s.Equal(ctxFollower2.Peer.Id, s.peer2)
	}
	s.Equal(ctxFollower1.Peer.Id, ctxFollower2.Peer.Id)

	// 3 can be access, so switch to 1
	s.cache.UpdateLeader(loc.Region, &metapb.Peer{Id: s.peer1, StoreId: s.store1}, ctx.AccessIdx)
	ctx, err = s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadLeader, 0)
	s.Nil(err)
	s.Equal(ctx.Peer.Id, s.peer1)

	// verify follower to be one of store2 and store3
	ctxFollower1, err = s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadFollower, seed)
	s.Nil(err)
	if seed%2 == 0 {
		s.Equal(ctxFollower1.Peer.Id, s.peer2)
	} else {
		s.Equal(ctxFollower1.Peer.Id, peer3)
	}
	ctxFollower2, err = s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadFollower, seed+1)
	s.Nil(err)
	if (seed+1)%2 == 0 {
		s.Equal(ctxFollower2.Peer.Id, s.peer2)
	} else {
		s.Equal(ctxFollower2.Peer.Id, peer3)
	}
	s.NotEqual(ctxFollower1.Peer.Id, ctxFollower2.Peer.Id)
}

func (s *testRegionCacheSuite) TestLabelSelectorTiKVPeer() {
	dc1Label := []*metapb.StoreLabel{
		{
			Key:   "zone",
			Value: "dc-1",
		},
	}
	dc2Label := []*metapb.StoreLabel{
		{
			Key:   "zone",
			Value: "dc-2",
		},
	}
	dc3Label := []*metapb.StoreLabel{
		{
			Key:   "zone",
			Value: "dc-3",
		},
	}
	s.cluster.UpdateStoreLabels(s.store1, dc1Label)
	s.cluster.UpdateStoreLabels(s.store2, dc2Label)

	store3 := s.cluster.AllocID()
	peer3 := s.cluster.AllocID()
	s.cluster.AddStore(store3, s.storeAddr(store3))
	s.cluster.AddPeer(s.region1, store3, peer3)
	s.cluster.UpdateStoreLabels(store3, dc1Label)
	// Region have 3 peer, leader located in dc-1, followers located in dc-1, dc-2
	loc, err := s.cache.LocateKey(s.bo, []byte("a"))
	s.Nil(err)
	seed := rand.Uint32()

	testcases := []struct {
		name               string
		t                  kv.ReplicaReadType
		labels             []*metapb.StoreLabel
		expectStoreIDRange map[uint64]struct{}
	}{
		{
			name:   "any Peer,located in dc-1",
			t:      kv.ReplicaReadMixed,
			labels: dc1Label,
			expectStoreIDRange: map[uint64]struct{}{
				s.store1: {},
				store3:   {},
			},
		},
		{
			name:   "any Peer,located in dc-2",
			t:      kv.ReplicaReadMixed,
			labels: dc2Label,
			expectStoreIDRange: map[uint64]struct{}{
				s.store2: {},
			},
		},
		{
			name:   "only follower,located in dc-1",
			t:      kv.ReplicaReadFollower,
			labels: dc1Label,
			expectStoreIDRange: map[uint64]struct{}{
				store3: {},
			},
		},
		{
			name:   "only leader, shouldn't consider labels",
			t:      kv.ReplicaReadLeader,
			labels: dc2Label,
			expectStoreIDRange: map[uint64]struct{}{
				s.store1: {},
			},
		},
		{
			name:   "no label matching, fallback to leader",
			t:      kv.ReplicaReadMixed,
			labels: dc3Label,
			expectStoreIDRange: map[uint64]struct{}{
				s.store1: {},
			},
		},
	}

	for _, testcase := range testcases {
		s.T().Log(testcase.name)
		ctx, err := s.cache.GetTiKVRPCContext(s.bo, loc.Region, testcase.t, seed, WithMatchLabels(testcase.labels))
		s.Nil(err)
		_, exist := testcase.expectStoreIDRange[ctx.Store.storeID]
		s.Equal(exist, true)
	}
}

func (s *testRegionCacheSuite) TestSplit() {
	seed := rand.Uint32()
	r := s.getRegion([]byte("x"))
	s.Equal(r.GetID(), s.region1)
	s.Equal(s.getAddr([]byte("x"), kv.ReplicaReadLeader, 0), s.storeAddr(s.store1))
	s.Equal(s.getAddr([]byte("x"), kv.ReplicaReadFollower, seed), s.storeAddr(s.store2))

	// split to ['' - 'm' - 'z']
	region2 := s.cluster.AllocID()
	newPeers := s.cluster.AllocIDs(2)
	s.cluster.Split(s.region1, region2, []byte("m"), newPeers, newPeers[0])

	// tikv-server reports `NotInRegion`
	s.cache.InvalidateCachedRegion(r.VerID())
	s.checkCache(0)

	r = s.getRegion([]byte("x"))
	s.Equal(r.GetID(), region2)
	s.Equal(s.getAddr([]byte("x"), kv.ReplicaReadLeader, 0), s.storeAddr(s.store1))
	s.Equal(s.getAddr([]byte("x"), kv.ReplicaReadFollower, seed), s.storeAddr(s.store2))
	s.checkCache(1)

	r = s.getRegionWithEndKey([]byte("m"))
	s.Equal(r.GetID(), s.region1)
	s.checkCache(2)
}

func (s *testRegionCacheSuite) TestMerge() {
	// key range: ['' - 'm' - 'z']
	region2 := s.cluster.AllocID()
	newPeers := s.cluster.AllocIDs(2)
	s.cluster.Split(s.region1, region2, []byte("m"), newPeers, newPeers[0])

	loc, err := s.cache.LocateKey(s.bo, []byte("x"))
	s.Nil(err)
	s.Equal(loc.Region.id, region2)

	// merge to single region
	s.cluster.Merge(s.region1, region2)

	// tikv-server reports `NotInRegion`
	s.cache.InvalidateCachedRegion(loc.Region)
	s.checkCache(0)

	loc, err = s.cache.LocateKey(s.bo, []byte("x"))
	s.Nil(err)
	s.Equal(loc.Region.id, s.region1)
	s.checkCache(1)
}

func (s *testRegionCacheSuite) TestReconnect() {
	seed := rand.Uint32()
	loc, err := s.cache.LocateKey(s.bo, []byte("a"))
	s.Nil(err)

	// connect tikv-server failed, cause drop cache
	s.cache.InvalidateCachedRegion(loc.Region)

	r := s.getRegion([]byte("a"))
	s.NotNil(r)
	s.Equal(r.GetID(), s.region1)
	s.Equal(s.getAddr([]byte("a"), kv.ReplicaReadLeader, 0), s.storeAddr(s.store1))
	s.Equal(s.getAddr([]byte("x"), kv.ReplicaReadFollower, seed), s.storeAddr(s.store2))
	s.checkCache(1)
}

// epochNotMatchFixture splits the bootstrap region at "m" into A (left, led by store1) and B (right, led by
// store2), and caches both.
func (s *testRegionCacheSuite) epochNotMatchFixture() (regionA, regionB *Region) {
	regionBID := s.cluster.AllocID()
	newPeers := s.cluster.AllocIDs(2)
	s.cluster.Split(s.region1, regionBID, []byte("m"), newPeers, newPeers[1])
	regionA = s.getRegion([]byte("a"))
	regionB = s.getRegion([]byte("x"))
	s.Equal(s.region1, regionA.GetID())
	s.Equal(regionBID, regionB.GetID())
	s.Equal(s.store1, regionA.GetLeaderStoreID())
	s.Equal(s.store2, regionB.GetLeaderStoreID())
	return regionA, regionB
}

func (s *testRegionCacheSuite) cachedRegionByKey(key []byte) *Region {
	r, expired := s.cache.searchCachedRegionByKey(key, false)
	s.NotNil(r)
	s.False(expired)
	return r
}

// A neighbour that TiKV attaches to EpochNotMatch at the epoch the cache already holds must keep its cached leader.
func (s *testRegionCacheSuite) TestEpochNotMatchKeepsUnchangedSiblingLeader() {
	regionA, regionB := s.epochNotMatchFixture()

	// B's version moved by a merge on its other side; store2 replies and attaches A, which did not change.
	newB := proto.Clone(regionB.meta).(*metapb.Region)
	newB.RegionEpoch.Version += 2
	sameA := proto.Clone(regionA.meta).(*metapb.Region)
	rpcCtx := &RPCContext{Region: regionB.VerID(), Store: s.cache.stores.getOrInsertDefault(s.store2)}
	needRetry, err := s.cache.OnRegionEpochNotMatch(s.bo, rpcCtx, []*metapb.Region{newB, sameA})
	s.Nil(err)
	s.False(needRetry)

	// A is the same cached entry, with the leader it had.
	cachedA := s.cachedRegionByKey([]byte("a"))
	s.True(cachedA == regionA)
	s.Equal(s.store1, cachedA.GetLeaderStoreID())
	// B is replaced, with the replying store as leader.
	cachedB := s.cachedRegionByKey([]byte("x"))
	s.Equal(newB.RegionEpoch.Version, cachedB.VerID().ver)
	s.Equal(s.store2, cachedB.GetLeaderStoreID())
	s.checkCache(2)
}

// Regions produced by a split are still inserted from the error, without asking PD.
func (s *testRegionCacheSuite) TestEpochNotMatchStillInsertsSplitRegions() {
	regionA, regionB := s.epochNotMatchFixture()

	// B splits at "t" into C (left, new id) and B (right, same id).
	newB := proto.Clone(regionB.meta).(*metapb.Region)
	newB.RegionEpoch.Version++
	newB.StartKey = []byte("t")
	newC := proto.Clone(regionB.meta).(*metapb.Region)
	newC.Id = s.cluster.AllocID()
	newC.RegionEpoch.Version++
	newC.EndKey = []byte("t")
	rpcCtx := &RPCContext{Region: regionB.VerID(), Store: s.cache.stores.getOrInsertDefault(s.store2)}
	_, err := s.cache.OnRegionEpochNotMatch(s.bo, rpcCtx, []*metapb.Region{newB, newC})
	s.Nil(err)

	cachedC := s.cachedRegionByKey([]byte("n"))
	s.Equal(newC.Id, cachedC.GetID())
	s.Equal(s.store2, cachedC.GetLeaderStoreID())
	cachedB := s.cachedRegionByKey([]byte("x"))
	s.Equal(regionB.GetID(), cachedB.GetID())
	s.Equal(newB.RegionEpoch.Version, cachedB.VerID().ver)
	s.Equal(s.store2, cachedB.GetLeaderStoreID())
	s.True(s.cachedRegionByKey([]byte("a")) == regionA)
	s.checkCache(3)
}

// A neighbour whose cached entry is unusable or older is still replaced from the error.
func (s *testRegionCacheSuite) TestEpochNotMatchReplacesStaleSibling() {
	for _, tc := range []string{"invalidated", "needReload", "olderEpoch"} {
		s.Run(tc, func() {
			s.TearDownTest()
			s.SetupTest()
			regionA, regionB := s.epochNotMatchFixture()

			newB := proto.Clone(regionB.meta).(*metapb.Region)
			newB.RegionEpoch.Version += 2
			errA := proto.Clone(regionA.meta).(*metapb.Region)
			switch tc {
			case "invalidated":
				regionA.invalidate(Other)
			case "needReload":
				regionA.setSyncFlags(needReloadOnAccess)
			case "olderEpoch":
				errA.RegionEpoch.Version++
			}
			rpcCtx := &RPCContext{Region: regionB.VerID(), Store: s.cache.stores.getOrInsertDefault(s.store2)}
			_, err := s.cache.OnRegionEpochNotMatch(s.bo, rpcCtx, []*metapb.Region{newB, errA})
			s.Nil(err)

			cachedA := s.cachedRegionByKey([]byte("a"))
			s.False(cachedA == regionA)
			s.Equal(errA.RegionEpoch.Version, cachedA.VerID().ver)
			s.Equal(s.store2, cachedA.GetLeaderStoreID())
			s.checkCache(2)
		})
	}
}

func (s *testRegionCacheSuite) TestRegionEpochAheadOfTiKV() {
	// Create a separated region cache to do this test.
	pdCli := &CodecPDClient{mocktikv.NewPDClient(s.cluster), apicodec.NewCodecV1(apicodec.ModeTxn)}
	cache := NewRegionCache(pdCli)
	defer cache.Close()

	region := createSampleRegion([]byte("k1"), []byte("k2"))
	region.meta.Id = 1
	region.meta.RegionEpoch = &metapb.RegionEpoch{Version: 10, ConfVer: 10}
	cache.insertRegionToCache(region, true, true)

	r1 := metapb.Region{Id: 1, RegionEpoch: &metapb.RegionEpoch{Version: 9, ConfVer: 10}}
	r2 := metapb.Region{Id: 1, RegionEpoch: &metapb.RegionEpoch{Version: 10, ConfVer: 9}}

	bo := retry.NewBackofferWithVars(context.Background(), 2000000, nil)

	_, err := cache.OnRegionEpochNotMatch(bo, &RPCContext{Region: region.VerID()}, []*metapb.Region{&r1})
	s.Nil(err)
	_, err = cache.OnRegionEpochNotMatch(bo, &RPCContext{Region: region.VerID()}, []*metapb.Region{&r2})
	s.Nil(err)
	s.Equal(bo.ErrorsNum(), 2)
}

func (s *testRegionCacheSuite) TestRegionEpochAheadOfTiKVRedact() {
	old := pingcaperrors.RedactLogEnabled.Load()
	s.T().Cleanup(func() { pingcaperrors.RedactLogEnabled.Store(old) })

	pdCli := &CodecPDClient{mocktikv.NewPDClient(s.cluster), apicodec.NewCodecV1(apicodec.ModeTxn)}
	cache := NewRegionCache(pdCli)
	defer cache.Close()

	region := createSampleRegion([]byte("secret-start"), []byte("secret-end"))
	region.meta.Id = 1
	region.meta.RegionEpoch = &metapb.RegionEpoch{Version: 10, ConfVer: 10}
	cache.insertRegionToCache(region, true, true)
	current := &metapb.Region{Id: 1, StartKey: []byte("secret-start"), EndKey: []byte("secret-end"), RegionEpoch: &metapb.RegionEpoch{Version: 9, ConfVer: 10}}

	for _, redacted := range []bool{false, true} {
		mode := pingcaperrors.RedactLogDisable
		if redacted {
			mode = pingcaperrors.RedactLogEnable
		}
		pingcaperrors.RedactLogEnabled.Store(mode)

		core, logs := observer.New(zap.InfoLevel)
		ctx := context.WithValue(context.Background(), logutil.CtxLogKey, zap.New(core))
		bo := retry.NewBackofferWithVars(ctx, 2000000, nil)
		rpcCtx := &RPCContext{Region: region.VerID(), Meta: region.GetMeta()}
		needRetry, err := cache.OnRegionEpochNotMatch(bo, rpcCtx, []*metapb.Region{current})
		s.True(needRetry)
		s.Nil(err)

		entries := logs.FilterMessage("region epoch is ahead of tikv").All()
		s.Len(entries, 1)
		msg := fmt.Sprint(entries[0].ContextMap()["error"])
		s.Contains(msg, "region epoch is ahead of tikv")
		if redacted {
			s.NotContains(msg, "secret")
		} else {
			s.Contains(msg, "secret-start")
		}
	}
}

func TestRPCContextStringRedact(t *testing.T) {
	old := pingcaperrors.RedactLogEnabled.Load()
	defer pingcaperrors.RedactLogEnabled.Store(old)

	meta := &metapb.Region{
		Id:          1,
		StartKey:    []byte("secret-start"),
		EndKey:      []byte("secret-end"),
		RegionEpoch: &metapb.RegionEpoch{ConfVer: 2, Version: 3},
		Peers:       []*metapb.Peer{{Id: 11, StoreId: 101}},
	}
	rpcCtx := &RPCContext{
		Region: RegionVerID{id: 1, confVer: 2, ver: 3},
		Meta:   meta,
		Peer:   meta.Peers[0],
		Addr:   "store1",
	}

	pingcaperrors.RedactLogEnabled.Store(pingcaperrors.RedactLogDisable)
	plain := rpcCtx.String()
	require.Contains(t, plain, "secret-start")
	require.Contains(t, plain, "secret-end")

	for _, mode := range []string{pingcaperrors.RedactLogEnable, pingcaperrors.RedactLogMarker} {
		pingcaperrors.RedactLogEnabled.Store(mode)
		for _, str := range []string{rpcCtx.String(), fmt.Sprintf("ctx: %v", rpcCtx), fmt.Sprintf("%+v", rpcCtx)} {
			require.NotContains(t, str, "secret")
			require.Contains(t, str, "region ID: 1")
			require.Contains(t, str, "store_id:101")
			require.Contains(t, str, "addr: store1")
		}
		// The region meta itself must not be modified.
		require.Equal(t, []byte("secret-start"), meta.StartKey)
	}

	// A nil meta is rendered the same way with and without redaction.
	pingcaperrors.RedactLogEnabled.Store(pingcaperrors.RedactLogEnable)
	nilMeta := &RPCContext{Region: RegionVerID{id: 1}}
	redacted := nilMeta.String()
	pingcaperrors.RedactLogEnabled.Store(pingcaperrors.RedactLogDisable)
	require.Equal(t, nilMeta.String(), redacted)
}

func (s *testRegionCacheSuite) TestRegionEpochOnTiFlash() {
	// add store3 as tiflash
	store3 := s.cluster.AllocID()
	peer3 := s.cluster.AllocID()
	s.cluster.UpdateStoreAddr(s.store1, s.storeAddr(s.store1), &metapb.StoreLabel{Key: "engine", Value: "tiflash"})
	s.cluster.AddStore(store3, s.storeAddr(store3))
	s.cluster.AddPeer(s.region1, store3, peer3)
	s.cluster.ChangeLeader(s.region1, peer3)

	// pre-load region cache
	loc1, err := s.cache.LocateKey(s.bo, []byte("a"))
	s.Nil(err)
	s.Equal(loc1.Region.id, s.region1)
	lctx, err := s.cache.GetTiKVRPCContext(s.bo, loc1.Region, kv.ReplicaReadLeader, 0)
	s.Nil(err)
	s.Equal(lctx.Peer.Id, peer3)

	// epoch-not-match on tiflash
	ctxTiFlash, _, err := s.cache.GetTiFlashRPCContext(s.bo, loc1.Region, true, LabelFilterNoTiFlashWriteNode)
	s.Nil(err)
	s.Equal(ctxTiFlash.Peer.Id, s.peer1)
	ctxTiFlash.Peer.Role = metapb.PeerRole_Learner
	r := ctxTiFlash.Meta
	reqSend := NewRegionRequestSender(s.cache, nil, oracle.NoopReadTSValidator{})
	regionErr := &errorpb.Error{EpochNotMatch: &errorpb.EpochNotMatch{CurrentRegions: []*metapb.Region{r}}}
	(&sendReqState{RegionRequestSender: reqSend}).onRegionError(s.bo, ctxTiFlash, nil, regionErr)

	// check leader read should not go to tiflash
	lctx, err = s.cache.GetTiKVRPCContext(s.bo, loc1.Region, kv.ReplicaReadLeader, 0)
	s.Nil(err)
	s.NotEqual(lctx.Peer.Id, s.peer1)
}

const regionSplitKeyFormat = "t%08d"

func createClusterWithStoresAndRegions(regionCnt, storeCount int) *mocktikv.Cluster {
	cluster := mocktikv.NewCluster(mocktikv.MustNewMVCCStore())
	_, _, regionID, _ := mocktikv.BootstrapWithMultiStores(cluster, storeCount)
	for i := 0; i < regionCnt; i++ {
		rawKey := []byte(fmt.Sprintf(regionSplitKeyFormat, i))
		ids := cluster.AllocIDs(4)
		// Make leaders equally distributed on the 3 stores.
		storeID := ids[0]
		peerIDs := ids[1:]
		leaderPeerID := peerIDs[i%3]
		cluster.SplitRaw(regionID, storeID, rawKey, peerIDs, leaderPeerID)
		regionID = ids[0]
	}
	return cluster
}

func loadRegionsToCache(cache *RegionCache, regionCnt int) {
	for i := 0; i < regionCnt; i++ {
		rawKey := []byte(fmt.Sprintf(regionSplitKeyFormat, i))
		cache.LocateKey(retry.NewBackofferWithVars(context.Background(), 1, nil), rawKey)
	}
}

func TestTiFlashComputeStoresKeyspaceFilter(t *testing.T) {
	mvccStore := mocktikv.MustNewMVCCStore()
	defer mvccStore.Close()

	engineLabel := &metapb.StoreLabel{Key: tikvrpc.EngineLabelKey, Value: tikvrpc.EngineLabelTiFlashCompute}
	keyspaceLabel := func(name string) *metapb.StoreLabel {
		return &metapb.StoreLabel{Key: tikvrpc.KeyspaceLabelKey, Value: name}
	}
	cluster := mocktikv.NewCluster(mvccStore)
	// store1 has no keyspace label so it is shared by every keyspace, store2 is
	// dedicated to KS1, store3 is dedicated to KS2, and store4 declares an empty
	// keyspace label value, which is treated the same as no label at all.
	cluster.AddStore(1, "shared:3930", engineLabel)
	cluster.AddStore(2, "ks1:3930", engineLabel, keyspaceLabel("KS1"))
	cluster.AddStore(3, "ks2:3930", engineLabel, keyspaceLabel("KS2"))
	cluster.AddStore(4, "empty:3930", engineLabel, keyspaceLabel(""))

	listComputeStoreAddrs := func(t *testing.T, cache *RegionCache) []string {
		re := require.New(t)
		stores, err := cache.GetTiFlashComputeStores(retry.NewNoopBackoff(context.Background()))
		re.NoError(err)
		addrs := make([]string, 0, len(stores))
		for _, store := range stores {
			addrs = append(addrs, store.GetAddr())
		}
		return addrs
	}

	t.Run("API V1 returns only shared compute stores", func(t *testing.T) {
		re := require.New(t)
		// API V1 has no keyspace concept, so it can only use the stores that
		// are shared by all keyspaces. Stores bound to a keyspace are excluded.
		cache := NewRegionCache(NewCodecPDClient(apicodec.ModeTxn, mocktikv.NewPDClient(cluster)))
		defer cache.Close()
		re.ElementsMatch(
			[]string{"shared:3930", "empty:3930"},
			listComputeStoreAddrs(t, cache),
		)
	})

	t.Run("API V2 prefers stores dedicated to the keyspace", func(t *testing.T) {
		re := require.New(t)
		// mockPDClient always returns the same meta regardless of the requested
		// name, so requesting a name different from meta.Name proves that the
		// filter follows the meta reported by PD instead of the construction
		// parameter.
		meta := &keyspacepb.KeyspaceMeta{
			Name:     "KS1",
			State:    keyspacepb.KeyspaceState_ENABLED,
			Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 1},
		}
		pdClient := &mockPDClient{Client: mocktikv.NewPDClient(cluster), meta: meta}
		codecPDClient, err := NewCodecPDClientWithKeyspace(apicodec.ModeTxn, pdClient, "some-other-keyspace")
		re.NoError(err)
		cache := NewRegionCache(codecPDClient)
		defer cache.Close()
		// A store is dedicated to KS1, so the shared stores are excluded even
		// though they are allowed to serve every keyspace.
		re.ElementsMatch(
			[]string{"ks1:3930"},
			listComputeStoreAddrs(t, cache),
		)
	})

	t.Run("API V2 falls back to shared stores when the dedicated store is Offline", func(t *testing.T) {
		re := require.New(t)
		// The store dedicated to KS1 has been recycled and reports Offline in PD.
		// Non-Up stores do not count as dedicated, so the shared stores must be
		// used as the fallback instead of keeping the keyspace unavailable until
		// the store record is removed.
		cluster.StopStore(2)
		defer cluster.StartStore(2)
		meta := &keyspacepb.KeyspaceMeta{
			Name:     "KS1",
			State:    keyspacepb.KeyspaceState_ENABLED,
			Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 1},
		}
		pdClient := &mockPDClient{Client: mocktikv.NewPDClient(cluster), meta: meta}
		codecPDClient, err := NewCodecPDClientWithKeyspace(apicodec.ModeTxn, pdClient, "KS1")
		re.NoError(err)
		cache := NewRegionCache(codecPDClient)
		defer cache.Close()
		re.ElementsMatch(
			[]string{"shared:3930", "empty:3930"},
			listComputeStoreAddrs(t, cache),
		)
	})

	t.Run("API V2 falls back to shared stores when the dedicated store is Tombstone", func(t *testing.T) {
		re := require.New(t)
		// Tombstone is the final state of a recycled store. It does not count as
		// dedicated either, so the keyspace falls back to the shared stores.
		cluster.MarkTombstone(2)
		defer cluster.StartStore(2)
		meta := &keyspacepb.KeyspaceMeta{
			Name:     "KS1",
			State:    keyspacepb.KeyspaceState_ENABLED,
			Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 1},
		}
		pdClient := &mockPDClient{Client: mocktikv.NewPDClient(cluster), meta: meta}
		codecPDClient, err := NewCodecPDClientWithKeyspace(apicodec.ModeTxn, pdClient, "KS1")
		re.NoError(err)
		cache := NewRegionCache(codecPDClient)
		defer cache.Close()
		re.ElementsMatch(
			[]string{"shared:3930", "empty:3930"},
			listComputeStoreAddrs(t, cache),
		)
	})

	t.Run("API V2 falls back to shared stores without a dedicated store", func(t *testing.T) {
		re := require.New(t)
		meta := &keyspacepb.KeyspaceMeta{
			Name:     "KS3",
			State:    keyspacepb.KeyspaceState_ENABLED,
			Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 3},
		}
		pdClient := &mockPDClient{Client: mocktikv.NewPDClient(cluster), meta: meta}
		codecPDClient, err := NewCodecPDClientWithKeyspace(apicodec.ModeTxn, pdClient, "KS3")
		re.NoError(err)
		cache := NewRegionCache(codecPDClient)
		defer cache.Close()
		// No store is dedicated to KS3, so the shared stores are used instead.
		// Stores dedicated to other keyspaces are still filtered out.
		re.ElementsMatch(
			[]string{"shared:3930", "empty:3930"},
			listComputeStoreAddrs(t, cache),
		)
	})

	t.Run("API V2 prefers the Up dedicated store over a recycled one", func(t *testing.T) {
		re := require.New(t)
		// KS1 has an Up dedicated store (5) and a recycled dedicated store (2).
		// Only the Up one is used, and the shared stores stay excluded.
		cluster.AddStore(5, "ks1b:3930", engineLabel, keyspaceLabel("KS1"))
		defer cluster.RemoveStore(5)
		cluster.StopStore(2)
		defer cluster.StartStore(2)
		meta := &keyspacepb.KeyspaceMeta{
			Name:     "KS1",
			State:    keyspacepb.KeyspaceState_ENABLED,
			Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 1},
		}
		pdClient := &mockPDClient{Client: mocktikv.NewPDClient(cluster), meta: meta}
		codecPDClient, err := NewCodecPDClientWithKeyspace(apicodec.ModeTxn, pdClient, "KS1")
		re.NoError(err)
		cache := NewRegionCache(codecPDClient)
		defer cache.Close()
		re.ElementsMatch(
			[]string{"ks1b:3930"},
			listComputeStoreAddrs(t, cache),
		)
	})
}

func (s *testRegionCacheSuite) TestListRegionIDsInCache() {
	// ['' - 'm' - 'z']
	region2 := s.cluster.AllocID()
	newPeers := s.cluster.AllocIDs(2)
	s.cluster.Split(s.region1, region2, []byte("m"), newPeers, newPeers[0])

	regionIDs, err := s.cache.ListRegionIDsInKeyRange(s.bo, []byte("a"), []byte("z"))
	s.Nil(err)
	s.Equal(regionIDs, []uint64{s.region1, region2})
	regionIDs, err = s.cache.ListRegionIDsInKeyRange(s.bo, []byte("m"), []byte("z"))
	s.Nil(err)
	s.Equal(regionIDs, []uint64{region2})

	regionIDs, err = s.cache.ListRegionIDsInKeyRange(s.bo, []byte("a"), []byte("m"))
	s.Nil(err)
	s.Equal(regionIDs, []uint64{s.region1, region2})
}

func (s *testRegionCacheSuite) TestScanRegions() {
	// Split at "a", "b", "c", "d"
	regions := s.cluster.AllocIDs(4)
	regions = append([]uint64{s.region1}, regions...)

	peers := [][]uint64{{s.peer1, s.peer2}}
	for i := 0; i < 4; i++ {
		peers = append(peers, s.cluster.AllocIDs(2))
	}

	for i := 0; i < 4; i++ {
		s.cluster.Split(regions[i], regions[i+1], []byte{'a' + byte(i)}, peers[i+1], peers[i+1][0])
	}

	scannedRegions, err := s.cache.scanRegions(s.bo, []byte(""), nil, 100, true)
	s.Nil(err)
	s.Equal(len(scannedRegions), 5)
	for i := 0; i < 5; i++ {
		r := scannedRegions[i]
		_, p, _, _ := r.WorkStorePeer(r.getStore())

		s.Equal(r.meta.Id, regions[i])
		s.Equal(p.Id, peers[i][0])
	}

	scannedRegions, err = s.cache.scanRegions(s.bo, []byte("a"), nil, 3, true)
	s.Nil(err)
	s.Equal(len(scannedRegions), 3)
	for i := 1; i < 4; i++ {
		r := scannedRegions[i-1]
		_, p, _, _ := r.WorkStorePeer(r.getStore())

		s.Equal(r.meta.Id, regions[i])
		s.Equal(p.Id, peers[i][0])
	}

	scannedRegions, err = s.cache.scanRegions(s.bo, []byte("a1"), nil, 1, true)
	s.Nil(err)
	s.Equal(len(scannedRegions), 1)

	r0 := scannedRegions[0]
	_, p0, _, _ := r0.WorkStorePeer(r0.getStore())
	s.Equal(r0.meta.Id, regions[1])
	s.Equal(p0.Id, peers[1][0])

	// Test region with no leader
	s.cluster.GiveUpLeader(regions[1])
	s.cluster.GiveUpLeader(regions[3])
	scannedRegions, err = s.cache.scanRegions(s.bo, []byte(""), nil, 5, true)
	s.Nil(err)
	for i := 0; i < 3; i++ {
		r := scannedRegions[i]
		_, p, _, _ := r.WorkStorePeer(r.getStore())

		s.Equal(r.meta.Id, regions[i*2])
		s.Equal(p.Id, peers[i*2][0])
	}
}

func (s *testRegionCacheSuite) TestBatchLoadRegions() {
	// Split at "a", "b", "c", "d"
	regions := s.cluster.AllocIDs(4)
	regions = append([]uint64{s.region1}, regions...)

	peers := [][]uint64{{s.peer1, s.peer2}}
	for i := 0; i < 4; i++ {
		peers = append(peers, s.cluster.AllocIDs(2))
	}

	for i := 0; i < 4; i++ {
		s.cluster.Split(regions[i], regions[i+1], []byte{'a' + byte(i)}, peers[i+1], peers[i+1][0])
	}

	testCases := []struct {
		startKey      []byte
		endKey        []byte
		limit         int
		expectKey     []byte
		expectRegions []uint64
	}{
		{[]byte(""), []byte("a"), 1, []byte("a"), []uint64{regions[0]}},
		{[]byte("a"), []byte("b1"), 2, []byte("c"), []uint64{regions[1], regions[2]}},
		{[]byte("a1"), []byte("d"), 2, []byte("c"), []uint64{regions[1], regions[2]}},
		{[]byte("c"), []byte("c1"), 2, nil, []uint64{regions[3]}},
		{[]byte("d"), nil, 2, nil, []uint64{regions[4]}},
	}

	for _, tc := range testCases {
		key, err := s.cache.BatchLoadRegionsFromKey(s.bo, tc.startKey, tc.limit)
		s.Nil(err)
		if tc.expectKey != nil {
			s.Equal(key, tc.expectKey)
		} else {
			s.Len(key, 0)
		}
		loadRegions, err := s.cache.BatchLoadRegionsWithKeyRange(s.bo, tc.startKey, tc.endKey, tc.limit)
		s.Nil(err)
		s.Len(loadRegions, len(tc.expectRegions))
		for i := range loadRegions {
			s.Equal(loadRegions[i].GetID(), tc.expectRegions[i])
		}
	}

	s.checkCache(len(regions))
}

func (s *testRegionCacheSuite) TestFollowerReadFallback() {
	// 3 nodes and no.1 is leader.
	store3 := s.cluster.AllocID()
	peer3 := s.cluster.AllocID()
	s.cluster.AddStore(store3, s.storeAddr(store3))
	s.cluster.AddPeer(s.region1, store3, peer3)
	s.cluster.ChangeLeader(s.region1, s.peer1)

	loc, err := s.cache.LocateKey(s.bo, []byte("a"))
	s.Nil(err)
	ctx, err := s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadLeader, 0)
	s.Nil(err)
	s.Equal(ctx.Peer.Id, s.peer1)
	s.Equal(len(ctx.Meta.Peers), 3)

	// verify follower to be store2 and store3
	ctxFollower1, err := s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadFollower, 0)
	s.Nil(err)
	s.Equal(ctxFollower1.Peer.Id, s.peer2)
	ctxFollower2, err := s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadFollower, 1)
	s.Nil(err)
	s.Equal(ctxFollower2.Peer.Id, peer3)
	s.NotEqual(ctxFollower1.Peer.Id, ctxFollower2.Peer.Id)

	// send fail on store2, next follower read is going to fallback to store3
	s.cache.OnSendFail(s.bo, ctxFollower1, false, errors.New("test error"))
	ctx, err = s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadFollower, 0)
	s.Nil(err)
	s.Equal(ctx.Peer.Id, peer3)
}

func (s *testRegionCacheSuite) TestMixedReadFallback() {
	// 3 nodes and no.1 is leader.
	store3 := s.cluster.AllocID()
	peer3 := s.cluster.AllocID()
	s.cluster.AddStore(store3, s.storeAddr(store3))
	s.cluster.AddPeer(s.region1, store3, peer3)
	s.cluster.ChangeLeader(s.region1, s.peer1)

	loc, err := s.cache.LocateKey(s.bo, []byte("a"))
	s.Nil(err)
	ctx, err := s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadLeader, 0)
	s.Nil(err)
	s.Equal(ctx.Peer.Id, s.peer1)
	s.Equal(len(ctx.Meta.Peers), 3)

	// verify follower to be store1, store2 and store3
	ctxFollower1, err := s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadMixed, 0)
	s.Nil(err)
	s.Equal(ctxFollower1.Peer.Id, s.peer1)

	ctxFollower2, err := s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadMixed, 1)
	s.Nil(err)
	s.Equal(ctxFollower2.Peer.Id, s.peer2)

	ctxFollower3, err := s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadMixed, 2)
	s.Nil(err)
	s.Equal(ctxFollower3.Peer.Id, peer3)

	// send fail on store2, next follower read is going to fallback to store3
	s.cache.OnSendFail(s.bo, ctxFollower1, false, errors.New("test error"))
	ctx, err = s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadMixed, 0)
	s.Nil(err)
	s.Equal(ctx.Peer.Id, s.peer2)
}

func (s *testRegionCacheSuite) TestPeersLenChange() {
	// 2 peers [peer1, peer2] and let peer2 become leader
	loc, err := s.cache.LocateKey(s.bo, []byte("a"))
	s.Nil(err)
	s.cache.UpdateLeader(loc.Region, &metapb.Peer{Id: s.peer2, StoreId: s.store2}, 0)

	// current leader is peer2 in [peer1, peer2]
	loc, err = s.cache.LocateKey(s.bo, []byte("a"))
	s.Nil(err)
	ctx, err := s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadLeader, 0)
	s.Nil(err)
	s.Equal(ctx.Peer.StoreId, s.store2)

	// simulate peer1 became down in kv heartbeat and loaded before response back.
	cpMeta := &metapb.Region{
		Id:          ctx.Meta.Id,
		StartKey:    ctx.Meta.StartKey,
		EndKey:      ctx.Meta.EndKey,
		RegionEpoch: ctx.Meta.RegionEpoch,
		Peers:       make([]*metapb.Peer, len(ctx.Meta.Peers)),
	}
	copy(cpMeta.Peers, ctx.Meta.Peers)
	cpRegion := &router.Region{
		Meta:      cpMeta,
		DownPeers: []*metapb.Peer{{Id: s.peer1, StoreId: s.store1}},
	}
	region, err := newRegion(s.bo, s.cache, cpRegion)
	s.Nil(err)
	s.cache.insertRegionToCache(region, true, true)

	// OnSendFail should not panic
	s.cache.OnSendFail(retry.NewNoopBackoff(context.Background()), ctx, false, errors.New("send fail"))
}

func (s *testRegionCacheSuite) TestPeersLenChangedByWitness() {
	// 2 peers [peer1, peer2] and let peer2 become leader
	loc, err := s.cache.LocateKey(s.bo, []byte("a"))
	s.Nil(err)
	s.cache.UpdateLeader(loc.Region, &metapb.Peer{Id: s.peer2, StoreId: s.store2}, 0)

	// current leader is peer2 in [peer1, peer2]
	loc, err = s.cache.LocateKey(s.bo, []byte("a"))
	s.Nil(err)
	ctx, err := s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadLeader, 0)
	s.Nil(err)
	s.Equal(ctx.Peer.StoreId, s.store2)

	// simulate peer1 become witness in kv heartbeat and loaded before response back.
	cpMeta := &metapb.Region{
		Id:          ctx.Meta.Id,
		StartKey:    ctx.Meta.StartKey,
		EndKey:      ctx.Meta.EndKey,
		RegionEpoch: ctx.Meta.RegionEpoch,
		Peers:       make([]*metapb.Peer, len(ctx.Meta.Peers)),
	}
	copy(cpMeta.Peers, ctx.Meta.Peers)
	for _, peer := range cpMeta.Peers {
		if peer.Id == s.peer1 {
			peer.IsWitness = true
		}
	}
	cpRegion := &router.Region{Meta: cpMeta}
	region, err := newRegion(s.bo, s.cache, cpRegion)
	s.Nil(err)
	s.cache.insertRegionToCache(region, true, true)

	// OnSendFail should not panic
	s.cache.OnSendFail(retry.NewNoopBackoff(context.Background()), ctx, false, errors.New("send fail"))
}

func createSampleRegion(startKey, endKey []byte) *Region {
	return &Region{
		meta: &metapb.Region{
			StartKey: startKey,
			EndKey:   endKey,
		},
	}
}

func (s *testRegionCacheSuite) TestContains() {
	s.True(createSampleRegion(nil, nil).Contains([]byte{}))
	s.True(createSampleRegion(nil, nil).Contains([]byte{10}))
	s.False(createSampleRegion([]byte{10}, nil).Contains([]byte{}))
	s.False(createSampleRegion([]byte{10}, nil).Contains([]byte{9}))
	s.True(createSampleRegion([]byte{10}, nil).Contains([]byte{10}))
	s.True(createSampleRegion(nil, []byte{10}).Contains([]byte{}))
	s.True(createSampleRegion(nil, []byte{10}).Contains([]byte{9}))
	s.False(createSampleRegion(nil, []byte{10}).Contains([]byte{10}))
	s.False(createSampleRegion([]byte{10}, []byte{20}).Contains([]byte{}))
	s.True(createSampleRegion([]byte{10}, []byte{20}).Contains([]byte{15}))
	s.False(createSampleRegion([]byte{10}, []byte{20}).Contains([]byte{30}))
}

func (s *testRegionCacheSuite) TestContainsByEnd() {
	s.True(createSampleRegion(nil, nil).ContainsByEnd([]byte{}))
	s.True(createSampleRegion(nil, nil).ContainsByEnd([]byte{10}))
	s.True(createSampleRegion([]byte{10}, nil).ContainsByEnd([]byte{}))
	s.False(createSampleRegion([]byte{10}, nil).ContainsByEnd([]byte{10}))
	s.True(createSampleRegion([]byte{10}, nil).ContainsByEnd([]byte{11}))
	s.False(createSampleRegion(nil, []byte{10}).ContainsByEnd([]byte{}))
	s.True(createSampleRegion(nil, []byte{10}).ContainsByEnd([]byte{10}))
	s.False(createSampleRegion(nil, []byte{10}).ContainsByEnd([]byte{11}))
	s.False(createSampleRegion([]byte{10}, []byte{20}).ContainsByEnd([]byte{}))
	s.True(createSampleRegion([]byte{10}, []byte{20}).ContainsByEnd([]byte{15}))
	s.False(createSampleRegion([]byte{10}, []byte{20}).ContainsByEnd([]byte{30}))
}

func (s *testRegionCacheSuite) TestSwitchPeerWhenNoLeader() {
	var prevCtx *RPCContext
	for i := 0; i <= len(s.cluster.GetAllStores()); i++ {
		loc, err := s.cache.LocateKey(s.bo, []byte("a"))
		s.Nil(err)
		ctx, err := s.cache.GetTiKVRPCContext(s.bo, loc.Region, kv.ReplicaReadLeader, 0)
		s.Nil(err)
		if prevCtx == nil {
			s.Equal(i, 0)
		} else {
			s.NotEqual(ctx.AccessIdx, prevCtx.AccessIdx)
			s.NotEqual(ctx.Peer, prevCtx.Peer)
		}
		s.cache.InvalidateCachedRegionWithReason(loc.Region, NoLeader)
		s.Equal(s.cache.GetCachedRegionWithRLock(loc.Region).invalidReason, NoLeader)
		prevCtx = ctx
	}
}

func BenchmarkOnRequestFail(b *testing.B) {
	/*
			This benchmark simulate many concurrent requests call OnSendRequestFail method
			after failed on a store, validate that on this scene, requests don't get blocked on the
		    RegionCache lock.
	*/
	regionCnt, storeCount := 998, 3
	cluster := createClusterWithStoresAndRegions(regionCnt, storeCount)
	cache := NewRegionCache(mocktikv.NewPDClient(cluster))
	defer cache.Close()
	loadRegionsToCache(cache, regionCnt)
	bo := retry.NewBackofferWithVars(context.Background(), 1, nil)
	loc, err := cache.LocateKey(bo, []byte{})
	if err != nil {
		b.Fatal(err)
	}
	region, _ := cache.searchCachedRegionByID(loc.Region.id)
	b.ResetTimer()
	regionStore := region.getStore()
	store, peer, accessIdx, _ := region.WorkStorePeer(regionStore)
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			rpcCtx := &RPCContext{
				Region:     loc.Region,
				Meta:       region.meta,
				AccessIdx:  accessIdx,
				Peer:       peer,
				Store:      store,
				AccessMode: tiKVOnly,
			}
			r := cache.GetCachedRegionWithRLock(rpcCtx.Region)
			if r != nil {
				r.getStore().switchNextTiKVPeer(r, rpcCtx.AccessIdx)
			}
		}
	})
	if len(cache.mu.regions) != regionCnt*2/3 {
		b.Fatal(len(cache.mu.regions))
	}
}

func (s *testRegionCacheSuite) TestNoBackoffWhenFailToDecodeRegion() {
	region2 := s.cluster.AllocID()
	newPeers := s.cluster.AllocIDs(2)
	k := []byte("k")
	// Use SplitRaw to split a region with non-memcomparable range keys.
	s.cluster.SplitRaw(s.region1, region2, k, newPeers, newPeers[0])
	_, err := s.cache.LocateKey(s.bo, k)
	s.NotNil(err)
	s.Equal(0, s.bo.GetTotalBackoffTimes())
	_, err = s.cache.LocateRegionByID(s.bo, region2)
	s.NotNil(err)
	s.Equal(0, s.bo.GetTotalBackoffTimes())
	_, err = s.cache.scanRegions(s.bo, []byte{}, []byte{}, 10, true)
	s.NotNil(err)
	s.Equal(0, s.bo.GetTotalBackoffTimes())
}

func (s *testRegionCacheSuite) TestBuckets() {
	// proto.Clone clones []byte{} to nil and [][]byte{nil or []byte{}} to [][]byte{[]byte{}}.
	// nilToEmtpyBytes unifies it for tests.
	nilToEmtpyBytes := func(s []byte) []byte {
		if s == nil {
			s = []byte{}
		}
		return s
	}

	// 1. cached region contains buckets information fetched from PD.
	r, _ := s.cluster.GetRegion(s.region1)
	defaultBuckets := &metapb.Buckets{
		RegionId: s.region1,
		Version:  uint64(time.Now().Nanosecond()),
		Keys:     [][]byte{nilToEmtpyBytes(r.GetStartKey()), []byte("a"), []byte("b"), nilToEmtpyBytes(r.GetEndKey())},
	}
	s.cluster.SplitRegionBuckets(s.region1, defaultBuckets.Keys, defaultBuckets.Version)

	cachedRegion := s.getRegion([]byte("a"))
	s.Equal(s.region1, cachedRegion.GetID())
	buckets := cachedRegion.getStore().buckets
	s.Equal(defaultBuckets, buckets)

	// test locateBucket
	loc, err := s.cache.LocateKey(s.bo, []byte("a"))
	s.NotNil(loc)
	s.Nil(err)
	s.Equal(buckets, loc.Buckets)
	s.Equal(buckets.GetVersion(), loc.GetBucketVersion())
	for _, key := range [][]byte{{}, {'a' - 1}, []byte("a"), []byte("a0"), []byte("b"), []byte("c")} {
		b := loc.locateBucket(key)
		s.NotNil(b)
		s.True(b.Contains(key))
	}
	// Modify the buckets manually to mock stale information.
	loc.Buckets = proto.Clone(loc.Buckets).(*metapb.Buckets)
	loc.Buckets.Keys = [][]byte{[]byte("b"), []byte("c"), []byte("d")}
	for _, key := range [][]byte{[]byte("a"), []byte("d"), []byte("e")} {
		b := loc.locateBucket(key)
		s.Nil(b)
	}

	// 2. insertRegionToCache keeps old buckets information if needed.
	fakeRegion := &Region{
		meta:          cachedRegion.meta,
		syncFlags:     cachedRegion.syncFlags,
		ttl:           cachedRegion.ttl,
		invalidReason: cachedRegion.invalidReason,
	}
	fakeRegion.setStore(cachedRegion.getStore().clone())
	// no buckets
	fakeRegion.getStore().buckets = nil
	s.cache.insertRegionToCache(fakeRegion, true, true)
	cachedRegion = s.getRegion([]byte("a"))
	s.Equal(defaultBuckets, cachedRegion.getStore().buckets)
	// stale buckets
	fakeRegion.getStore().buckets = &metapb.Buckets{Version: defaultBuckets.Version - 1}
	s.cache.insertRegionToCache(fakeRegion, true, true)
	cachedRegion = s.getRegion([]byte("a"))
	s.Equal(defaultBuckets, cachedRegion.getStore().buckets)
	// new buckets
	newBuckets := &metapb.Buckets{
		RegionId: buckets.RegionId,
		Version:  defaultBuckets.Version + 1,
		Keys:     buckets.Keys,
	}
	fakeRegion.getStore().buckets = newBuckets
	s.cache.insertRegionToCache(fakeRegion, true, true)
	cachedRegion = s.getRegion([]byte("a"))
	s.Equal(newBuckets, cachedRegion.getStore().buckets)

	// 3. epochNotMatch keeps old buckets information.
	cachedRegion = s.getRegion([]byte("a"))
	newMeta := proto.Clone(cachedRegion.meta).(*metapb.Region)
	newMeta.RegionEpoch.Version++
	newMeta.RegionEpoch.ConfVer++
	_, err = s.cache.OnRegionEpochNotMatch(s.bo, &RPCContext{Region: cachedRegion.VerID(), Store: s.cache.stores.getOrInsertDefault(s.store1)}, []*metapb.Region{newMeta})
	s.Nil(err)
	cachedRegion = s.getRegion([]byte("a"))
	s.Equal(newBuckets, cachedRegion.getStore().buckets)

	// 4. test UpdateBuckets
	waitUpdateBuckets := func(expected *metapb.Buckets, key []byte) {
		var buckets *metapb.Buckets
		for i := 0; i < 10; i++ {
			buckets = s.getRegion(key).getStore().buckets
			if reflect.DeepEqual(expected, buckets) {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		s.Equal(expected, buckets)
	}

	cachedRegion = s.getRegion([]byte("a"))
	buckets = cachedRegion.getStore().buckets
	s.cache.UpdateBucketsIfNeeded(cachedRegion.VerID(), 0, buckets.GetVersion()-1)
	// don't update bucket if the new one's version is stale.
	waitUpdateBuckets(buckets, []byte("a"))

	// update buckets if it's nil.
	cachedRegion.getStore().buckets = nil
	// we should replace the version of `cacheRegion` because of stale.
	s.cluster.PutRegion(r.GetId(), newMeta.RegionEpoch.ConfVer, newMeta.RegionEpoch.Version, []uint64{s.store1, s.store2}, []uint64{s.peer1, s.peer2}, s.peer1)
	s.cluster.SplitRegionBuckets(cachedRegion.GetID(), defaultBuckets.Keys, defaultBuckets.Version)
	s.cache.UpdateBucketsIfNeeded(cachedRegion.VerID(), 0, defaultBuckets.GetVersion())
	waitUpdateBuckets(defaultBuckets, []byte("a"))

	// update buckets if the new one's version is greater than old one's.
	cachedRegion = s.getRegion([]byte("a"))
	newBuckets = &metapb.Buckets{
		RegionId: cachedRegion.GetID(),
		Version:  defaultBuckets.Version + 1,
		Keys:     [][]byte{nilToEmtpyBytes(r.GetStartKey()), []byte("a"), nilToEmtpyBytes(r.GetEndKey())},
	}
	s.cluster.SplitRegionBuckets(newBuckets.RegionId, newBuckets.Keys, newBuckets.Version)
	s.cache.UpdateBucketsIfNeeded(cachedRegion.VerID(), 0, newBuckets.GetVersion())
	waitUpdateBuckets(newBuckets, []byte("a"))
}

func (s *testRegionCacheSuite) TestLocateBucket() {
	// proto.Clone clones []byte{} to nil and [][]byte{nil or []byte{}} to [][]byte{[]byte{}}.
	// nilToEmtpyBytes unifies it for tests.
	nilToEmtpyBytes := func(s []byte) []byte {
		if s == nil {
			s = []byte{}
		}
		return s
	}
	r, _ := s.cluster.GetRegion(s.region1)

	// First test normal case: region start equals to the first bucket keys and
	// region end equals to the last bucket key
	bucketKeys := [][]byte{nilToEmtpyBytes(r.GetStartKey()), []byte("a"), []byte("b"), nilToEmtpyBytes(r.GetEndKey())}
	s.cluster.SplitRegionBuckets(s.region1, bucketKeys, uint64(time.Now().Nanosecond()))
	loc, err := s.cache.LocateKey(s.bo, []byte("a"))
	s.NotNil(loc)
	s.Nil(err)
	for _, key := range [][]byte{{}, {'a' - 1}, []byte("a"), []byte("a0"), []byte("b"), []byte("c")} {
		b := loc.locateBucket(key)
		s.NotNil(b)
		s.True(b.Contains(key))
	}

	// Then test cases where there's some holes in region start and the first bucket key
	// and in the last bucket key and region end
	bucketKeys = [][]byte{[]byte("a"), []byte("b")}
	bucketVersion := uint64(time.Now().Nanosecond())
	s.cluster.SplitRegionBuckets(s.region1, bucketKeys, bucketVersion)
	s.cache.UpdateBucketsIfNeeded(s.getRegion([]byte("a")).VerID(), 0, bucketVersion)
	// wait for region update
	time.Sleep(300 * time.Millisecond)
	loc, err = s.cache.LocateKey(s.bo, []byte("a"))
	s.NotNil(loc)
	s.Nil(err)
	for _, key := range [][]byte{{'a' - 1}, []byte("c")} {
		b := loc.locateBucket(key)
		s.Nil(b)
		b = loc.LocateBucket(key)
		s.NotNil(b)
		s.True(b.Contains(key))
	}
}

// TestBucketClampingToRegion tests that bucket boundaries exceeding region
// boundaries are clamped correctly.
func TestBucketClampingToRegion(t *testing.T) {
	tests := []struct {
		name            string
		regionStart     []byte
		regionEnd       []byte
		bucketStart     []byte
		bucketEnd       []byte
		wantStart       []byte
		wantEnd         []byte
		shouldBeClamped bool
	}{
		{
			name:            "bucket within region - no clamping",
			regionStart:     []byte("a"),
			regionEnd:       []byte("z"),
			bucketStart:     []byte("f"),
			bucketEnd:       []byte("m"),
			wantStart:       []byte("f"),
			wantEnd:         []byte("m"),
			shouldBeClamped: false,
		},
		{
			name:            "bucket start before region - clamp start",
			regionStart:     []byte("f"),
			regionEnd:       []byte("z"),
			bucketStart:     []byte("a"), // Before region start
			bucketEnd:       []byte("m"),
			wantStart:       []byte("f"), // Clamped to region start
			wantEnd:         []byte("m"),
			shouldBeClamped: true,
		},
		{
			name:            "bucket end after region - clamp end",
			regionStart:     []byte("a"),
			regionEnd:       []byte("m"),
			bucketStart:     []byte("f"),
			bucketEnd:       []byte("z"), // After region end
			wantStart:       []byte("f"),
			wantEnd:         []byte("m"), // Clamped to region end
			shouldBeClamped: true,
		},
		{
			name:            "bucket exceeds both boundaries - clamp both",
			regionStart:     []byte("f"),
			regionEnd:       []byte("m"),
			bucketStart:     []byte("a"), // Before region start
			bucketEnd:       []byte("z"), // After region end
			wantStart:       []byte("f"), // Clamped to region start
			wantEnd:         []byte("m"), // Clamped to region end
			shouldBeClamped: true,
		},
		{
			name:            "empty region start - bucket start not clamped",
			regionStart:     []byte{}, // Beginning of keyspace
			regionEnd:       []byte("m"),
			bucketStart:     []byte("a"),
			bucketEnd:       []byte("z"),
			wantStart:       []byte("a"),
			wantEnd:         []byte("m"), // Only end clamped
			shouldBeClamped: true,
		},
		{
			name:            "empty region end - bucket end not clamped",
			regionStart:     []byte("f"),
			regionEnd:       []byte{}, // End of keyspace (infinity)
			bucketStart:     []byte("a"),
			bucketEnd:       []byte("z"),
			wantStart:       []byte("f"), // Only start clamped
			wantEnd:         []byte("z"),
			shouldBeClamped: true,
		},
		{
			name:            "bucket completely before region - fallback to region",
			regionStart:     []byte("m"),
			regionEnd:       []byte("z"),
			bucketStart:     []byte("a"),
			bucketEnd:       []byte("f"), // Ends before region starts
			wantStart:       []byte("m"), // Falls back to region boundaries
			wantEnd:         []byte("z"),
			shouldBeClamped: true,
		},
		{
			name:            "bucket with empty startKey - clamp to region start",
			regionStart:     []byte("f"),
			regionEnd:       []byte("z"),
			bucketStart:     []byte{}, // Beginning of keyspace
			bucketEnd:       []byte("m"),
			wantStart:       []byte("f"), // Clamped to region start
			wantEnd:         []byte("m"),
			shouldBeClamped: true,
		},
		{
			name:            "bucket with empty endKey - clamp to region end",
			regionStart:     []byte("a"),
			regionEnd:       []byte("m"),
			bucketStart:     []byte("f"),
			bucketEnd:       []byte{}, // End of keyspace (infinity)
			wantStart:       []byte("f"),
			wantEnd:         []byte("m"), // Clamped to region end
			shouldBeClamped: true,
		},
		{
			name:            "bucket with empty startKey and region with empty startKey - no start clamping",
			regionStart:     []byte{}, // Beginning of keyspace
			regionEnd:       []byte("z"),
			bucketStart:     []byte{}, // Beginning of keyspace
			bucketEnd:       []byte("m"),
			wantStart:       []byte{}, // No clamping needed
			wantEnd:         []byte("m"),
			shouldBeClamped: false,
		},
		{
			name:            "bucket with empty endKey and region with empty endKey - no end clamping",
			regionStart:     []byte("a"),
			regionEnd:       []byte{}, // End of keyspace (infinity)
			bucketStart:     []byte("f"),
			bucketEnd:       []byte{}, // End of keyspace (infinity)
			wantStart:       []byte("f"),
			wantEnd:         []byte{}, // No clamping needed
			shouldBeClamped: false,
		},
		{
			name:            "bucket spanning full keyspace - clamp to region",
			regionStart:     []byte("f"),
			regionEnd:       []byte("m"),
			bucketStart:     []byte{},    // Beginning of keyspace
			bucketEnd:       []byte{},    // End of keyspace (infinity)
			wantStart:       []byte("f"), // Clamped to region start
			wantEnd:         []byte("m"), // Clamped to region end
			shouldBeClamped: true,
		},
		{
			name:            "infinity region - no clamping needed",
			regionStart:     []byte{}, // Beginning of keyspace
			regionEnd:       []byte{}, // End of keyspace (infinity)
			bucketStart:     []byte("a"),
			bucketEnd:       []byte("z"),
			wantStart:       []byte("a"),
			wantEnd:         []byte("z"),
			shouldBeClamped: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			loc := &KeyLocation{
				Region:   RegionVerID{id: 1},
				StartKey: tt.regionStart,
				EndKey:   tt.regionEnd,
			}
			bucket := &Bucket{
				StartKey: tt.bucketStart,
				EndKey:   tt.bucketEnd,
			}

			result := loc.clampBucketToRegion(bucket)

			if !bytes.Equal(result.StartKey, tt.wantStart) {
				t.Errorf("StartKey = %q, want %q", result.StartKey, tt.wantStart)
			}
			if !bytes.Equal(result.EndKey, tt.wantEnd) {
				t.Errorf("EndKey = %q, want %q", result.EndKey, tt.wantEnd)
			}

			// Verify that clamped bucket is different from original if clamping was expected
			isSameBucket := result == bucket
			if tt.shouldBeClamped && isSameBucket {
				t.Error("Expected bucket to be clamped (new object), but got same object")
			}
			if !tt.shouldBeClamped && !isSameBucket {
				t.Error("Expected no clamping (same object), but got new object")
			}
		})
	}
}

func (s *testRegionCacheSuite) TestLoadRegionsWithLeader() {
	// Split at "b", "c", "d", "e"
	regions := s.cluster.AllocIDs(4)
	regions = append([]uint64{s.region1}, regions...)

	peers := [][]uint64{{s.peer1, s.peer2}}
	for i := 0; i < 4; i++ {
		peers = append(peers, s.cluster.AllocIDs(2))
	}

	for i := 0; i < 4; i++ {
		s.cluster.Split(regions[i], regions[i+1], []byte{'b' + byte(i)}, peers[i+1], peers[i+1][0])
	}
	// retry load region should redirect to leader and succeed instead of returning stale region error.
	s.NoError(failpoint.Enable("tikvclient/mustLeader", `return`))
	s.T().Cleanup(func() {
		s.NoError(failpoint.Disable("tikvclient/mustLeader"))
	})
	region, err := s.cache.loadRegion(s.bo, []byte("a"), false, opt.WithAllowFollowerHandle(), opt.WithAllowRouterServiceHandle())
	s.Nil(err)
	s.Equal(region.GetID(), regions[0])
}

func (s *testRegionCacheSuite) TestRemoveIntersectingRegions() {
	// Split at "b", "c", "d", "e"
	regions := s.cluster.AllocIDs(4)
	regions = append([]uint64{s.region1}, regions...)

	peers := [][]uint64{{s.peer1, s.peer2}}
	for i := 0; i < 4; i++ {
		peers = append(peers, s.cluster.AllocIDs(2))
	}

	for i := 0; i < 4; i++ {
		s.cluster.Split(regions[i], regions[i+1], []byte{'b' + byte(i)}, peers[i+1], peers[i+1][0])
	}

	for c := 'a'; c <= 'e'; c++ {
		loc, err := s.cache.LocateKey(s.bo, []byte{byte(c)})
		s.Nil(err)
		s.Equal(loc.Region.GetID(), regions[c-'a'])
	}

	// merge all except the last region together
	for i := 1; i <= 3; i++ {
		s.cluster.Merge(regions[0], regions[i])
	}

	// Now the region cache contains stale information
	loc, err := s.cache.LocateKey(s.bo, []byte{'c'})
	s.Nil(err)
	s.NotEqual(loc.Region.GetID(), regions[0]) // This is incorrect, but is expected
	loc, err = s.cache.LocateKey(s.bo, []byte{'e'})
	s.Nil(err)
	s.Equal(loc.Region.GetID(), regions[4]) // 'e' is not merged yet, so it's still correct

	// If we insert the new region into the cache, the old intersecting regions will be removed.
	// And the result will be correct.
	region, err := s.cache.loadRegion(s.bo, []byte("c"), false)
	s.Nil(err)
	s.Equal(region.GetID(), regions[0])
	s.cache.insertRegionToCache(region, true, true)
	loc, err = s.cache.LocateKey(s.bo, []byte{'c'})
	s.Nil(err)
	s.Equal(loc.Region.GetID(), regions[0])
	s.checkCache(2)

	// Now, we merge the last region. This case tests against how we handle the empty end_key.
	s.cluster.Merge(regions[0], regions[4])
	region, err = s.cache.loadRegion(s.bo, []byte("e"), false)
	s.Nil(err)
	s.Equal(region.GetID(), regions[0])
	s.cache.insertRegionToCache(region, true, true)
	loc, err = s.cache.LocateKey(s.bo, []byte{'e'})
	s.Nil(err)
	s.Equal(loc.Region.GetID(), regions[0])
	s.checkCache(1)
}

func (s *testRegionCacheSuite) TestShouldNotRetryFlashback() {
	loc, err := s.cache.LocateKey(s.bo, []byte("a"))
	s.NotNil(loc)
	s.NoError(err)
	ctx, err := s.cache.GetTiKVRPCContext(retry.NewBackofferWithVars(context.Background(), 100, nil), loc.Region, kv.ReplicaReadLeader, 0)
	s.NotNil(ctx)
	s.NoError(err)
	reqSend := NewRegionRequestSender(s.cache, nil, oracle.NoopReadTSValidator{})
	shouldRetry, err := (&sendReqState{RegionRequestSender: reqSend}).onRegionError(s.bo, ctx, nil, &errorpb.Error{FlashbackInProgress: &errorpb.FlashbackInProgress{}})
	s.Error(err)
	s.False(shouldRetry)
	shouldRetry, err = (&sendReqState{RegionRequestSender: reqSend}).onRegionError(s.bo, ctx, nil, &errorpb.Error{FlashbackNotPrepared: &errorpb.FlashbackNotPrepared{}})
	s.Error(err)
	s.False(shouldRetry)

	shouldRetry, err = (&sendReqState{RegionRequestSender: reqSend}).onRegionError(s.bo, ctx, nil, &errorpb.Error{BucketVersionNotMatch: &errorpb.BucketVersionNotMatch{Keys: [][]byte{[]byte("a")}, Version: 1}})
	s.Nil(err)
	s.False(shouldRetry)
	ctx.Region.GetID()
	key, err := s.cache.LocateKey(s.bo, []byte("a"))
	s.Nil(err)
	s.Equal(key.Buckets.Keys, [][]byte{[]byte("a")})
	s.Equal(key.Buckets.Version, uint64(1))
}

func incompatibleRequestError(reason errorpb.IncompatibleRequestReason) *errorpb.Error {
	return &errorpb.Error{
		IncompatibleRequest: &errorpb.IncompatibleRequest{
			Reason:                          reason,
			Message:                         "the declared transaction protocol version is not compatible",
			ProvidedTxnProtocolVersion:      uint32(kvrpcpb.TxnProtocolVersion_TXN_VER_SUPPORT_SHARED_LOCK),
			MinCompatibleTxnProtocolVersion: uint32(kvrpcpb.TxnProtocolVersion_TXN_VER_LEGACY),
			MaxCompatibleTxnProtocolVersion: uint32(kvrpcpb.TxnProtocolVersion_TXN_VER_SUPPORT_INCOMPATIBLE_ERROR_HANDLING),
		},
	}
}

// TestShouldNotRetryIncompatibleRequest verifies that a structured compatibility
// rejection is terminal and is handled before any ordinary region-error logic.
func (s *testRegionCacheSuite) TestShouldNotRetryIncompatibleRequest() {
	loc, err := s.cache.LocateKey(s.bo, []byte("a"))
	s.NotNil(loc)
	s.NoError(err)

	bo := retry.NewBackofferWithVars(context.Background(), 100, nil)
	reqSend := NewRegionRequestSender(s.cache, nil, oracle.NoopReadTSValidator{})

	for _, tc := range []struct {
		name string
		err  *errorpb.Error
	}{
		{
			name: "unknown_reason",
			err:  incompatibleRequestError(errorpb.IncompatibleRequestReason(42)),
		},
		{
			name: "with_other_region_error_fields",
			err: func() *errorpb.Error {
				err := incompatibleRequestError(errorpb.IncompatibleRequestReason_IncompatibleRequestReasonTxnProtocolVersionOutOfRange)
				err.ServerIsBusy = &errorpb.ServerIsBusy{Reason: "txn_protocol_incompatible"}
				err.NotLeader = &errorpb.NotLeader{RegionId: s.region1}
				err.EpochNotMatch = &errorpb.EpochNotMatch{}
				err.RegionNotFound = &errorpb.RegionNotFound{RegionId: s.region1}
				err.KeyNotInRegion = &errorpb.KeyNotInRegion{RegionId: s.region1, Key: []byte("a")}
				return err
			}(),
		},
	} {
		s.Run(tc.name, func() {
			ctx, err := s.cache.GetTiKVRPCContext(bo, loc.Region, kv.ReplicaReadLeader, 0)
			s.NotNil(ctx)
			s.NoError(err)

			regionBefore := ctx.Region
			leaderBefore := ctx.Peer.GetStoreId()
			accessIdxBefore := ctx.AccessIdx
			storeBefore := ctx.Store
			cachedBefore := s.cache.GetCachedRegionWithRLock(regionBefore)
			backoffsBefore := bo.GetTotalBackoffTimes()

			shouldRetry, err := (&sendReqState{RegionRequestSender: reqSend}).onRegionError(bo, ctx, tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{}), tc.err)

			// A non-nil, typed, terminal error.
			s.False(shouldRetry)
			s.Error(err)
			var incompatible *tikverr.ErrIncompatibleRequest
			s.ErrorAs(err, &incompatible)
			s.Equal(tc.err.GetIncompatibleRequest(), incompatible.IncompatibleRequest)
			s.Equal(tc.err.GetIncompatibleRequest().GetReason(), incompatible.GetReason())
			s.Equal(tc.err.GetIncompatibleRequest().GetProvidedTxnProtocolVersion(), incompatible.GetProvidedTxnProtocolVersion())
			s.Equal(tc.err.GetIncompatibleRequest().GetMinCompatibleTxnProtocolVersion(), incompatible.GetMinCompatibleTxnProtocolVersion())
			s.Equal(tc.err.GetIncompatibleRequest().GetMaxCompatibleTxnProtocolVersion(), incompatible.GetMaxCompatibleTxnProtocolVersion())

			// No backoff, no replica switch and no cache update.
			s.Equal(backoffsBefore, bo.GetTotalBackoffTimes())
			s.Equal(regionBefore, ctx.Region)
			s.Equal(leaderBefore, ctx.Peer.GetStoreId())
			s.Equal(accessIdxBefore, ctx.AccessIdx)
			s.Same(storeBefore, ctx.Store)
			s.Same(cachedBefore, s.cache.GetCachedRegionWithRLock(regionBefore))
		})
	}
}

// TestIncompatibleRequestDoesNotUseServerIsBusyReplicaSelector pins the priority
// of the structured error over the legacy ServerIsBusy fallback: the busy branch
// would have consumed the request as an overload signal, backed off and probed
// the replica selector.
func (s *testRegionCacheSuite) TestIncompatibleRequestDoesNotUseServerIsBusyReplicaSelector() {
	loc, err := s.cache.LocateKey(s.bo, []byte("a"))
	s.NotNil(loc)
	s.NoError(err)

	bo := retry.NewBackofferWithVars(context.Background(), 100, nil)
	ctx, err := s.cache.GetTiKVRPCContext(bo, loc.Region, kv.ReplicaReadLeader, 0)
	s.NotNil(ctx)
	s.NoError(err)

	store := ctx.Store
	waitBefore := store.EstimatedWaitTime()
	cachedBefore := s.cache.GetCachedRegionWithRLock(ctx.Region)

	regionErr := incompatibleRequestError(errorpb.IncompatibleRequestReason_IncompatibleRequestReasonTxnProtocolVersionOutOfRange)
	regionErr.ServerIsBusy = &errorpb.ServerIsBusy{Reason: "txn_protocol_incompatible", EstimatedWaitMs: 1000}
	reqSend := NewRegionRequestSender(s.cache, nil, oracle.NoopReadTSValidator{})
	shouldRetry, err := (&sendReqState{RegionRequestSender: reqSend}).onRegionError(bo, ctx, tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{}), regionErr)

	s.False(shouldRetry)
	var incompatible *tikverr.ErrIncompatibleRequest
	s.ErrorAs(err, &incompatible)

	// Neither the ServerIsBusy backoff nor its store load bookkeeping happened.
	s.Equal(0, bo.GetTotalBackoffTimes())
	s.Equal(waitBefore, store.EstimatedWaitTime())
	s.Same(cachedBefore, s.cache.GetCachedRegionWithRLock(ctx.Region))
}

func (s *testRegionCacheSuite) TestBackgroundCacheGC() {
	// Prepare 100 regions
	regionCnt := 100
	regions := s.cluster.AllocIDs(regionCnt)
	regions = append([]uint64{s.region1}, regions...)
	peers := [][]uint64{{s.peer1, s.peer2}}
	for i := 0; i < regionCnt; i++ {
		peers = append(peers, s.cluster.AllocIDs(2))
	}
	for i := 0; i < regionCnt; i++ {
		s.cluster.Split(regions[i], regions[i+1], []byte(fmt.Sprintf(regionSplitKeyFormat, i)), peers[i+1], peers[i+1][0])
	}
	loadRegionsToCache(s.cache, regionCnt)
	s.checkCache(regionCnt)

	var (
		gcScanStats   = make(map[uint64]int)
		gcScanStatsMu sync.Mutex
		gcScanStatsFn = func(item *btreeItem) {
			gcScanStatsMu.Lock()
			gcScanStats[item.cachedRegion.GetID()]++
			gcScanStatsMu.Unlock()
		}
	)
	gcScanItemHook.Store(&gcScanStatsFn)

	// Check that region items are scanned uniformly.
	time.Sleep(cleanCacheInterval*time.Duration(2*regionCnt/cleanRegionNumPerRound) + cleanCacheInterval/2)
	gcScanStatsMu.Lock()
	s.Equal(regionCnt, len(gcScanStats))
	for _, count := range gcScanStats {
		s.Equal(2, count)
	}
	gcScanStatsMu.Unlock()

	// Make parts of the regions stale
	remaining := 0
	s.cache.mu.Lock()
	now := time.Now().Unix()
	for verID, r := range s.cache.mu.regions {
		if verID.id%3 == 0 {
			atomic.StoreInt64(&r.ttl, now-10)
		} else {
			remaining++
		}
	}
	s.cache.mu.Unlock()

	s.Eventually(func() bool {
		s.cache.mu.RLock()
		defer s.cache.mu.RUnlock()
		return len(s.cache.mu.regions) == remaining
	}, 3*time.Second, 200*time.Millisecond)
	s.checkCache(remaining)

	// Make another part of the regions stale
	remaining = 0
	s.cache.mu.Lock()
	now = time.Now().Unix()
	for verID, r := range s.cache.mu.regions {
		if verID.id%3 == 1 {
			atomic.StoreInt64(&r.ttl, now-10)
		} else {
			remaining++
		}
	}
	s.cache.mu.Unlock()

	s.Eventually(func() bool {
		s.cache.mu.RLock()
		defer s.cache.mu.RUnlock()
		return len(s.cache.mu.regions) == remaining
	}, 3*time.Second, 200*time.Millisecond)
	s.checkCache(remaining)
}

func (s *testRegionCacheSuite) TestSlowScoreStat() {
	slowScore := SlowScoreStat{
		avgScore: 1,
	}
	s.False(slowScore.isSlow())
	slowScore.recordSlowScoreStat(time.Millisecond * 1)
	slowScore.updateSlowScore()
	s.False(slowScore.isSlow())
	for i := 2; i <= 100; i++ {
		slowScore.recordSlowScoreStat(time.Millisecond * time.Duration(i))
		if i%5 == 0 {
			slowScore.updateSlowScore()
			s.False(slowScore.isSlow())
		}
	}
	for i := 100; i >= 2; i-- {
		slowScore.recordSlowScoreStat(time.Millisecond * time.Duration(i))
		if i%5 == 0 {
			slowScore.updateSlowScore()
			s.False(slowScore.isSlow())
		}
	}
	slowScore.markAlreadySlow()
	s.True(slowScore.isSlow())
}

func (s *testRegionCacheSuite) TestHealthCheckWithAddressChange() {
	// init region cache
	s.cache.LocateKey(s.bo, []byte("a"))

	store1, _ := s.cache.stores.get(s.store1)
	s.Require().NotNil(store1)
	s.Require().Equal(resolved, store1.getResolveState())

	// setup mock liveness func
	store1Liveness := uint32(unreachable)
	s.cache.stores.setMockRequestLiveness(func(ctx context.Context, s *Store) livenessState {
		if s.storeID == store1.storeID {
			return livenessState(atomic.LoadUint32(&store1Liveness))
		}
		return reachable
	})

	// start health check loop
	atomic.StoreUint32(&store1.livenessState, store1Liveness)
	startHealthCheckLoop(s.cache.bg, s.cache.stores, store1, livenessState(store1Liveness), time.Second)

	// update store meta
	newAddr := store1.GetAddr() + "0"
	s.cluster.UpdateStoreAddr(store1.storeID, newAddr, store1.GetLabels()...)

	newStore1, _ := s.cache.stores.get(store1.storeID)
	// assert that the store pointer should be the same.
	s.Require().Equal(store1, newStore1)
	// assert that the store in replica should be unreachable
	s.Require().NotEqual(reachable, store1.getLivenessState())

	// recover store1
	atomic.StoreUint32(&store1Liveness, uint32(reachable))

	// assert that the store should be resolved and reachable
	s.Eventually(func() bool {
		return store1.getResolveState() == resolved && store1.getLivenessState() == reachable && store1.GetAddr() == newAddr
	}, 3*time.Second, time.Second)
}

func (s *testRegionCacheSuite) TestTiKVSideSlowScore() {
	store := newStore(1, "", "", "", tikvrpc.TiKV, resolved, nil)
	store.livenessState = uint32(reachable)
	ctx := context.Background()

	stats := newStoreHealthStatus(1)
	s.LessOrEqual(stats.GetHealthStatusDetail().TiKVSideSlowScore, int64(1))
	now := time.Now()
	stats.tick(ctx, now, store, nil)
	s.LessOrEqual(stats.GetHealthStatusDetail().TiKVSideSlowScore, int64(1))
	s.False(stats.tikvSideSlowScore.hasTiKVFeedback.Load())
	s.False(stats.IsSlow())

	now = now.Add(tikvSlowScoreUpdateInterval * 2)
	stats.updateTiKVServerSideSlowScore(50, now)
	s.Equal(int64(50), stats.GetHealthStatusDetail().TiKVSideSlowScore)
	s.True(stats.tikvSideSlowScore.hasTiKVFeedback.Load())
	s.False(stats.IsSlow())

	now = now.Add(tikvSlowScoreUpdateInterval * 2)
	stats.updateTiKVServerSideSlowScore(100, now)
	s.Equal(int64(100), stats.GetHealthStatusDetail().TiKVSideSlowScore)
	s.True(stats.IsSlow())

	now = now.Add(time.Minute * 2)
	stats.tick(ctx, now, store, nil)
	s.Equal(int64(60), stats.GetHealthStatusDetail().TiKVSideSlowScore)
	s.False(stats.IsSlow())

	now = now.Add(time.Minute * 3)
	stats.tick(ctx, now, store, nil)
	s.Equal(int64(1), stats.GetHealthStatusDetail().TiKVSideSlowScore)
	s.False(stats.IsSlow())

	now = now.Add(time.Minute)
	stats.tick(ctx, now, store, nil)
	s.Equal(int64(1), stats.GetHealthStatusDetail().TiKVSideSlowScore)
	s.False(stats.IsSlow())
}

func (s *testRegionCacheSuite) TestStoreHealthStatus() {
	store := newStore(1, "", "", "", tikvrpc.TiKV, resolved, nil)
	store.livenessState = uint32(reachable)
	ctx := context.Background()

	stats := newStoreHealthStatus(1)
	now := time.Now()
	s.False(stats.IsSlow())

	for !stats.clientSideSlowScore.isSlow() {
		stats.clientSideSlowScore.recordSlowScoreStat(time.Minute)
	}
	stats.tick(ctx, now, store, nil)
	s.True(stats.IsSlow())
	s.Equal(int64(stats.clientSideSlowScore.getSlowScore()), stats.GetHealthStatusDetail().ClientSideSlowScore)

	now = now.Add(time.Second)
	stats.updateTiKVServerSideSlowScore(100, now)
	s.True(stats.IsSlow())
	s.Equal(int64(100), stats.GetHealthStatusDetail().TiKVSideSlowScore)

	for stats.clientSideSlowScore.isSlow() {
		stats.clientSideSlowScore.recordSlowScoreStat(time.Millisecond)
		stats.tick(ctx, now, store, nil)
	}
	s.True(stats.IsSlow())
	s.Equal(int64(stats.clientSideSlowScore.getSlowScore()), stats.GetHealthStatusDetail().ClientSideSlowScore)

	now = now.Add(time.Second)
	stats.updateTiKVServerSideSlowScore(1, now)
	s.False(stats.IsSlow())
}

func (s *testRegionCacheSuite) TestRegionCacheHandleHealthStatus() {
	_, err := s.cache.LocateKey(s.bo, []byte("k"))
	s.Nil(err)

	store1, exists := s.cache.stores.get(s.store1)
	s.True(exists)
	s.False(store1.healthStatus.IsSlow())

	feedbackMsg := &kvrpcpb.HealthFeedback{
		StoreId:       s.store1,
		FeedbackSeqNo: 1,
		SlowScore:     100,
	}
	s.cache.onHealthFeedback(feedbackMsg)
	s.True(store1.healthStatus.IsSlow())
	s.Equal(int64(100), store1.healthStatus.GetHealthStatusDetail().TiKVSideSlowScore)

	feedbackMsg = &kvrpcpb.HealthFeedback{
		StoreId:       s.store1,
		FeedbackSeqNo: 2,
		SlowScore:     90,
	}
	// Ignore too frequent update
	s.cache.onHealthFeedback(feedbackMsg)
	s.Equal(int64(100), store1.healthStatus.GetHealthStatusDetail().TiKVSideSlowScore)

	feedbackMsg = &kvrpcpb.HealthFeedback{
		StoreId:       s.store1,
		FeedbackSeqNo: 3,
		SlowScore:     90,
	}
	store1.healthStatus.setTiKVSlowScoreLastUpdateTimeForTest(time.Now().Add(-time.Second))
	s.cache.onHealthFeedback(feedbackMsg)
	s.Equal(int64(90), store1.healthStatus.GetHealthStatusDetail().TiKVSideSlowScore)

	feedbackMsg = &kvrpcpb.HealthFeedback{
		StoreId:       s.store1,
		FeedbackSeqNo: 4,
		SlowScore:     50,
	}
	store1.healthStatus.setTiKVSlowScoreLastUpdateTimeForTest(time.Now().Add(-time.Second))
	s.cache.onHealthFeedback(feedbackMsg)
	s.False(store1.healthStatus.IsSlow())
	s.Equal(int64(50), store1.healthStatus.GetHealthStatusDetail().TiKVSideSlowScore)

	store2, exists := s.cache.stores.get(s.store2)
	s.True(exists)
	// Store 2 is never affected by updating store 1
	s.LessOrEqual(store2.healthStatus.GetHealthStatusDetail().TiKVSideSlowScore, int64(1))
	s.False(store2.healthStatus.IsSlow())
}

func (s *testRegionCacheSuite) TestSplitThenLocateInvalidRegion() {
	s.testSplitThenLocateKey(func(r *Region) { r.invalidate(Other) })
}

func (s *testRegionCacheSuite) TestSplitThenLocateRegionNeedReloadOnAccess() {
	s.testSplitThenLocateKey(func(r *Region) { r.setSyncFlags(needReloadOnAccess) })
}

func (s *testRegionCacheSuite) TestSplitThenLocateRegionNeedDelayedReload() {
	s.testSplitThenLocateKey(func(r *Region) { r.setSyncFlags(needDelayedReloadReady) })
}

func (s *testRegionCacheSuite) testSplitThenLocateKey(markRegion func(r *Region)) {
	k := []byte("k")

	// load region to cache
	_, err := s.cache.LocateRegionByID(s.bo, s.region1)
	s.NoError(err)
	r1, expired := s.cache.searchCachedRegionByKey(k, false)
	s.NotNil(r1)
	s.False(expired)

	// split region and mark it need sync
	r2ids := s.cluster.AllocIDs(3)
	s.cluster.Split(s.region1, r2ids[0], k, r2ids[1:], r2ids[1])
	markRegion(r1)

	// locate key
	s.Nil(s.cache.TryLocateKey(r1.StartKey()))
	s.Nil(s.cache.TryLocateKey(k))
	s.Len(s.cache.scanRegionsFromCache(r1.StartKey(), nil, 2), 0)
	loc1, err := s.cache.LocateKey(s.bo, r1.StartKey())
	s.NoError(err)
	s.False(loc1.Contains(k))
	loc2, err := s.cache.LocateKey(s.bo, k)
	s.NoError(err)
	s.True(loc2.Contains(k))
}

func (s *testRegionRequestToSingleStoreSuite) TestRefreshCache() {
	_ = s.cache.refreshRegionIndex(s.bo)
	r := s.cache.scanRegionsFromCache([]byte{}, nil, 10)
	s.Equal(len(r), 1)

	region, _ := s.cache.LocateRegionByID(s.bo, s.region)
	v2 := region.Region.confVer + 1
	r2 := metapb.Region{Id: region.Region.id, RegionEpoch: &metapb.RegionEpoch{Version: region.Region.ver, ConfVer: v2}, StartKey: []byte{2}}
	st := newUninitializedStore(s.store)
	s.cache.insertRegionToCache(&Region{meta: &r2, store: unsafe.Pointer(st), ttl: nextTTLWithoutJitter(time.Now().Unix())}, true, true)

	// Since region cache doesn't remove the first intersected region(it scan intersected region by AscendGreaterOrEqual), the outdated region (-inf, inf) is still alive.
	// The new inserted valid region [{2}, inf) is ignored because the first seen region (-inf, inf) contains all the required ranges.
	r = s.cache.scanRegionsFromCache([]byte{}, nil, 10)
	s.Equal(len(r), 1)
	s.Equal(r[0].StartKey(), []byte(nil))

	// regions: (-inf,2), [2, +inf).  Get all regions.
	v3 := region.Region.confVer + 2
	r3 := metapb.Region{Id: region.Region.id, RegionEpoch: &metapb.RegionEpoch{Version: region.Region.ver, ConfVer: v3}, StartKey: []byte{}, EndKey: []byte{2}}
	s.cache.insertRegionToCache(&Region{meta: &r3, store: unsafe.Pointer(st), ttl: nextTTLWithoutJitter(time.Now().Unix())}, true, true)
	r = s.cache.scanRegionsFromCache([]byte{}, nil, 10)
	s.Equal(len(r), 2)

	// regions: (-inf,1), [2, +inf).  Get region (-inf, 1).
	v4 := region.Region.confVer + 3
	r4 := metapb.Region{Id: region.Region.id, RegionEpoch: &metapb.RegionEpoch{Version: region.Region.ver, ConfVer: v4}, StartKey: []byte{}, EndKey: []byte{1}}
	s.cache.insertRegionToCache(&Region{meta: &r4, store: unsafe.Pointer(st), ttl: nextTTLWithoutJitter(time.Now().Unix())}, true, true)
	r = s.cache.scanRegionsFromCache([]byte{}, nil, 10)
	s.Equal(len(r), 1)

	_ = s.cache.refreshRegionIndex(s.bo)
	r = s.cache.scanRegionsFromCache([]byte{}, nil, 10)
	s.Equal(len(r), 1)
}

func (s *testRegionRequestToSingleStoreSuite) TestRegionCacheStartNonEmpty() {
	_ = s.cache.refreshRegionIndex(s.bo)
	r := s.cache.scanRegionsFromCache([]byte{}, nil, 10)
	s.Equal(len(r), 1)

	region, _ := s.cache.LocateRegionByID(s.bo, s.region)
	v2 := region.Region.confVer + 1
	r2 := metapb.Region{Id: region.Region.id, RegionEpoch: &metapb.RegionEpoch{Version: region.Region.ver, ConfVer: v2}, StartKey: []byte{1}}
	st := newUninitializedStore(s.store)

	s.cache.mu.Lock()
	s.cache.mu.sorted.Clear()
	s.cache.mu.Unlock()
	// region cache after clear: []

	s.cache.insertRegionToCache(&Region{meta: &r2, store: unsafe.Pointer(st), ttl: nextTTLWithoutJitter(time.Now().Unix())}, true, true)
	// region cache after insert: [[1, +inf)]

	r = s.cache.scanRegionsFromCache([]byte{}, nil, 10)
	s.Equal(len(r), 0)
}

func (s *testRegionRequestToSingleStoreSuite) TestRefreshCacheConcurrency() {
	ctx, cancel := context.WithCancel(context.Background())
	go func(cache *RegionCache) {
		for {
			_ = cache.refreshRegionIndex(retry.NewNoopBackoff(context.Background()))
			if ctx.Err() != nil {
				return
			}
		}
	}(s.cache)

	regionID := s.region
	go func(cache *RegionCache) {
		for {
			_, _ = cache.LocateRegionByID(retry.NewNoopBackoff(context.Background()), regionID)
			if ctx.Err() != nil {
				return
			}
		}
	}(s.cache)
	time.Sleep(5 * time.Second)

	cancel()
}

func TestRegionCacheWithDelay(t *testing.T) {
	suite.Run(t, new(testRegionCacheWithDelaySuite))
}

type testRegionCacheWithDelaySuite struct {
	suite.Suite
	mvccStore mocktikv.MVCCStore
	cluster   *mocktikv.Cluster
	store     uint64 // store1 is leader
	region1   uint64
	bo        *retry.Backoffer

	delay      uatomic.Bool
	delayCache *RegionCache
	cache      *RegionCache
}

func (s *testRegionCacheWithDelaySuite) SetupTest() {
	s.mvccStore = mocktikv.MustNewMVCCStore()
	s.cluster = mocktikv.NewCluster(s.mvccStore)
	storeIDs, _, regionID, _ := mocktikv.BootstrapWithMultiStores(s.cluster, 1)
	s.region1 = regionID
	s.store = storeIDs[0]
	pdCli := &CodecPDClient{mocktikv.NewPDClient(s.cluster), apicodec.NewCodecV1(apicodec.ModeTxn)}
	s.cache = NewRegionCache(pdCli)
	pdCli2 := &CodecPDClient{mocktikv.NewPDClient(s.cluster, mocktikv.WithDelay(&s.delay)), apicodec.NewCodecV1(apicodec.ModeTxn)}
	s.delayCache = NewRegionCache(pdCli2)
	s.bo = retry.NewBackofferWithVars(context.Background(), 5000, nil)
}

func (s *testRegionCacheWithDelaySuite) TearDownTest() {
	s.cache.Close()
	s.delayCache.Close()
	s.mvccStore.Close()
}

func (s *testRegionCacheWithDelaySuite) TestInsertStaleRegion() {
	r, err := s.cache.findRegionByKey(s.bo, []byte("a"), false)
	s.NoError(err)
	fakeRegion := &Region{
		meta:          r.meta,
		syncFlags:     r.syncFlags,
		ttl:           r.ttl,
		invalidReason: r.invalidReason,
	}
	fakeRegion.setStore(r.getStore().clone())
	keya := mocktikv.NewMvccKey([]byte("a"))
	keyb := mocktikv.NewMvccKey([]byte("b"))
	keyc := mocktikv.NewMvccKey([]byte("c"))
	newRegionID := s.cluster.AllocID()
	newPeersIDs := s.cluster.AllocIDs(1)
	s.cluster.Split(r.GetID(), newRegionID, []byte("b"), newPeersIDs, newPeersIDs[0])
	newPeersIDs = s.cluster.AllocIDs(1)
	s.cluster.Split(newRegionID, s.cluster.AllocID(), []byte("c"), newPeersIDs, newPeersIDs[0])

	r.invalidate(Other)
	r2, err := s.cache.findRegionByKey(s.bo, keyc, false)
	s.NoError(err)
	s.Equal([]byte("c"), r2.StartKey())
	r2, err = s.cache.findRegionByKey(s.bo, keyb, false)
	s.NoError(err)
	s.Equal([]byte("b"), r2.StartKey())
	ra, err := s.cache.loadRegion(s.bo, keya, false)
	s.NoError(err)
	s.cache.mu.Lock()
	stale := s.cache.insertRegionToCache(ra, true, true)
	s.cache.mu.Unlock()
	s.True(stale)

	stale = !s.cache.insertRegionToCache(fakeRegion, true, true)
	s.True(stale)

	rs := s.cache.scanRegionsFromCache([]byte(""), []byte(""), 100)
	s.NoError(err)
	s.Greater(len(rs), 1)
	s.NotEqual(rs[0].EndKey(), "")

	r3, err := s.cache.findRegionByKey(s.bo, []byte("a"), false)
	s.NoError(err)
	s.Equal([]byte("b"), r3.EndKey())
}

func (s *testRegionCacheWithDelaySuite) TestStaleGetRegion() {
	r1, err := s.cache.findRegionByKey(s.bo, []byte("a"), false)
	s.NoError(err)
	r2, err := s.delayCache.findRegionByKey(s.bo, []byte("a"), false)
	s.NoError(err)
	s.Equal(r1.meta, r2.meta)

	// simulates network delay
	s.delay.Store(true)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		r2.invalidate(Other)
		_, err := s.delayCache.findRegionByKey(s.bo, []byte("b"), false)
		s.NoError(err)
		wg.Done()
	}()
	time.Sleep(30 * time.Millisecond)
	newPeersIDs := s.cluster.AllocIDs(1)
	s.cluster.Split(r1.GetID(), s.cluster.AllocID(), []byte("b"), newPeersIDs, newPeersIDs[0])
	r1.invalidate(Other)
	r, err := s.cache.findRegionByKey(s.bo, []byte("b"), false)
	s.NoError(err)
	s.Equal([]byte("b"), r.meta.StartKey)
	r, err = s.cache.findRegionByKey(s.bo, []byte("c"), false)
	s.NoError(err)
	s.Equal([]byte("b"), r.meta.StartKey)

	s.delay.Store(false)
	r, err = s.delayCache.findRegionByKey(s.bo, []byte("b"), false)
	s.NoError(err)
	s.Equal([]byte("b"), r.meta.StartKey)
	wg.Wait()
	// the delay response is received, but insert failed.
	r, err = s.delayCache.findRegionByKey(s.bo, []byte("b"), false)
	s.NoError(err)
	s.Equal([]byte("b"), r.meta.StartKey)
	r, err = s.delayCache.findRegionByKey(s.bo, []byte("a"), false)
	s.NoError(err)
	s.Equal([]byte("b"), r.meta.EndKey)
}

func (s *testRegionCacheWithDelaySuite) TestFollowerGetStaleRegion() {
	var delay uatomic.Bool
	pdCli3 := &CodecPDClient{mocktikv.NewPDClient(s.cluster, mocktikv.WithDelay(&delay)), apicodec.NewCodecV1(apicodec.ModeTxn)}
	followerDelayCache := NewRegionCache(pdCli3)

	delay.Store(true)
	var wg sync.WaitGroup
	wg.Add(1)
	var final *Region
	go func() {
		var err error
		// followerDelayCache is empty now, so it will go follower.
		final, err = followerDelayCache.findRegionByKey(s.bo, []byte("z"), false)
		s.NoError(err)
		wg.Done()
	}()
	time.Sleep(30 * time.Millisecond)
	delay.Store(false)
	r, err := followerDelayCache.findRegionByKey(s.bo, []byte("y"), false)
	s.NoError(err)
	newPeersIDs := s.cluster.AllocIDs(1)
	s.cluster.Split(r.GetID(), s.cluster.AllocID(), []byte("z"), newPeersIDs, newPeersIDs[0])
	r.invalidate(Other)
	r, err = followerDelayCache.findRegionByKey(s.bo, []byte("y"), false)
	s.NoError(err)
	s.Equal([]byte("z"), r.meta.EndKey)

	// no need to retry because
	wg.Wait()
	s.Equal([]byte("z"), final.meta.StartKey)

	followerDelayCache.Close()
}

func generateKeyForSimulator(id int, keyLen int) []byte {
	k := make([]byte, keyLen)
	copy(k, fmt.Sprintf("%010d", id))
	return k
}

func BenchmarkInsertRegionToCache(b *testing.B) {
	b.StopTimer()
	cache := NewTestRegionCache()
	r := &Region{
		meta: &metapb.Region{
			Id:          1,
			RegionEpoch: &metapb.RegionEpoch{},
		},
	}
	rs := &regionStore{
		workTiKVIdx:  0,
		proxyTiKVIdx: -1,
		stores:       make([]*Store, 0, len(r.meta.Peers)),
		storeEpochs:  make([]uint32, 0, len(r.meta.Peers)),
	}
	r.setStore(rs)
	b.StartTimer()
	for i := 0; i < b.N; i++ {
		newMeta := proto.Clone(r.meta).(*metapb.Region)
		newMeta.Id = uint64(i + 1)
		newMeta.RegionEpoch.ConfVer = uint64(i+1) - uint64(rand.Intn(i+1))
		newMeta.RegionEpoch.Version = uint64(i+1) - uint64(rand.Intn(i+1))
		if i%2 == 0 {
			newMeta.StartKey = generateKeyForSimulator(rand.Intn(i+1), 56)
			newMeta.EndKey = []byte("")
		} else {
			newMeta.EndKey = generateKeyForSimulator(rand.Intn(i+1), 56)
			newMeta.StartKey = []byte("")
		}
		region := &Region{
			meta: newMeta,
		}
		region.setStore(r.getStore())
		cache.insertRegionToCache(region, true, true)
	}
}

func BenchmarkInsertRegionToCache2(b *testing.B) {
	b.StopTimer()
	cache := NewTestRegionCache()
	r := &Region{
		meta: &metapb.Region{
			Id:          1,
			RegionEpoch: &metapb.RegionEpoch{},
		},
	}
	rs := &regionStore{
		workTiKVIdx:  0,
		proxyTiKVIdx: -1,
		stores:       make([]*Store, 0, len(r.meta.Peers)),
		storeEpochs:  make([]uint32, 0, len(r.meta.Peers)),
	}
	r.setStore(rs)
	b.StartTimer()
	for i := 0; i < b.N; i++ {
		newMeta := proto.Clone(r.meta).(*metapb.Region)
		newMeta.RegionEpoch.ConfVer = uint64(i + 1)
		newMeta.RegionEpoch.Version = uint64(i + 1)
		region := &Region{
			meta: newMeta,
		}
		region.setStore(r.getStore())
		cache.insertRegionToCache(region, true, true)
	}
}

func (s *testRegionCacheSuite) TestBatchScanRegionsMerger() {
	check := func(uncachedRegionKeys, cachedRegionKeys, expects []string) {
		toRegions := func(keys []string) []*Region {
			ranges := make([]*Region, 0, len(keys)/2)
			rs := &regionStore{}
			for i := 0; i < len(keys); i += 2 {
				ranges = append(ranges, &Region{
					meta:  &metapb.Region{StartKey: []byte(keys[i]), EndKey: []byte(keys[i+1])},
					store: unsafe.Pointer(rs),
				})
			}
			return ranges
		}
		merger := newBatchLocateRegionMerger(toRegions(cachedRegionKeys), 0)
		for _, uncachedRegion := range toRegions(uncachedRegionKeys) {
			merger.appendRegion(uncachedRegion)
		}
		locs := merger.build()
		resultKeys := make([]string, 0, 2*len(locs))
		for i := 0; i < len(locs); i++ {
			resultKeys = append(resultKeys, string(locs[i].StartKey), string(locs[i].EndKey))
		}
		s.Equal(expects, resultKeys)
	}

	check([]string{"b", "c", "c", "d"}, []string{"a", "b"}, []string{"a", "b", "b", "c", "c", "d"})
	check([]string{"a", "b", "c", "d"}, []string{"b", "c"}, []string{"a", "b", "b", "c", "c", "d"})
	check([]string{"a", "b", "b", "c"}, []string{"c", "d"}, []string{"a", "b", "b", "c", "c", "d"})
	check([]string{"", ""}, []string{"a", "b", "b", "c"}, []string{"", ""})
	check([]string{"", "b"}, []string{"a", "b", "b", "c"}, []string{"", "b", "b", "c"})
	check([]string{"b", ""}, []string{"a", "b", "b", "c"}, []string{"a", "b", "b", ""})
	// when loaded region covers the cached region, the cached region can be skipped.
	check([]string{"b", ""}, []string{"a", "b", "c", "d"}, []string{"a", "b", "b", ""})
	check([]string{"b", "e"}, []string{"a", "b", "c", "d"}, []string{"a", "b", "b", "e"})
	check([]string{"b", "i"}, []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j"}, []string{"a", "b", "b", "i", "i", "j"})
	// when loaded region and the cached region are overlapped, both regions are required.
	check([]string{"b", "d"}, []string{"a", "b", "c", "e"}, []string{"a", "b", "b", "d", "c", "e"})
	// cached region are covered by multi loaded regions, can also be skipped.
	check([]string{"b", "d", "d", "f"}, []string{"a", "b", "c", "e"}, []string{"a", "b", "b", "d", "d", "f"})
	check([]string{"b", "d", "d", "e", "e", "g"}, []string{"a", "b", "c", "f"}, []string{"a", "b", "b", "d", "d", "e", "e", "g"})
	// loaded regions have hole and cannot fully cover the cached region, the cached region is required.
	check([]string{"b", "d", "d", "e", "f", "h"}, []string{"a", "b", "c", "g"}, []string{"a", "b", "b", "d", "d", "e", "c", "g", "f", "h"})
}

func (s *testRegionCacheSuite) TestSplitKeyRanges() {
	check := func(keyRangeKeys []string, splitKey string, expects []string) {
		keyRanges := make([]router.KeyRange, 0, len(keyRangeKeys)/2)
		for i := 0; i < len(keyRangeKeys); i += 2 {
			keyRanges = append(keyRanges, router.KeyRange{StartKey: []byte(keyRangeKeys[i]), EndKey: []byte(keyRangeKeys[i+1])})
		}
		splitKeyRanges := rangesAfterKey(keyRanges, []byte(splitKey))
		splitKeys := make([]string, 0, 2*len(splitKeyRanges))
		for _, r := range splitKeyRanges {
			splitKeys = append(splitKeys, string(r.StartKey), string(r.EndKey))
		}
		s.Equal(expects, splitKeys)
	}

	check([]string{"a", "c"}, "a", []string{"a", "c"})
	check([]string{"b", "c"}, "a", []string{"b", "c"})
	check([]string{"a", "c"}, "b", []string{"b", "c"})
	check([]string{"a", "c"}, "c", []string{})
	check([]string{"a", "c"}, "", []string{})
	check([]string{"a", ""}, "b", []string{"b", ""})
	check([]string{"a", ""}, "", []string{})
	check([]string{"a", "b", "c", "f"}, "a1", []string{"a1", "b", "c", "f"})
	check([]string{"a", "b", "c", "f"}, "b", []string{"c", "f"})
	check([]string{"a", "b", "c", "f"}, "b1", []string{"c", "f"})
	check([]string{"a", "b", "c", "f"}, "c", []string{"c", "f"})
	check([]string{"a", "b", "c", "f"}, "d", []string{"d", "f"})
}

func (s *testRegionCacheSuite) TestBatchScanRegions() {
	s.testBatchScanRegions()
}

func (s *testRegionCacheSuite) TestBatchScanRegionsFallback() {
	s.Nil(failpoint.Enable("tikvclient/mockBatchScanRegionsUnimplemented", `return`))
	s.testBatchScanRegions()
	s.Nil(failpoint.Disable("tikvclient/mockBatchScanRegionsUnimplemented"))
}

func (s *testRegionCacheSuite) testBatchScanRegions() {
	// Split at "a", "b", "c", "d", "e", "f", "g"
	// nil --- 'a' --- 'b' --- 'c' --- 'd' --- 'e' --- 'f' --- 'g' --- nil
	// <-  0  -> <- 1 -> <- 2 -> <- 3 -> <- 4 -> <- 5 -> <- 6 -> <-  7  ->
	regions := s.cluster.AllocIDs(7)
	regions = append([]uint64{s.region1}, regions...)

	peers := [][]uint64{{s.peer1, s.peer2}}
	for i := 0; i < 7; i++ {
		peers = append(peers, s.cluster.AllocIDs(2))
	}

	for i := 0; i < 7; i++ {
		s.cluster.Split(regions[i], regions[i+1], []byte{'a' + byte(i)}, peers[i+1], peers[i+1][0])
	}

	check := func(scanRanges, cachedRanges []kv.KeyRange, afterCacheLoad func(), expected []uint64) {
		s.cache.clear()
		// fill in the cache
		for _, r := range cachedRanges {
			for {
				loc, err := s.cache.LocateKey(s.bo, r.StartKey)
				s.Nil(err)
				if loc.Contains(r.EndKey) || bytes.Equal(r.EndKey, loc.EndKey) {
					break
				}
				r.StartKey = loc.EndKey
			}
		}
		if afterCacheLoad != nil {
			afterCacheLoad()
		}
		scannedRegions, err := s.cache.BatchLocateKeyRanges(s.bo, scanRanges)
		s.Nil(err)
		s.Equal(len(expected), len(scannedRegions))
		actual := make([]uint64, 0, len(scannedRegions))
		for _, r := range scannedRegions {
			actual = append(actual, r.Region.GetID())
		}
		s.Equal(expected, actual)
	}

	toRanges := func(keys ...string) []kv.KeyRange {
		ranges := make([]kv.KeyRange, 0, len(keys)/2)
		for i := 0; i < len(keys); i += 2 {
			ranges = append(ranges, kv.KeyRange{StartKey: []byte(keys[i]), EndKey: []byte(keys[i+1])})
		}
		return ranges
	}

	// nil --- 'a' --- 'b' --- 'c' --- 'd' --- 'e' --- 'f' --- 'g' --- nil
	// <-  0  -> <- 1 -> <- 2 -> <- 3 -> <- 4 -> <- 5 -> <- 6 -> <-  7  ->
	check(toRanges("A", "B", "C", "D", "E", "F"), toRanges("", "a"), nil, regions[:1])
	check(toRanges("A", "B", "C", "D", "E", "F", "G", "c"), toRanges("", "c"), nil, regions[:3])
	check(toRanges("a", "g"), nil, nil, regions[1:7])
	check(toRanges("a", "g"), toRanges("a", "d"), nil, regions[1:7])
	check(toRanges("a", "d", "e", "g"), toRanges("a", "d"), nil, []uint64{regions[1], regions[2], regions[3], regions[5], regions[6]})
	check(toRanges("a", "d", "e", "g"), toRanges("a", "b", "e", "f"), nil, []uint64{regions[1], regions[2], regions[3], regions[5], regions[6]})
	check(toRanges("a", "d", "e", "g"), toRanges("a", "b", "e", "f"), nil, []uint64{regions[1], regions[2], regions[3], regions[5], regions[6]})

	// after merge, the latest fetched regions from PD overwrites the cached regions.
	// nil --- 'a' --- 'c' --- 'd' --- 'e' --- 'f' --- 'g' --- nil
	// <-  0  -> <- 1 -> <- 3 -> <- 4 -> <- 5 -> <- 6 -> <-  7  ->
	check(toRanges("a", "d", "e", "g"), toRanges("a", "b", "e", "f"), func() {
		s.cluster.Merge(regions[1], regions[2])
	}, []uint64{regions[1], regions[3], regions[5], regions[6]})

	// if the latest fetched regions from PD cannot cover the range, the cached region still need to be returned.
	// before:
	// nil --- 'a' --- 'c' --- 'd' --- 'e' --------- 'f' --- 'g' --- nil
	// <-  0  -> <- 1 -> <- 3 -> <- 4 -> <-    5    -> <- 6 -> <-  7  ->
	// after:
	// nil --- 'a' --- 'c' --- 'd' -- 'd2' ----- 'e1' ---- 'f' --- 'g' --- nil
	// <-  0  -> <- 1 -> <- 3 -> <- 4 -> <- new1 -> <-new2 -> <- 6 -> <-  7  ->
	// cached ranges [a-c, e-f], cached regions: [1, 5]
	// scan ranges [c-d3, f-g], scanned regions: [3, 4, new1, 6]
	newID1 := s.cluster.AllocID()
	newID2 := s.cluster.AllocID()
	check(toRanges("a", "d3", "e", "g"), toRanges("a", "c", "e", "f"), func() {
		s.cluster.Merge(regions[4], regions[5])
		newPeers := s.cluster.AllocIDs(2)
		s.cluster.Split(regions[4], newID1, []byte("d2"), newPeers, newPeers[0])
		newPeers = s.cluster.AllocIDs(2)
		s.cluster.Split(newID1, newID2, []byte("e1"), newPeers, newPeers[0])
	}, []uint64{regions[1], regions[3], regions[4], newID1, regions[5], regions[6]})
}

func (s *testRegionCacheSuite) TestRangesAreCoveredCheck() {
	check := func(ranges []string, regions []string, limit int, expect bool) {
		rs := make([]router.KeyRange, 0, len(ranges)/2)
		for i := 0; i < len(ranges); i += 2 {
			rs = append(rs, router.KeyRange{StartKey: []byte(ranges[i]), EndKey: []byte(ranges[i+1])})
		}
		rgs := make([]*router.Region, 0, len(regions))
		for i := 0; i < len(regions); i += 2 {
			rgs = append(rgs, &router.Region{Meta: &metapb.Region{
				StartKey: []byte(regions[i]),
				EndKey:   []byte(regions[i+1]),
			}})
		}
		s.Equal(expect, regionsHaveGapInRanges(rs, rgs, limit))
	}
	boundCases := [][]string{
		{"a", "c"},
		{"a", "b", "b", "c"},
		{"a", "a1", "a1", "b", "b", "b1", "b1", "c"},
	}
	for _, boundCase := range boundCases {
		// positive
		check(boundCase, []string{"a", "c"}, -1, false)
		check(boundCase, []string{"a", ""}, -1, false)
		check(boundCase, []string{"", "c"}, -1, false)
		// negative
		check(boundCase, []string{"a", "b"}, -1, true)
		check(boundCase, []string{"b", "c"}, -1, true)
		check(boundCase, []string{"b", ""}, -1, true)
		check(boundCase, []string{"", "b"}, -1, true)
		// positive
		check(boundCase, []string{"a", "b", "b", "c"}, -1, false)
		check(boundCase, []string{"", "b", "b", "c"}, -1, false)
		check(boundCase, []string{"a", "b", "b", ""}, -1, false)
		check(boundCase, []string{"", "b", "b", ""}, -1, false)
		// negative
		check(boundCase, []string{"a", "b", "b1", "c"}, -1, true)
		check(boundCase, []string{"", "b", "b1", "c"}, -1, true)
		check(boundCase, []string{"a", "b", "b1", ""}, -1, true)
		check(boundCase, []string{"", "b", "b1", ""}, -1, true)
		check(boundCase, []string{}, -1, true)
	}

	nonContinuousCases := [][]string{
		{"a", "b", "c", "d"},
		{"a", "b1", "b1", "b", "c", "d"},
		{"a", "b", "c", "c1", "c1", "d"},
		{"a", "b1", "b1", "b", "c", "c1", "c1", "d"},
	}
	for _, nonContinuousCase := range nonContinuousCases {
		// positive
		check(nonContinuousCase, []string{"a", "d"}, -1, false)
		check(nonContinuousCase, []string{"", "d"}, -1, false)
		check(nonContinuousCase, []string{"a", ""}, -1, false)
		check(nonContinuousCase, []string{"", ""}, -1, false)
		// negative
		check(nonContinuousCase, []string{"a", "b"}, -1, true)
		check(nonContinuousCase, []string{"b", "c"}, -1, true)
		check(nonContinuousCase, []string{"c", "d"}, -1, true)
		check(nonContinuousCase, []string{"", "b"}, -1, true)
		check(nonContinuousCase, []string{"c", ""}, -1, true)
	}

	unboundCases := [][]string{
		{"", ""},
		{"", "b", "b", ""},
		{"", "a1", "a1", "b", "b", "b1", "b1", ""},
	}
	for _, unboundCase := range unboundCases {
		// positive
		check(unboundCase, []string{"", ""}, -1, false)
		// negative
		check(unboundCase, []string{"a", "c"}, -1, true)
		check(unboundCase, []string{"a", ""}, -1, true)
		check(unboundCase, []string{"", "c"}, -1, true)
		// positive
		check(unboundCase, []string{"", "b", "b", ""}, -1, false)
		// negative
		check(unboundCase, []string{"", "b", "b1", ""}, -1, true)
		check(unboundCase, []string{"a", "b", "b", ""}, -1, true)
		check(unboundCase, []string{"", "b", "b", "c"}, -1, true)
		check(unboundCase, []string{}, -1, true)
	}

	// test half bounded ranges
	check([]string{"", "b"}, []string{"", "a"}, -1, true)
	check([]string{"", "b"}, []string{"", "a"}, 1, false) // it's just limitation reached
	check([]string{"", "b"}, []string{"", "a"}, 2, true)
	check([]string{"a", ""}, []string{"b", ""}, -1, true)
	check([]string{"a", ""}, []string{"b", ""}, 1, true)
	check([]string{"a", ""}, []string{"b", "c"}, 1, true)
	check([]string{"a", ""}, []string{"a", ""}, -1, false)
}

func (s *testRegionCacheSuite) TestScanRegionsWithGaps() {
	// Split at "a", "c", "e"
	// nil --- 'a' --- 'c' --- 'e' --- nil
	// <-  0  -> <- 1 -> <- 2 -> <- 3 -->
	regions := s.cluster.AllocIDs(3)
	regions = append([]uint64{s.region1}, regions...)

	peers := [][]uint64{{s.peer1, s.peer2}}
	for i := 0; i < 3; i++ {
		peers = append(peers, s.cluster.AllocIDs(2))
	}

	for i := 0; i < 3; i++ {
		s.cluster.Split(regions[i], regions[i+1], []byte{'a' + 2*byte(i)}, peers[i+1], peers[i+1][0])
	}

	// the last region is not reported to PD yet
	getRegionIDsWithInject := func(fn func() ([]*Region, error)) []uint64 {
		s.cache.clear()
		err := failpoint.Enable("tikvclient/mockSplitRegionNotReportToPD", fmt.Sprintf(`return(%d)`, regions[2]))
		s.Nil(err)
		resCh := make(chan []*Region)
		errCh := make(chan error)
		go func() {
			rs, err := fn()
			errCh <- err
			resCh <- rs
		}()
		time.Sleep(time.Second)
		failpoint.Disable("tikvclient/mockSplitRegionNotReportToPD")
		s.Nil(<-errCh)
		rs := <-resCh
		regionIDs := make([]uint64, 0, len(rs))
		for _, r := range rs {
			regionIDs = append(regionIDs, r.GetID())
		}
		return regionIDs
	}

	scanRegionRes := getRegionIDsWithInject(func() ([]*Region, error) {
		return s.cache.BatchLoadRegionsWithKeyRange(s.bo, []byte(""), []byte(""), 10)
	})
	s.Equal(scanRegionRes, regions)

	batchScanRegionRes := getRegionIDsWithInject(func() ([]*Region, error) {
		return s.cache.BatchLoadRegionsWithKeyRanges(s.bo, []router.KeyRange{{StartKey: []byte{}, EndKey: []byte{}}}, 10)
	})
	s.Equal(batchScanRegionRes, regions)
}

func (s *testRegionCacheSuite) TestIssue1401() {
	// init region cache
	s.cache.LocateKey(s.bo, []byte("a"))

	store1, _ := s.cache.stores.get(s.store1)
	s.Require().NotNil(store1)
	s.Require().Equal(resolved, store1.getResolveState())
	// change store1 label.
	labels := slices.Clone(store1.GetLabels())
	labels = append(labels, &metapb.StoreLabel{Key: "host", Value: "0.0.0.0:20161"})
	s.cluster.UpdateStoreAddr(store1.storeID, store1.GetAddr(), labels...)

	// mark the store is unreachable and need check.
	atomic.StoreUint32(&store1.livenessState, uint32(unreachable))
	store1.setResolveState(needCheck)

	// setup mock liveness func
	s.cache.stores.setMockRequestLiveness(func(ctx context.Context, s *Store) livenessState {
		return reachable
	})

	// start health check loop
	startHealthCheckLoop(s.cache.bg, s.cache.stores, store1, unreachable, time.Second*30)

	// mock asyncCheckAndResolveLoop worker to check and resolve store.
	s.cache.checkAndResolve(nil, func(s *Store) bool {
		return s.getResolveState() == needCheck
	})

	// assert the store in replica should be updated and the pointer should be the same.
	newStore1, _ := s.cache.stores.get(s.store1)
	s.Equal(newStore1, store1)
	s.Eventually(func() bool {
		return store1.getResolveState() == resolved && store1.getLivenessState() == reachable
	}, 3*time.Second, time.Second)
	s.Require().True(isStoreContainLabel(newStore1.GetLabels(), "host", "0.0.0.0:20161"))
}

// TestStoreRestartWithNewLabels verifies that the store in replica selector
// continue to reference the same store instance when the store is restarted with new labels.
func (s *testRegionCacheSuite) TestStoreRestartWithNewLabels() {
	// Initialize region cache
	loc, err := s.cache.LocateKey(s.bo, []byte("a"))
	s.Require().NoError(err)
	s.Require().NotNil(loc)

	// Get the leader store (store1 is typically the leader)
	store1, exists := s.cache.stores.get(s.store1)
	s.Require().True(exists)
	s.Require().NotNil(store1)
	s.Require().Equal(resolved, store1.getResolveState())

	// Step 1: Store starts as reachable (up)
	atomic.StoreUint32(&store1.livenessState, uint32(reachable))
	s.Require().Equal(reachable, store1.getLivenessState())

	// Step 2: Store becomes unreachable (down)
	store1Liveness := uint32(unreachable)
	s.cache.stores.setMockRequestLiveness(func(ctx context.Context, st *Store) livenessState {
		if st.storeID == store1.storeID {
			return livenessState(atomic.LoadUint32(&store1Liveness))
		}
		return reachable
	})
	atomic.StoreUint32(&store1.livenessState, uint32(unreachable))
	s.Require().Equal(unreachable, store1.getLivenessState())

	// Start health check loop to monitor store
	startHealthCheckLoop(s.cache.bg, s.cache.stores, store1, unreachable, time.Second)

	// Create replica selector BEFORE store is restarted with new labels
	region := s.cache.GetCachedRegionWithRLock(loc.Region)
	s.Require().NotNil(region)
	req := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{Key: []byte("a")}, kvrpcpb.Context{})
	replicaSelector, err := newReplicaSelector(s.cache, loc.Region, req)
	s.Require().NoError(err)
	s.Require().NotNil(replicaSelector)

	// Find the replica with store1 to keep reference to the same store instance
	var replicaFromStore1 *replica
	var leaderPeer *metapb.Peer
	for _, replica := range replicaSelector.replicas {
		if replica.store.storeID == s.store1 {
			replicaFromStore1 = replica
			// Find the peer for this store
			for _, peer := range region.GetMeta().Peers {
				if peer.StoreId == s.store1 {
					leaderPeer = peer
					break
				}
			}
			s.Require().NotNil(leaderPeer, "should find peer for store1")
			s.Require().Equal(store1, replica.store, "replica should reference the same store instance before replacement")
			s.Require().Equal(unreachable, replica.store.getLivenessState(), "the store in replica should be unreachable")
			break
		}
	}
	s.Require().NotNil(replicaFromStore1, "should find replica with store1")

	// Step 3: Same store_id changes label and restarts
	// Change store1's label (address stays the same)
	oldLabels := slices.Clone(store1.GetLabels())
	newLabels := append(oldLabels, &metapb.StoreLabel{Key: "zone", Value: "zone1"})
	s.cluster.UpdateStoreAddr(store1.storeID, store1.GetAddr(), newLabels...)

	// Recover store1 (simulate restart) - set liveness back to reachable for the store in replica
	atomic.StoreUint32(&store1Liveness, uint32(reachable))

	// Trigger store metadata update by marking the store as needCheck and resolving
	// This should trigger logic: updating store metadata and resolving the store
	store1.setResolveState(needCheck)
	s.cache.checkAndResolve(nil, func(st *Store) bool {
		return st.getResolveState() == needCheck
	})

	// reResolve is synchronous, but add a small wait for robustness (max 500ms like TestResolveStateTransition)
	s.Eventually(func() bool {
		return store1.getResolveState() == resolved
	}, 500*time.Millisecond, 50*time.Millisecond, "the store should be resolved")

	// The store's labels should be updated
	s.Require().True(isStoreContainLabel(store1.GetLabels(), "zone", "zone1"), "the store should have updated labels")
	// Wait for the store in replica to become reachable after restart
	s.Eventually(func() bool {
		return store1.getLivenessState() == reachable
	}, 3*time.Second, 200*time.Millisecond, "the store should become reachable after restart")

	// Step 4: Test the replica selector still has reference to the same store instance
	s.Require().Equal(store1, replicaFromStore1.store, "replica should still reference the same store instance")
	// The store in replica should still be reachable
	s.Require().Equal(reachable, replicaFromStore1.store.getLivenessState(), "the store in replica should still be reachable")
}

func BenchmarkBatchLocateKeyRangesFromCache(t *testing.B) {
	t.StopTimer()
	s := new(testRegionCacheSuite)
	s.SetT(&testing.T{})
	s.SetupTest()

	regionNum := 10000
	regions := s.cluster.AllocIDs(regionNum)
	regions = append([]uint64{s.region1}, regions...)

	peers := [][]uint64{{s.peer1, s.peer2}}
	for i := 0; i < regionNum-1; i++ {
		peers = append(peers, s.cluster.AllocIDs(2))
	}

	for i := 0; i < regionNum-1; i++ {
		b := make([]byte, 8)
		binary.BigEndian.PutUint64(b, uint64(i*2))
		s.cluster.Split(regions[i], regions[i+1], b, peers[i+1], peers[i+1][0])
	}

	// cache all regions
	keyLocation, err := s.cache.BatchLocateKeyRanges(s.bo, []kv.KeyRange{{StartKey: []byte(""), EndKey: []byte("")}})
	if err != nil || len(keyLocation) != regionNum {
		t.FailNow()
	}

	t.StartTimer()
	for i := 0; i < t.N; i++ {
		keyLocation, err := s.cache.BatchLocateKeyRanges(s.bo, []kv.KeyRange{{StartKey: []byte(""), EndKey: []byte("")}})
		if err != nil || len(keyLocation) != regionNum {
			t.FailNow()
		}
	}
	s.TearDownTest()
}

func (s *testRegionCacheSuite) TestRegionCacheValidAfterLoading() {
	s.cache.clear()

	// Split regions at "a", "b", "c", ..., "j"
	regions := make([]uint64, 0, 11)
	region1 := s.region1
	regions = append(regions, region1)
	for i := 0; i < 10; i++ {
		region2 := s.cluster.AllocID()
		newPeers := s.cluster.AllocIDs(2)
		s.cluster.Split(region1, region2, []byte{'a' + byte(i)}, newPeers, newPeers[0])
		region1 = region2
		regions = append(regions, region1)
	}

	fns := []func(){
		func() {
			_, err := s.cache.LocateKeyRange(s.bo, []byte("a"), []byte("e"))
			s.Nil(err)
		},
		func() {
			_, err := s.cache.BatchLocateKeyRanges(s.bo, []kv.KeyRange{{StartKey: []byte("a"), EndKey: []byte("e")}})
			s.Nil(err)
		},
		func() {
			_, err := s.cache.LocateKey(s.bo, []byte("b"))
			s.Nil(err)
		},
		func() {
			_, err := s.cache.LocateEndKey(s.bo, []byte("c"))
			s.Nil(err)
		},
		func() {
			for _, regionID := range regions {
				_, err := s.cache.LocateRegionByID(s.bo, regionID)
				s.Nil(err)
			}
		},
		func() {
			_, _, err := s.cache.GroupKeysByRegion(s.bo, [][]byte{[]byte("a"), []byte("b"), []byte("c")}, nil)
			s.Nil(err)
		},
		func() {
			_, err := s.cache.ListRegionIDsInKeyRange(s.bo, []byte("a"), []byte("e"))
			s.Nil(err)
		},
		func() {
			_, err := s.cache.LoadRegionsInKeyRange(s.bo, []byte("a"), []byte("e"))
			s.Nil(err)
		},
		func() {
			_, err := s.cache.BatchLoadRegionsWithKeyRange(s.bo, []byte("a"), []byte("e"), 10)
			s.Nil(err)
		},
		func() {
			_, err := s.cache.BatchLoadRegionsWithKeyRanges(s.bo, []router.KeyRange{{StartKey: []byte("a"), EndKey: []byte("e")}}, 10)
			s.Nil(err)
		},
		func() {
			_, err := s.cache.BatchLoadRegionsFromKey(s.bo, []byte("a"), 10)
			s.Nil(err)
		},
	}

	// Whether the region is loaded from PD(bypass the region cache) or from the region cache,
	// the existing valid region should not be invalidated.
	for _, fn := range fns {
		loc, err := s.cache.LocateKey(s.bo, []byte("b"))
		s.Nil(err)
		region := s.cache.GetCachedRegionWithRLock(loc.Region)
		fn()
		s.True(region.isValid())
	}

	// If the region is invalidated already, it should be reloaded from PD and inserted into region cache anyway.
	for _, fn := range fns {
		loc, err := s.cache.LocateKey(s.bo, []byte("b"))
		s.Nil(err)
		region := s.cache.GetCachedRegionWithRLock(loc.Region)
		region.invalidate(Other)
		s.False(region.isValid())
		fn()
		s.False(region.isValid())
		newLoc := s.cache.TryLocateKey([]byte("b"))
		s.NotNil(newLoc)
		region = s.cache.GetCachedRegionWithRLock(newLoc.Region)
		s.True(region.isValid())
	}
}

func (s *testRegionCacheSuite) TestBatchLoadLimitRanges() {
	ranges := make([]kv.KeyRange, 0, 100000)
	for i := 0; i < 100000; i++ {
		startKey := make([]byte, 8)
		endKey := make([]byte, 8)
		binary.BigEndian.PutUint64(startKey, uint64(i*2))
		binary.BigEndian.PutUint64(endKey, uint64(i*2+1))
		ranges = append(ranges, kv.KeyRange{StartKey: startKey, EndKey: endKey})
	}

	originalBatchScanRegions := s.cache.pdClient.BatchScanRegions
	s.cache.pdClient = &inspectedPDClient{
		Client: s.cache.pdClient,
		batchScanRegions: func(ctx context.Context, keyRanges []router.KeyRange, limit int, opts ...opt.GetRegionOption) ([]*router.Region, error) {
			s.LessOrEqual(len(keyRanges), 16*defaultRegionsPerBatch)
			return originalBatchScanRegions(ctx, keyRanges, limit, opts...)
		},
	}
	_, err := s.cache.BatchLocateKeyRanges(s.bo, ranges)
	s.Nil(err)
}

func (s *testRegionCacheSuite) TestUpdateBucketsConcurrently() {
	var (
		bucketsVer uint64
		count      uint64
	)
	s.cache.pdClient = &inspectedPDClient{
		Client: s.cache.pdClient,
		getRegionByID: func(ctx context.Context, cli pd.Client, regionID uint64, opts ...opt.GetRegionOption) (*router.Region, error) {
			time.Sleep(500 * time.Millisecond)
			atomic.AddUint64(&count, 1)
			return cli.GetRegionByID(ctx, regionID, opts...)
		},
	}
	loc, err := s.cache.LocateKey(s.bo, []byte("a"))
	s.NoError(err)
	r := s.cache.GetCachedRegionWithRLock(loc.Region)
	s.NotNil(r)
	if buckets := r.getStore().buckets; buckets != nil {
		bucketsVer = buckets.GetVersion()
	}

	// update buckets twice concurrently
	s.cache.UpdateBucketsIfNeeded(loc.Region, 0, bucketsVer+1)
	s.cache.UpdateBucketsIfNeeded(loc.Region, 0, bucketsVer+1)
	// don't update if the request bucket version is not greater than the current bucket version
	s.cache.UpdateBucketsIfNeeded(loc.Region, bucketsVer, bucketsVer+1)
	s.cache.UpdateBucketsIfNeeded(loc.Region, bucketsVer+1, bucketsVer+1)
	s.Equal(uint64(0), atomic.LoadUint64(&count))
	s.Eventually(func() bool { return atomic.LoadUint64(&count) > 0 }, 3*time.Second, 100*time.Millisecond)
	time.Sleep(100 * time.Millisecond)
	s.Equal(uint64(1), atomic.LoadUint64(&count))

	// update buckets again after the previous update is done
	s.cache.UpdateBucketsIfNeeded(loc.Region, 0, bucketsVer+1)
	s.Eventually(func() bool { return atomic.LoadUint64(&count) > 1 }, 3*time.Second, 100*time.Millisecond)
	time.Sleep(100 * time.Millisecond)
	s.Equal(uint64(2), atomic.LoadUint64(&count))
}

func (s *testRegionCacheSuite) TestLocateRegionByIDFromPD() {
	// Create a new region that's not in cache yet
	region2 := s.cluster.AllocID()
	newPeers := s.cluster.AllocIDs(2)
	s.cluster.Split(s.region1, region2, []byte("b"), newPeers, newPeers[0])

	// Verify region2 is not in cache initially
	cachedRegion := s.cache.GetCachedRegionWithRLock(RegionVerID{region2, 0, 0})
	s.Nil(cachedRegion)

	// Call LocateRegionByIDFromPD
	loc, err := s.cache.LocateRegionByIDFromPD(s.bo, region2)
	s.NoError(err)
	s.NotNil(loc)
	s.Equal(region2, loc.Region.id)

	// Verify region2 is still NOT in cache (key difference from LocateRegionByID)
	cachedRegion = s.cache.GetCachedRegionWithRLock(RegionVerID{region2, 0, 0})
	s.Nil(cachedRegion)

	// Compare with LocateRegionByID which DOES insert into cache
	loc2, err := s.cache.LocateRegionByID(s.bo, region2)
	s.NoError(err)
	s.NotNil(loc2)

	// Now region2 should be in cache
	cachedRegion = s.cache.GetCachedRegionWithRLock(loc2.Region)
	s.NotNil(cachedRegion)
	s.Equal(region2, cachedRegion.GetID())
}
