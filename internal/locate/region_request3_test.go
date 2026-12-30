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
// https://github.com/pingcap/tidb/tree/cc5e161ac06827589c4966674597c137cc9e809c/store/tikv/locate/region_request_test.go
//

// Copyright 2017 PingCAP, Inc.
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
	"context"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/coprocessor"
	"github.com/pingcap/kvproto/pkg/errorpb"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/log"
	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/suite"
	"github.com/tikv/client-go/v2/config"
	"github.com/tikv/client-go/v2/config/retry"
	tikverr "github.com/tikv/client-go/v2/error"
	"github.com/tikv/client-go/v2/internal/apicodec"
	"github.com/tikv/client-go/v2/internal/client"
	"github.com/tikv/client-go/v2/internal/mockstore/mocktikv"
	"github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/metrics"
	"github.com/tikv/client-go/v2/oracle"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/util"
	"github.com/tikv/client-go/v2/util/async"
	"go.uber.org/zap"
)

func TestRegionRequestToThreeStores(t *testing.T) {
	suite.Run(t, new(testRegionRequestToThreeStoresSuite))
}

type testRegionRequestToThreeStoresSuite struct {
	suite.Suite
	cluster             *mocktikv.Cluster
	storeIDs            []uint64
	peerIDs             []uint64
	regionID            uint64
	leaderPeer          uint64
	cache               *RegionCache
	bo                  *retry.Backoffer
	regionRequestSender *RegionRequestSender
	mvccStore           mocktikv.MVCCStore
	onClosed            func()
}

func (s *testRegionRequestToThreeStoresSuite) SetupTest() {
	s.mvccStore = mocktikv.MustNewMVCCStore()
	s.cluster = mocktikv.NewCluster(s.mvccStore)
	s.storeIDs, s.peerIDs, s.regionID, s.leaderPeer = mocktikv.BootstrapWithMultiStores(s.cluster, 3)
	pdCli := &CodecPDClient{mocktikv.NewPDClient(s.cluster), apicodec.NewCodecV1(apicodec.ModeTxn)}
	s.cache = NewRegionCache(pdCli)
	s.bo = retry.NewNoopBackoff(context.Background())
	client := mocktikv.NewRPCClient(s.cluster, s.mvccStore, nil)
	s.regionRequestSender = NewRegionRequestSender(s.cache, client, oracle.NoopReadTSValidator{})

	s.NoError(failpoint.Enable("tikvclient/doNotRecoverStoreHealthCheckPanic", "return"))
}

func (s *testRegionRequestToThreeStoresSuite) TearDownTest() {
	s.cache.Close()
	s.mvccStore.Close()
	if s.onClosed != nil {
		s.onClosed()
	}

	s.NoError(failpoint.Disable("tikvclient/doNotRecoverStoreHealthCheckPanic"))
}

func (s *testRegionRequestToThreeStoresSuite) TestStoreTokenLimit() {
	req := tikvrpc.NewRequest(tikvrpc.CmdPrewrite, &kvrpcpb.PrewriteRequest{}, kvrpcpb.Context{})
	region, err := s.cache.LocateRegionByID(s.bo, s.regionID)
	s.Nil(err)
	s.NotNil(region)
	oldStoreLimit := kv.StoreLimit.Load()
	kv.StoreLimit.Store(500)
	s.cache.stores.getOrInsertDefault(s.storeIDs[0]).tokenCount.Store(500)
	// cause there is only one region in this cluster, regionID maps this leader.
	resp, _, err := s.regionRequestSender.SendReq(s.bo, req, region.Region, time.Second)
	s.NotNil(err)
	s.Nil(resp)
	e, ok := errors.Cause(err).(*tikverr.ErrTokenLimit)
	s.True(ok)
	s.Equal(e.StoreID, uint64(1))
	kv.StoreLimit.Store(oldStoreLimit)
}

func (s *testRegionRequestToThreeStoresSuite) TestSwitchPeerWhenNoLeader() {
	var leaderAddr string
	s.regionRequestSender.client = &fnClient{fn: func(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (response *tikvrpc.Response, err error) {
		if leaderAddr == "" {
			leaderAddr = addr
		}
		// Returns OK when switches to a different peer.
		if leaderAddr != addr {
			return &tikvrpc.Response{Resp: &kvrpcpb.RawPutResponse{}}, nil
		}
		return &tikvrpc.Response{Resp: &kvrpcpb.RawPutResponse{
			RegionError: &errorpb.Error{NotLeader: &errorpb.NotLeader{}},
		}}, nil
	}}

	req := tikvrpc.NewRequest(tikvrpc.CmdRawPut, &kvrpcpb.RawPutRequest{
		Key:   []byte("key"),
		Value: []byte("value"),
	})

	bo := retry.NewBackofferWithVars(context.Background(), 5, nil)
	loc, err := s.cache.LocateKey(s.bo, []byte("key"))
	s.Nil(err)
	resp, _, err := s.regionRequestSender.SendReq(bo, req, loc.Region, time.Second)
	s.Nil(err)
	s.NotNil(resp)
	s.Nil(resp.GetRegionError())
}

func (s *testRegionRequestToThreeStoresSuite) TestRequestAttemptLimiterUsesRetryStore() {
	var firstAddr string
	s.regionRequestSender.client = &fnClient{fn: func(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
		if firstAddr == "" {
			firstAddr = addr
		}
		if addr != firstAddr {
			return &tikvrpc.Response{Resp: &kvrpcpb.RawPutResponse{}}, nil
		}
		return &tikvrpc.Response{Resp: &kvrpcpb.RawPutResponse{
			RegionError: &errorpb.Error{NotLeader: &errorpb.NotLeader{}},
		}}, nil
	}}

	req := tikvrpc.NewRequest(tikvrpc.CmdRawPut, &kvrpcpb.RawPutRequest{
		Key:   []byte("key"),
		Value: []byte("value"),
	})
	var storeIDs []uint64
	var releaseCount int
	req.RequestAttemptLimiter = func(ctx context.Context, storeID uint64) (func(), error) {
		storeIDs = append(storeIDs, storeID)
		return func() { releaseCount++ }, nil
	}

	bo := retry.NewBackofferWithVars(context.Background(), 5, nil)
	loc, err := s.cache.LocateKey(s.bo, []byte("key"))
	s.Require().NoError(err)
	resp, _, err := s.regionRequestSender.SendReq(bo, req, loc.Region, time.Second)
	s.Require().NoError(err)
	s.Require().NotNil(resp)
	s.Require().Len(storeIDs, 2)
	s.NotEqual(storeIDs[0], storeIDs[1])
	s.Equal(len(storeIDs), releaseCount)
}

func (s *testRegionRequestToThreeStoresSuite) TestRequestAttemptLimiterUsesRetryStoreAsync() {
	var firstAddr string
	s.regionRequestSender.client = &fnClient{fn: func(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
		if firstAddr == "" {
			firstAddr = addr
		}
		if addr != firstAddr {
			return &tikvrpc.Response{Resp: &kvrpcpb.RawPutResponse{}}, nil
		}
		return &tikvrpc.Response{Resp: &kvrpcpb.RawPutResponse{
			RegionError: &errorpb.Error{NotLeader: &errorpb.NotLeader{}},
		}}, nil
	}}

	req := tikvrpc.NewRequest(tikvrpc.CmdRawPut, &kvrpcpb.RawPutRequest{
		Key:   []byte("key"),
		Value: []byte("value"),
	})
	var mu sync.Mutex
	var storeIDs []uint64
	var releaseCount int
	var activeAttempt int
	var overlappingAttempts bool
	var invalidRelease bool
	req.RequestAttemptLimiter = func(ctx context.Context, storeID uint64) (func(), error) {
		mu.Lock()
		if activeAttempt != 0 {
			overlappingAttempts = true
		}
		storeIDs = append(storeIDs, storeID)
		attempt := len(storeIDs)
		activeAttempt = attempt
		mu.Unlock()

		released := false
		return func() {
			mu.Lock()
			defer mu.Unlock()
			releaseCount++
			if released || activeAttempt != attempt {
				invalidRelease = true
				return
			}
			released = true
			activeAttempt = 0
		}, nil
	}

	bo := retry.NewBackofferWithVars(context.Background(), 5, nil)
	loc, err := s.cache.LocateKey(s.bo, []byte("key"))
	s.Require().NoError(err)

	complete := false
	var resp *tikvrpc.ResponseExt
	var sendErr error
	rl := async.NewRunLoop()
	s.regionRequestSender.SendReqAsync(bo, req, loc.Region, time.Second, async.NewCallback(rl, func(innerResp *tikvrpc.ResponseExt, innerErr error) {
		resp, sendErr = innerResp, innerErr
		complete = true
	}))
	runCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for !complete {
		_, err = rl.Exec(runCtx)
		s.Require().NoError(err)
	}

	s.Require().NoError(sendErr)
	s.Require().NotNil(resp)
	mu.Lock()
	defer mu.Unlock()
	s.Require().Len(storeIDs, 2)
	s.NotEqual(storeIDs[0], storeIDs[1])
	s.False(overlappingAttempts, "the first attempt must release its token before the retry acquires one")
	s.False(invalidRelease)
	s.Zero(activeAttempt)
	s.Equal(len(storeIDs), releaseCount)
}

func (s *testRegionRequestToThreeStoresSuite) TestSwitchPeerWhenNoLeaderErrorWithNewLeaderInfo() {
	cnt := 0
	var location *KeyLocation
	cli := &fnClient{fn: func(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (response *tikvrpc.Response, err error) {
		cnt++
		switch cnt {
		case 1:
			region := s.cache.GetCachedRegionWithRLock(location.Region)
			s.NotNil(region)
			leaderPeerIdx := int(region.getStore().workTiKVIdx)
			peers := region.meta.Peers
			// return no leader with new leader info
			response = &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{
				RegionError: &errorpb.Error{NotLeader: &errorpb.NotLeader{
					RegionId: req.RegionId,
					Leader:   peers[(leaderPeerIdx+1)%len(peers)],
				}},
			}}
		case 2:
			response = &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{
				Value: []byte("a"),
			}}
		default:
			return nil, fmt.Errorf("unexpected request")
		}
		return response, err
	}}

	req := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{Key: []byte("a")}, kvrpcpb.Context{})
	req.ReplicaReadType = kv.ReplicaReadLeader
	var err error
	location, err = s.cache.LocateKey(s.bo, []byte("a"))
	s.Nil(err)
	s.NotNil(location)
	bo := retry.NewBackoffer(context.Background(), 1000)
	resp, _, _, err := NewRegionRequestSender(s.cache, cli, oracle.NoopReadTSValidator{}).SendReqCtx(bo, req, location.Region, time.Second, tikvrpc.TiKV)
	s.Nil(err)
	s.NotNil(resp)
	regionErr, err := resp.GetRegionError()
	s.Nil(err)
	s.Nil(regionErr)
	// It's unreasoneable to retry in upper layer, such as cop request, the upper layer will need to rebuild cop request and retry, there are some unnecessary overhead.
	s.Equal(cnt, 2)
	r := s.cache.GetCachedRegionWithRLock(location.Region)
	s.True(r.isValid())
}

func (s *testRegionRequestToThreeStoresSuite) loadAndGetLeaderStore() (*Store, string) {
	region, err := s.regionRequestSender.regionCache.findRegionByKey(s.bo, []byte("a"), false)
	s.Nil(err)
	leaderStore, leaderPeer, _, _ := region.WorkStorePeer(region.getStore())
	s.Equal(leaderPeer.Id, s.leaderPeer)
	leaderAddr, err := s.regionRequestSender.regionCache.getStoreAddr(s.bo, region, leaderStore)
	s.Nil(err)
	return leaderStore, leaderAddr
}

func (s *testRegionRequestToThreeStoresSuite) TestForwarding() {
	sender := NewRegionRequestSender(s.cache, s.regionRequestSender.client, oracle.NoopReadTSValidator{})
	sender.regionCache.enableForwarding = true

	// First get the leader's addr from region cache
	leaderStore, leaderAddr := s.loadAndGetLeaderStore()

	bo := retry.NewBackoffer(context.Background(), 10000)

	// Simulate that the leader is network-partitioned but can be accessed by forwarding via a follower
	innerClient := sender.client
	sender.client = &fnClient{fn: func(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
		if addr == leaderAddr {
			return nil, errors.New("simulated rpc error")
		}
		// MockTiKV doesn't support forwarding. Simulate forwarding here.
		if len(req.ForwardedHost) != 0 {
			addr = req.ForwardedHost
		}
		return innerClient.SendRequest(ctx, addr, req, timeout)
	}}
	var storeState = uint32(unreachable)
	sender.regionCache.stores.setMockRequestLiveness(func(ctx context.Context, s *Store) livenessState {
		if s.GetAddr() == leaderAddr {
			return livenessState(atomic.LoadUint32(&storeState))
		}
		return reachable
	})

	loc, err := sender.regionCache.LocateKey(bo, []byte("k"))
	s.Nil(err)
	s.Equal(loc.Region.GetID(), s.regionID)
	req := tikvrpc.NewRequest(tikvrpc.CmdRawPut, &kvrpcpb.RawPutRequest{
		Key:   []byte("k"),
		Value: []byte("v1"),
	})
	resp, ctx, _, err := sender.SendReqCtx(bo, req, loc.Region, time.Second, tikvrpc.TiKV)
	s.Nil(err)
	regionErr, err := resp.GetRegionError()
	s.Nil(err)
	s.Nil(regionErr)
	s.Equal(resp.Resp.(*kvrpcpb.RawPutResponse).Error, "")
	s.Equal(ctx.Addr, leaderAddr)
	s.NotNil(ctx.ProxyStore)
	s.NotEqual(ctx.ProxyAddr, leaderAddr)
	s.Nil(err)

	// Simulate recovering to normal
	sender.client = innerClient
	atomic.StoreUint32(&storeState, uint32(reachable))
	start := time.Now()
	for leaderStore.getLivenessState() != reachable {

		if time.Since(start) > 3*time.Second {
			s.FailNow("store didn't recover to normal in time")
		}
		time.Sleep(time.Millisecond * 200)
	}
	atomic.StoreUint32(&storeState, uint32(unreachable))

	req = tikvrpc.NewRequest(tikvrpc.CmdRawGet, &kvrpcpb.RawGetRequest{Key: []byte("k")})
	resp, ctx, _, err = sender.SendReqCtx(bo, req, loc.Region, time.Second, tikvrpc.TiKV)
	s.Nil(err)
	regionErr, err = resp.GetRegionError()
	s.Nil(err)
	s.Nil(regionErr)
	s.Equal(resp.Resp.(*kvrpcpb.RawGetResponse).Value, []byte("v1"))
	s.Nil(ctx.ProxyStore)

	// Simulate server down
	sender.client = &fnClient{fn: func(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
		if addr == leaderAddr || req.ForwardedHost == leaderAddr {
			return nil, errors.New("simulated rpc error")
		}

		// MockTiKV doesn't support forwarding. Simulate forwarding here.
		if len(req.ForwardedHost) != 0 {
			addr = req.ForwardedHost
		}
		return innerClient.SendRequest(ctx, addr, req, timeout)
	}}
	// The leader is changed after a store is down.
	newLeaderPeerID := s.peerIDs[0]
	if newLeaderPeerID == s.leaderPeer {
		newLeaderPeerID = s.peerIDs[1]
	}

	s.NotEqual(newLeaderPeerID, s.leaderPeer)
	s.cluster.ChangeLeader(s.regionID, newLeaderPeerID)

	req = tikvrpc.NewRequest(tikvrpc.CmdRawPut, &kvrpcpb.RawPutRequest{
		Key:   []byte("k"),
		Value: []byte("v2"),
	})
	resp, ctx, _, err = sender.SendReqCtx(bo, req, loc.Region, time.Second, tikvrpc.TiKV)
	s.Nil(err)
	regionErr, err = resp.GetRegionError()
	s.Nil(err)
	// After several retries, the region will be marked as needReload.
	// Then SendReqCtx will throw a pseudo EpochNotMatch to tell the caller to reload the region.
	s.NotNil(regionErr.EpochNotMatch)
	s.Nil(ctx)
	s.Equal(len(sender.failStoreIDs), 0)
	s.Equal(len(sender.failProxyStoreIDs), 0)
	region := sender.regionCache.GetCachedRegionWithRLock(loc.Region)
	s.NotNil(region)
	s.False(region.isValid())

	loc, err = sender.regionCache.LocateKey(bo, []byte("k"))
	s.Nil(err)
	req = tikvrpc.NewRequest(tikvrpc.CmdRawPut, &kvrpcpb.RawPutRequest{
		Key:   []byte("k"),
		Value: []byte("v2"),
	})
	resp, ctx, _, err = sender.SendReqCtx(bo, req, loc.Region, time.Second, tikvrpc.TiKV)
	s.Nil(err)
	regionErr, err = resp.GetRegionError()
	s.Nil(err)
	s.Nil(regionErr)
	s.Equal(resp.Resp.(*kvrpcpb.RawPutResponse).Error, "")
	// Leader changed
	s.NotEqual(ctx.Store.storeID, leaderStore.storeID)
	s.Nil(ctx.ProxyStore)
}

func refreshRegionTTL(region *Region) {
	atomic.StoreInt64(&region.ttl, nextTTLWithoutJitter(time.Now().Unix()))
	atomic.StoreInt32((*int32)(&region.invalidReason), int32(Ok))
}

func refreshEpochs(regionStore *regionStore) {
	for i, store := range regionStore.stores {
		atomic.StoreUint32(&store.epoch, regionStore.storeEpochs[i])
	}
}

func refreshLivenessStates(regionStore *regionStore) {
	for _, store := range regionStore.stores {
		atomic.StoreUint32(&store.livenessState, uint32(reachable))
	}
}

func refreshStoreHealthStatus(regionStore *regionStore) {
	for _, store := range regionStore.stores {
		store.healthStatus.clientSideSlowScore.resetSlowScore()
		store.healthStatus.ResetTiKVServerSideSlowScoreForTest(50)
		store.healthStatus.updateSlowFlag()
	}
}

func AssertRPCCtxEqual(s *testRegionRequestToThreeStoresSuite, rpcCtx *RPCContext, target *replica, proxy *replica) {
	s.Equal(rpcCtx.Store, target.store)
	s.Equal(rpcCtx.Peer, target.peer)
	s.Equal(rpcCtx.Addr, target.store.GetAddr())
	s.Equal(rpcCtx.AccessMode, tiKVOnly)
	if proxy != nil {
		s.Equal(rpcCtx.ProxyStore, proxy.store)
		s.Equal(rpcCtx.ProxyAddr, proxy.store.GetAddr())
	}
}

func (s *testRegionRequestToThreeStoresSuite) TestLearnerReplicaSelector() {
	if config.NextGen {
		s.T().Skip("NextGen does not support replica read")
	}
	regionLoc, err := s.cache.LocateRegionByID(s.bo, s.regionID)
	s.Nil(err)
	s.NotNil(regionLoc)
	region := s.cache.GetCachedRegionWithRLock(regionLoc.Region)
	regionStore := region.getStore()
	req := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{}, kvrpcpb.Context{})

	// Create a fake region and change its leader to the last peer.
	regionStore = regionStore.clone()
	regionStore.workTiKVIdx = AccessIndex(len(regionStore.stores) - 1)
	sidx, _ := regionStore.accessStore(tiKVOnly, regionStore.workTiKVIdx)
	regionStore.stores[sidx].epoch++

	// Add a TiKV learner peer to the region.
	storeID := s.cluster.AllocID()
	s.cluster.AddStore(storeID, fmt.Sprintf("store%d", storeID))
	tikvLearner := &metapb.Peer{Id: s.cluster.AllocID(), StoreId: storeID, Role: metapb.PeerRole_Learner}
	tikvLearnerAccessIdx := len(regionStore.stores)
	regionStore.accessIndex[tiKVOnly] = append(regionStore.accessIndex[tiKVOnly], tikvLearnerAccessIdx)
	regionStore.stores = append(regionStore.stores, newUninitializedStore(tikvLearner.StoreId))
	regionStore.storeEpochs = append(regionStore.storeEpochs, 0)

	region = &Region{
		meta: region.GetMeta(),
	}
	refreshRegionTTL(region)
	region.meta.Peers = append(region.meta.Peers, tikvLearner)
	atomic.StorePointer(&region.store, unsafe.Pointer(regionStore))

	cache := NewRegionCache(s.cache.pdClient)
	defer cache.Close()
	cache.mu.Lock()
	cache.insertRegionToCache(region, true, true)
	cache.mu.Unlock()

	// Test accessFollower state with kv.ReplicaReadLearner request type.
	refreshRegionTTL(region)
	refreshEpochs(regionStore)
	req.ReplicaReadType = kv.ReplicaReadLearner
	replicaSelector, err := newReplicaSelector(cache, regionLoc.Region, req)
	s.NotNil(replicaSelector)
	s.Nil(err)

	// Invalidate the region if the leader is not in the region.
	refreshRegionTTL(region)
	rpcCtx, err := replicaSelector.next(s.bo, req)
	s.Nil(err)
	target := replicaSelector.target
	AssertRPCCtxEqual(s, rpcCtx, target, nil)
	s.Equal(target.peer.Role, metapb.PeerRole_Learner)
	s.Equal(target.peer.Id, tikvLearner.Id)
}

func (s *testRegionRequestToThreeStoresSuite) TestReplicaSelector() {
	if config.NextGen {
		s.T().Skip("NextGen does not support replica read")
	}
	regionLoc, err := s.cache.LocateRegionByID(s.bo, s.regionID)
	s.Nil(err)
	s.NotNil(regionLoc)
	region := s.cache.GetCachedRegionWithRLock(regionLoc.Region)
	regionStore := region.getStore()
	req := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{}, kvrpcpb.Context{})

	// Create a fake region and change its leader to the last peer.
	regionStore = regionStore.clone()
	regionStore.workTiKVIdx = AccessIndex(len(regionStore.stores) - 1)
	sidx, _ := regionStore.accessStore(tiKVOnly, regionStore.workTiKVIdx)
	regionStore.stores[sidx].epoch++
	regionStore.storeEpochs[sidx]++
	// Add a TiFlash peer to the region.
	tiflash := &metapb.Peer{Id: s.cluster.AllocID(), StoreId: s.cluster.AllocID()}
	regionStore.accessIndex[tiFlashOnly] = append(regionStore.accessIndex[tiFlashOnly], len(regionStore.stores))
	tiflashStore := newUninitializedStore(tiflash.StoreId)
	tiflashStore.storeType = tikvrpc.TiFlash
	regionStore.stores = append(regionStore.stores, tiflashStore)
	regionStore.storeEpochs = append(regionStore.storeEpochs, 0)

	region = &Region{
		meta: region.GetMeta(),
	}
	refreshRegionTTL(region)
	region.meta.Peers = append(region.meta.Peers, tiflash)
	atomic.StorePointer(&region.store, unsafe.Pointer(regionStore))

	// Disable the tick on health status.
	cache := NewRegionCache(s.cache.pdClient, RegionCacheNoHealthTick)
	defer cache.Close()
	cache.mu.Lock()
	cache.insertRegionToCache(region, true, true)
	cache.mu.Unlock()

	// Verify creating the replicaSelector.
	replicaSelector, err := newReplicaSelector(cache, regionLoc.Region, req)
	s.NotNil(replicaSelector)
	s.Nil(err)
	s.Equal(replicaSelector.region, region)
	// Should only contain TiKV stores.
	s.Equal(len(replicaSelector.replicas), regionStore.accessStoreNum(tiKVOnly))
	s.Equal(len(replicaSelector.replicas), len(regionStore.stores)-1)

	// Verify that the store matches the peer and epoch.
	for _, replica := range replicaSelector.replicas {
		s.Equal(replica.store.storeID, replica.peer.GetStoreId())
		s.Equal(replica.peer, region.getPeerOnStore(replica.store.storeID))
		s.True(replica.attempts == 0)

		for i, store := range regionStore.stores {
			if replica.store == store {
				s.Equal(replica.epoch, regionStore.storeEpochs[i])
			}
		}
	}

	// Try the leader for maxReplicaAttempt times
	for i := 1; i <= maxReplicaAttempt; i++ {
		rpcCtx, err := replicaSelector.next(s.bo, req)
		s.Nil(err)
		AssertRPCCtxEqual(s, rpcCtx, replicaSelector.replicas[regionStore.workTiKVIdx], nil)
		s.Equal(replicaSelector.replicas[regionStore.workTiKVIdx].attempts, i)
	}

	// After that it should switch to tryFollower
	for i := 0; i < len(replicaSelector.replicas)-1; i++ {
		rpcCtx, err := replicaSelector.next(s.bo, req)
		s.Nil(err)
		AssertRPCCtxEqual(s, rpcCtx, replicaSelector.target, nil)
		s.Equal(replicaSelector.target.attempts, 1)
		s.NotEqual(rpcCtx.Peer.Id, replicaSelector.replicas[regionStore.workTiKVIdx].peer.Id)
	}
	// If all replicas are tried, nil RPCContext should be returned
	rpcCtx, err := replicaSelector.next(s.bo, req)
	s.Nil(err)
	s.Nil(rpcCtx)
	// The region should be invalidated
	s.False(replicaSelector.region.isValid())

	// Test switching to tryFollower if leader is unreachable
	refreshRegionTTL(region)
	replicaSelector, err = newReplicaSelector(cache, regionLoc.Region, req)
	s.Nil(err)
	s.NotNil(replicaSelector)
	unreachable.injectConstantLiveness(cache.stores)
	_, err = replicaSelector.next(s.bo, req)
	s.Nil(err)
	replicaSelector.onSendFailure(s.bo, nil)
	rpcCtx, err = replicaSelector.next(s.bo, req)
	s.NotNil(rpcCtx)
	s.Nil(err)
	s.NotEqual(replicaSelector.target.peer.Id, region.GetLeaderPeerID())
	AssertRPCCtxEqual(s, rpcCtx, replicaSelector.target, nil)
	s.Equal(replicaSelector.target.attempts, 1)
	// If the NotLeader errors provides an unreachable leader, do not switch to it.
	replicaSelector.onNotLeader(s.bo, rpcCtx, &errorpb.NotLeader{
		RegionId: region.GetID(), Leader: &metapb.Peer{Id: s.peerIDs[regionStore.workTiKVIdx], StoreId: s.storeIDs[regionStore.workTiKVIdx]},
	})

	// If the leader is unreachable and forwarding is not enabled, just do not try
	// the unreachable leader.
	refreshEpochs(regionStore)
	replicaSelector, err = newReplicaSelector(cache, regionLoc.Region, req)
	s.Nil(err)
	s.NotNil(replicaSelector)
	// Now, livenessState is unreachable, so it will try a reachable follower instead of the unreachable leader.
	rpcCtx, err = replicaSelector.next(s.bo, req)
	s.Nil(err)
	s.NotNil(rpcCtx)
	s.NotEqual(regionStore.workTiKVIdx, replicaSelector.target.peer.Id, replicaSelector.replicas[regionStore.workTiKVIdx].peer.Id)

	// Do not try to use proxy if livenessState is unknown instead of unreachable.
	refreshEpochs(regionStore)
	cache.enableForwarding = true
	unknown.injectConstantLiveness(cache.stores)
	replicaSelector, err = newReplicaSelector(cache, regionLoc.Region, req)
	s.Nil(err)
	s.NotNil(replicaSelector)
	s.Eventually(func() bool {
		return regionStore.stores[regionStore.workTiKVIdx].getLivenessState() == unknown
	}, 3*time.Second, 200*time.Millisecond)
	// Now, livenessState is unknown. Even if forwarding is enabled, it should try followers
	// instead of using the proxy.
	rpcCtx, err = replicaSelector.next(s.bo, req)
	s.Nil(err)
	s.NotNil(rpcCtx)

	// Test switching to tryNewProxy if leader is unreachable and forwarding is enabled
	refreshEpochs(regionStore)
	cache.enableForwarding = true
	replicaSelector, err = newReplicaSelector(cache, regionLoc.Region, req)
	s.Nil(err)
	s.NotNil(replicaSelector)
	unreachable.injectConstantLiveness(cache.stores)
	s.Eventually(func() bool {
		return regionStore.stores[regionStore.workTiKVIdx].getLivenessState() == unreachable
	}, 3*time.Second, 200*time.Millisecond)
	// Now, livenessState is unreachable, so it will try a new proxy instead of the leader.
	rpcCtx, err = replicaSelector.next(s.bo, req)
	s.Nil(err)
	s.NotNil(rpcCtx)
	s.NotNil(replicaSelector.target)
	s.NotNil(replicaSelector.proxy)
	s.NotEqual(replicaSelector.target.peer.Id, &replicaSelector.proxy.peer.Id)
	AssertRPCCtxEqual(s, rpcCtx, replicaSelector.target, replicaSelector.proxy)
	s.Equal(replicaSelector.target.attempts, 1)
	s.Equal(replicaSelector.proxy.attempts, 1)

	// When the current proxy node fails, it should try another one.
	replicaSelector.onSendFailure(s.bo, nil)
	rpcCtx, err = replicaSelector.next(s.bo, req)
	s.NotNil(rpcCtx)
	s.Nil(err)
	s.Equal(replicaSelector.target.attempts, 2)
	s.Equal(replicaSelector.proxy.attempts, 1)

	// Test proxy store is saves when proxy is enabled
	replicaSelector.onSendSuccess(req)
	regionStore = region.getStore()
	s.Equal(replicaSelector.proxy.peer.Id, replicaSelector.replicas[regionStore.proxyTiKVIdx].peer.Id)

	// Test when proxyTiKVIdx is valid
	refreshEpochs(regionStore)
	cache.enableForwarding = true
	replicaSelector, err = newReplicaSelector(cache, regionLoc.Region, req)
	s.Nil(err)
	s.NotNil(replicaSelector)
	_, err = replicaSelector.next(s.bo, req)
	s.Nil(err)
	AssertRPCCtxEqual(s, rpcCtx, replicaSelector.target, replicaSelector.proxy)

	// Test accessFollower state with kv.ReplicaReadFollower request type.
	req = tikvrpc.NewReplicaReadRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{}, kv.ReplicaReadFollower, nil)
	refreshEpochs(regionStore)
	refreshLivenessStates(regionStore)
	replicaSelector, err = newReplicaSelector(cache, regionLoc.Region, req)
	s.Nil(err)
	s.NotNil(replicaSelector)

	for i := 0; i < regionStore.accessStoreNum(tiKVOnly)-1; i++ {
		rpcCtx, err := replicaSelector.next(s.bo, req)
		s.Nil(err)
		AssertRPCCtxEqual(s, rpcCtx, replicaSelector.target, nil)
	}
	// Fallback to the leader for 1 time
	rpcCtx, err = replicaSelector.next(s.bo, req)
	s.Nil(err)
	AssertRPCCtxEqual(s, rpcCtx, replicaSelector.replicas[regionStore.workTiKVIdx], nil)
	// All replicas are exhausted.
	rpcCtx, err = replicaSelector.next(s.bo, req)
	s.Nil(rpcCtx)
	s.Nil(err)

	// Test accessFollower state filtering epoch-stale stores.
	refreshRegionTTL(region)
	refreshEpochs(regionStore)
	// Mark all followers as stale.
	tiKVNum := regionStore.accessStoreNum(tiKVOnly)
	for i := 1; i < tiKVNum; i++ {
		regionStore.storeEpochs[(regionStore.workTiKVIdx+AccessIndex(i))%AccessIndex(tiKVNum)]++
	}
	replicaSelector, err = newReplicaSelector(cache, regionLoc.Region, req)
	s.NotNil(replicaSelector)
	s.Nil(err)
	// Should fallback to the leader immediately.
	rpcCtx, err = replicaSelector.next(s.bo, req)
	s.Nil(err)
	AssertRPCCtxEqual(s, rpcCtx, replicaSelector.replicas[regionStore.workTiKVIdx], nil)

	// Test accessFollower state filtering label-not-match stores.
	refreshRegionTTL(region)
	refreshEpochs(regionStore)
	refreshStoreHealthStatus(regionStore)
	labels := []*metapb.StoreLabel{
		{
			Key:   "a",
			Value: "b",
		},
	}
	regionStore.workTiKVIdx = AccessIndex(0)
	accessIdx := AccessIndex(regionStore.accessStoreNum(tiKVOnly) - 1)
	_, store := regionStore.accessStore(tiKVOnly, accessIdx)
	store.labels = labels
	for i := 0; i < 5; i++ {
		replicaSelector, err = newReplicaSelector(cache, regionLoc.Region, req, WithMatchLabels(labels))
		s.NotNil(replicaSelector)
		s.Nil(err)
		rpcCtx, err = replicaSelector.next(s.bo, req)
		s.Nil(err)
		AssertRPCCtxEqual(s, rpcCtx, replicaSelector.replicas[accessIdx], nil)
	}

	// Test accessFollower state with leaderOnly option
	refreshRegionTTL(region)
	refreshEpochs(regionStore)
	for i := 0; i < 5; i++ {
		replicaSelector, err = newReplicaSelector(cache, regionLoc.Region, req, WithLeaderOnly())
		s.NotNil(replicaSelector)
		s.Nil(err)
		rpcCtx, err = replicaSelector.next(s.bo, req)
		s.Nil(err)
		// Should always access the leader.
		AssertRPCCtxEqual(s, rpcCtx, replicaSelector.replicas[regionStore.workTiKVIdx], nil)
	}

	// Test accessFollower state with kv.ReplicaReadMixed request type.
	refreshRegionTTL(region)
	refreshEpochs(regionStore)
	req.ReplicaReadType = kv.ReplicaReadMixed
	replicaSelector, err = newReplicaSelector(cache, regionLoc.Region, req)
	s.NotNil(replicaSelector)
	s.Nil(err)

	// Invalidate the region if the leader is not in the region.
	refreshRegionTTL(region)
	replicaSelector.updateLeader(&metapb.Peer{Id: s.cluster.AllocID(), StoreId: s.cluster.AllocID()})
	s.False(region.isValid())
	// Don't try next replica if the region is invalidated.
	rpcCtx, err = replicaSelector.next(s.bo, req)
	s.Nil(rpcCtx)
	s.Nil(err)
}

// TODO(youjiali1995): Remove duplicated tests. This test may be duplicated with other
// tests but it's a dedicated one to test sending requests with the replica selector.
func (s *testRegionRequestToThreeStoresSuite) TestSendReqWithReplicaSelector() {
	s.NoError(failpoint.Enable("tikvclient/fastBackoffBySkipSleep", `return`))
	defer func() {
		s.NoError(failpoint.Disable("tikvclient/fastBackoffBySkipSleep"))
	}()
	req := tikvrpc.NewRequest(tikvrpc.CmdRawPut, &kvrpcpb.RawPutRequest{
		Key:   []byte("key"),
		Value: []byte("value"),
	})
	region, err := s.cache.LocateRegionByID(s.bo, s.regionID)
	s.Nil(err)
	s.NotNil(region)
	regionStore := s.cache.GetCachedRegionWithRLock(region.Region).getStore()
	s.NotNil(regionStore)

	reloadRegion := func() {
		if s.regionRequestSender.replicaSelector != nil {
			s.regionRequestSender.replicaSelector.invalidateRegion()
		} else {
			s.cache.InvalidateCachedRegion(region.Region)
		}
		region, _ = s.cache.LocateRegionByID(s.bo, s.regionID)
		regionStore = s.cache.GetCachedRegionWithRLock(region.Region).getStore()
	}

	hasFakeRegionError := func(resp *tikvrpc.Response) bool {
		if resp == nil {
			return false
		}
		regionErr, err := resp.GetRegionError()
		if err != nil {
			return false
		}
		return retry.IsFakeRegionError(regionErr)
	}

	// Normal
	bo := retry.NewBackoffer(context.Background(), -1)
	sender := s.regionRequestSender
	resp, _, err := sender.SendReq(bo, req, region.Region, client.ReadTimeoutShort)
	s.Nil(err)
	s.NotNil(resp)
	s.True(bo.GetTotalBackoffTimes() == 0)

	// Switch to the next Peer due to store failure and the leader is on the next peer.
	bo = retry.NewBackoffer(context.Background(), -1)
	s.cluster.ChangeLeader(s.regionID, s.peerIDs[1])
	s.cluster.StopStore(s.storeIDs[0])
	resp, _, err = sender.SendReq(bo, req, region.Region, client.ReadTimeoutShort)
	s.Nil(err)
	s.NotNil(resp)
	s.Equal(sender.replicaSelector.target.peer.Id, s.peerIDs[1])
	s.True(bo.GetTotalBackoffTimes() == 1)
	s.cluster.StartStore(s.storeIDs[0])
	atomic.StoreUint32(&regionStore.stores[0].livenessState, uint32(reachable))

	// Leader is updated because of send success, so no backoff.
	reloadRegion()
	bo = retry.NewBackoffer(context.Background(), -1)
	var rpcCtx *RPCContext
	resp, rpcCtx, _, err = sender.SendReqCtx(bo, req, region.Region, client.ReadTimeoutShort, tikvrpc.TiKV)
	s.Nil(err)
	s.NotNil(resp)
	s.NotNil(rpcCtx)
	s.Equal(rpcCtx.Peer.Id, s.peerIDs[1])
	s.True(bo.GetTotalBackoffTimes() == 0)

	// Switch to the next peer due to leader failure but the new leader is not elected.
	// Region will be invalidated due to store epoch changed.
	reloadRegion()
	s.cluster.StopStore(s.storeIDs[1])
	bo = retry.NewBackoffer(context.Background(), -1)
	resp, _, err = sender.SendReq(bo, req, region.Region, time.Second)
	s.Nil(err)
	s.True(hasFakeRegionError(resp))
	s.Equal(bo.GetTotalBackoffTimes(), 1)
	s.cluster.StartStore(s.storeIDs[1])
	atomic.StoreUint32(&regionStore.stores[1].livenessState, uint32(reachable))

	// Leader is changed. No backoff.
	reloadRegion()
	s.cluster.ChangeLeader(s.regionID, s.peerIDs[0])
	bo = retry.NewBackoffer(context.Background(), -1)
	resp, _, err = sender.SendReq(bo, req, region.Region, time.Second)
	s.Nil(err)
	s.NotNil(resp)
	s.Equal(bo.GetTotalBackoffTimes(), 0)

	// No leader. Backoff for each replica and runs out all replicas.
	s.cluster.GiveUpLeader(s.regionID)
	bo = retry.NewBackoffer(context.Background(), -1)
	resp, _, err = sender.SendReq(bo, req, region.Region, time.Second)
	s.Nil(err)
	s.True(hasFakeRegionError(resp))
	s.Equal(bo.GetTotalBackoffTimes(), 3)
	s.False(sender.replicaSelector.region.isValid())
	s.cluster.ChangeLeader(s.regionID, s.peerIDs[0])

	// The leader store is alive but can't provide service.
	reachable.injectConstantLiveness(s.cache.stores)
	s.Eventually(func() bool {
		stores := sender.replicaSelector.region.getStore().stores
		return stores[0].getLivenessState() == reachable &&
			stores[1].getLivenessState() == reachable &&
			stores[2].getLivenessState() == reachable
	}, 3*time.Second, 200*time.Millisecond)
	// Region will be invalidated due to running out of all replicas.
	reloadRegion()
	s.cluster.StopStore(s.storeIDs[0])
	bo = retry.NewBackoffer(context.Background(), -1)
	resp, _, err = sender.SendReq(bo, req, region.Region, time.Second)
	s.Nil(err)
	s.True(hasFakeRegionError(resp))
	s.False(sender.replicaSelector.region.isValid())
	s.Equal(bo.GetTotalBackoffTimes(), maxReplicaAttempt+2)
	s.cluster.StartStore(s.storeIDs[0])

	// Verify that retry the same replica when meets ServerIsBusy/MaxTimestampNotSynced/ReadIndexNotReady/ProposalInMergingMode.
	for _, regionErr := range []*errorpb.Error{
		// ServerIsBusy takes too much time to test.
		// {ServerIsBusy: &errorpb.ServerIsBusy{}},
		{MaxTimestampNotSynced: &errorpb.MaxTimestampNotSynced{}},
		{ReadIndexNotReady: &errorpb.ReadIndexNotReady{}},
		{ProposalInMergingMode: &errorpb.ProposalInMergingMode{}},
	} {
		func() {
			oc := sender.client
			defer func() {
				sender.client = oc
			}()
			s.regionRequestSender.client = &fnClient{fn: func(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (response *tikvrpc.Response, err error) {
				// Return the specific region error when accesses the leader.
				if addr == s.cluster.GetStore(s.storeIDs[0]).Address {
					return &tikvrpc.Response{Resp: &kvrpcpb.RawPutResponse{RegionError: regionErr}}, nil
				}
				// Return the not leader error when accesses followers.
				return &tikvrpc.Response{Resp: &kvrpcpb.RawPutResponse{RegionError: &errorpb.Error{
					NotLeader: &errorpb.NotLeader{
						RegionId: region.Region.id, Leader: &metapb.Peer{Id: s.peerIDs[0], StoreId: s.storeIDs[0]},
					}}}}, nil

			}}
			reloadRegion()
			bo = retry.NewBackoffer(context.Background(), -1)
			resp, _, err := sender.SendReq(bo, req, region.Region, time.Second)
			s.Nil(err)
			s.True(hasFakeRegionError(resp))
			s.False(sender.replicaSelector.region.isValid())
			s.Equal(bo.GetTotalBackoffTimes(), maxReplicaAttempt+2)
		}()
	}

	// Verify switch to the next peer immediately when meets StaleCommand.
	reloadRegion()
	func() {
		oc := sender.client
		defer func() {
			sender.client = oc
		}()
		s.regionRequestSender.client = &fnClient{fn: func(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (response *tikvrpc.Response, err error) {
			return &tikvrpc.Response{Resp: &kvrpcpb.RawPutResponse{RegionError: &errorpb.Error{StaleCommand: &errorpb.StaleCommand{}}}}, nil
		}}
		reloadRegion()
		bo = retry.NewBackoffer(context.Background(), -1)
		resp, _, err := sender.SendReq(bo, req, region.Region, time.Second)
		s.Nil(err)
		s.True(hasFakeRegionError(resp))
		s.False(sender.replicaSelector.region.isValid())
		s.Equal(bo.GetTotalBackoffTimes(), 0)
	}()

	// Verify don't invalidate region when meets unknown region errors.
	reloadRegion()
	func() {
		oc := sender.client
		defer func() {
			sender.client = oc
		}()
		s.regionRequestSender.client = &fnClient{fn: func(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (response *tikvrpc.Response, err error) {
			return &tikvrpc.Response{Resp: &kvrpcpb.RawPutResponse{RegionError: &errorpb.Error{Message: ""}}}, nil
		}}
		reloadRegion()
		bo = retry.NewBackoffer(context.Background(), -1)
		resp, _, err := sender.SendReq(bo, req, region.Region, time.Second)
		s.Nil(err)
		s.True(hasFakeRegionError(resp))
		s.False(sender.replicaSelector.region.isValid())
		s.Equal(bo.GetTotalBackoffTimes(), 0)
	}()

	// Verify invalidate region when meets StoreNotMatch/RegionNotFound/EpochNotMatch/NotLeader and can't find the leader in region.
	for i, regionErr := range []*errorpb.Error{
		{StoreNotMatch: &errorpb.StoreNotMatch{}},
		{RegionNotFound: &errorpb.RegionNotFound{}},
		{EpochNotMatch: &errorpb.EpochNotMatch{}},
		{NotLeader: &errorpb.NotLeader{Leader: &metapb.Peer{}}}} {
		func() {
			oc := sender.client
			defer func() {
				sender.client = oc
			}()
			s.regionRequestSender.client = &fnClient{fn: func(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (response *tikvrpc.Response, err error) {
				return &tikvrpc.Response{Resp: &kvrpcpb.RawPutResponse{RegionError: regionErr}}, nil

			}}
			reloadRegion()
			bo = retry.NewBackoffer(context.Background(), -1)
			resp, _, err := sender.SendReq(bo, req, region.Region, time.Second)

			// Return a sendError when meets NotLeader and can't find the leader in the region.
			if i == 3 {
				s.Nil(err)
				s.True(hasFakeRegionError(resp))
			} else {
				s.Nil(err)
				s.NotNil(resp)
				regionErr, _ := resp.GetRegionError()
				s.NotNil(regionErr)
			}
			s.False(sender.replicaSelector.region.isValid())
			s.Equal(bo.GetTotalBackoffTimes(), 0)
		}()
	}

	// Runs out of all replicas and then returns a send error.
	unreachable.injectConstantLiveness(s.cache.stores)
	reloadRegion()
	for _, store := range s.storeIDs {
		s.cluster.StopStore(store)
	}
	bo = retry.NewBackoffer(context.Background(), -1)
	resp, _, err = sender.SendReq(bo, req, region.Region, time.Second)
	s.Nil(err)
	s.True(hasFakeRegionError(resp))
	s.True(bo.GetTotalBackoffTimes() == 3)
	s.False(sender.replicaSelector.region.isValid())
	for _, store := range s.storeIDs {
		s.cluster.StartStore(store)
	}
}

func (s *testRegionRequestToThreeStoresSuite) TestNoisyTenantServerIsBusyStaysOnLeader() {
	regionLoc, err := s.cache.LocateRegionByID(s.bo, s.regionID)
	s.Nil(err)
	s.NotNil(regionLoc)
	const group = "uds_006"
	newReq := func(g string) *tikvrpc.Request {
		req := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{}, kvrpcpb.Context{
			BusyThresholdMs: 50,
		})
		req.ResourceControlContext = &kvrpcpb.ResourceControlContext{ResourceGroupName: g}
		return req
	}
	req := newReq(group)

	replicaSelector, err := newReplicaSelector(s.cache, regionLoc.Region, req)
	s.Nil(err)
	s.NotNil(replicaSelector)
	leaderStore := replicaSelector.replicas[replicaSelector.region.getStore().workTiKVIdx].store
	defer func() {
		leaderStore.noisyGroups.replace(nil, time.Now())
	}()

	bo := retry.NewBackoffer(context.Background(), -1)
	rpcCtx, err := replicaSelector.next(bo, req)
	s.Nil(err)
	s.Equal(rpcCtx.Peer.Id, s.leaderPeer)

	// The reply carries no group. Whether the busy store blames this request's
	// group comes from its health feedback alone.
	leaderStore.noisyGroups.replace([]string{group}, time.Now())
	shouldRetry, err := replicaSelector.onServerIsBusy(bo, rpcCtx, req, &errorpb.ServerIsBusy{
		Reason: "scheduler is busy",
	})
	s.Nil(err)
	s.True(shouldRetry)
	s.True(replicaSelector.pinnedByNoisyReply)

	// A wait over the threshold would normally divert the retry to an idle
	// replica, which only reaches this same leader again as a ReadIndex.
	rpcCtx, err = replicaSelector.next(bo, req)
	s.Nil(err)
	s.Equal(rpcCtx.Peer.Id, s.leaderPeer)
	s.False(req.ReplicaRead)
	s.False(req.StaleRead)
	s.Zero(req.BusyThresholdMs)
	s.Equal(kv.ReplicaReadLeader, req.ReplicaReadType, "a pinned retry is a leader read, which the prefer-leader slow score skips")

	// The store is not marked slow: overload is a signal of its own, and nothing
	// here has touched the latency-driven one.
	s.False(rpcCtx.Store.healthStatus.IsSlow())

	// A bystander's busy reply from the same store takes upstream's path.
	other := newReq("uds_007")
	otherSel, err := newReplicaSelector(s.cache, regionLoc.Region, other)
	s.Nil(err)
	bo = retry.NewBackoffer(context.Background(), -1)
	rpcCtx, err = otherSel.next(bo, other)
	s.Nil(err)
	s.Equal(rpcCtx.Peer.Id, s.leaderPeer)
	shouldRetry, err = otherSel.onServerIsBusy(bo, rpcCtx, other, &errorpb.ServerIsBusy{
		Reason: "scheduler is busy",
	})
	s.Nil(err)
	s.True(shouldRetry)
	s.False(otherSel.pinnedByNoisyReply)
	s.EqualValues(50, other.BusyThresholdMs)

	// The reply is judged by the store that sent it, not by the selector's
	// target: a follower's blame does not pin a reply the leader sent, and a
	// follower's own blame pins the reply it sent even though the target is the
	// leader.
	var followerStore *Store
	for _, r := range replicaSelector.replicas {
		if r.store != leaderStore {
			followerStore = r.store
			break
		}
	}
	s.NotNil(followerStore)
	defer followerStore.noisyGroups.replace(nil, time.Now())
	judge := func(replying *Store, blaming *Store) bool {
		leaderStore.noisyGroups.replace(nil, time.Now())
		followerStore.noisyGroups.replace(nil, time.Now())
		blaming.noisyGroups.replace([]string{group}, time.Now())
		r := newReq(group)
		sel, err := newReplicaSelector(s.cache, regionLoc.Region, r)
		s.Nil(err)
		bo := retry.NewBackoffer(context.Background(), -1)
		ctx, err := sel.next(bo, r)
		s.Nil(err)
		s.Equal(ctx.Peer.Id, s.leaderPeer)
		replyCtx := *ctx
		replyCtx.Store = replying
		shouldRetry, err := sel.onServerIsBusy(bo, &replyCtx, r, &errorpb.ServerIsBusy{Reason: "scheduler is busy"})
		s.Nil(err)
		s.True(shouldRetry)
		return sel.pinnedByNoisyReply
	}
	s.False(judge(leaderStore, followerStore))
	s.True(judge(followerStore, followerStore))

	// Batched coprocessor tasks under a busy threshold are never retried here,
	// blamed or not: upstream hands them back to the caller, which re-plans
	// them. The blame arrives after the first attempt, so the threshold is
	// still set; a steered first attempt has already dropped it.
	leaderStore.noisyGroups.replace(nil, time.Now())
	followerStore.noisyGroups.replace(nil, time.Now())
	cop := tikvrpc.NewRequest(tikvrpc.CmdCop, &coprocessor.Request{
		Tasks: []*coprocessor.StoreBatchTask{{RegionId: s.regionID}},
	}, kvrpcpb.Context{BusyThresholdMs: 50})
	cop.ResourceControlContext = &kvrpcpb.ResourceControlContext{ResourceGroupName: group}
	copSel, err := newReplicaSelector(s.cache, regionLoc.Region, cop)
	s.Nil(err)
	bo = retry.NewBackoffer(context.Background(), -1)
	rpcCtx, err = copSel.next(bo, cop)
	s.Nil(err)
	s.Equal(rpcCtx.Peer.Id, s.leaderPeer)
	leaderStore.noisyGroups.replace([]string{group}, time.Now())
	shouldRetry, err = copSel.onServerIsBusy(bo, rpcCtx, cop, &errorpb.ServerIsBusy{
		Reason:          "scheduler is busy",
		EstimatedWaitMs: 100,
	})
	s.Nil(err)
	s.False(shouldRetry, "batched cop tasks go back to the caller")
	s.False(copSel.pinnedByNoisyReply)
}

func (s *testRegionRequestToThreeStoresSuite) TestNoisyTenantTimeoutKeepsLeader() {
	regionLoc, err := s.cache.LocateRegionByID(s.bo, s.regionID)
	s.Nil(err)
	s.NotNil(regionLoc)
	bo := retry.NewBackoffer(context.Background(), -1)
	const group = "uds_006"
	newReq := func(readType kv.ReplicaReadType) *tikvrpc.Request {
		req := tikvrpc.NewReplicaReadRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{}, readType, nil)
		req.BusyThresholdMs = 50
		req.ResourceControlContext = &kvrpcpb.ResourceControlContext{ResourceGroupName: group}
		return req
	}

	req := newReq(kv.ReplicaReadMixed)
	selector, err := newReplicaSelector(s.cache, regionLoc.Region, req)
	s.Nil(err)
	leaderIdx := selector.region.getStore().workTiKVIdx
	leaderStore := selector.replicas[leaderIdx].store
	defer func() {
		leaderStore.noisyGroups.replace(nil, time.Now())
	}()

	// First attempt: the store blames this request's group, so it goes to the
	// leader.
	leaderStore.noisyGroups.replace([]string{group}, time.Now())
	rpcCtx, err := selector.next(bo, req)
	s.Nil(err)
	s.Equal(rpcCtx.Peer.Id, s.leaderPeer)
	s.Zero(req.BusyThresholdMs)

	// The leader then times out. Upstream a configurable-timeout deadline
	// disqualifies it and turns the retry into a replica read on a follower, but
	// a follower throttles the same group against the same quota, so the blamed
	// group's retry waits and stays here rather than spending a ReadIndex.
	handled, err := selector.onNoisyTenantTimeout(bo, rpcCtx, req)
	s.Nil(err)
	s.True(handled)
	s.False(selector.replicas[leaderIdx].hasFlag(deadlineErrUsingConfTimeoutFlag))
	rpcCtx, err = selector.next(bo, req)
	s.Nil(err)
	s.NotNil(rpcCtx)
	s.Equal(rpcCtx.Peer.Id, s.leaderPeer, "the blamed group's deadline retry stays on the leader")
	s.False(req.ReplicaRead)
	s.False(req.StaleRead)
	s.Equal(kv.ReplicaReadLeader, req.ReplicaReadType, "a pinned retry is a leader read, which the prefer-leader slow score skips")

	// A deadline the store does not blame on the group is upstream's to handle:
	// the flag goes on the leader and the retry diverts to a follower as a
	// replica read, overloaded store or not.
	leaderStore.noisyGroups.replace(nil, time.Now())
	other := newReq(kv.ReplicaReadLeader)
	otherSel, err := newReplicaSelector(s.cache, regionLoc.Region, other)
	s.Nil(err)
	rpcCtx, err = otherSel.next(bo, other)
	s.Nil(err)
	s.Equal(rpcCtx.Peer.Id, s.leaderPeer)
	handled, err = otherSel.onNoisyTenantTimeout(bo, rpcCtx, other)
	s.Nil(err)
	s.False(handled)
	s.True(otherSel.onReadReqConfigurableTimeout(other))
	rpcCtx, err = otherSel.next(bo, other)
	s.Nil(err)
	s.NotNil(rpcCtx)
	s.NotEqual(rpcCtx.Peer.Id, s.leaderPeer, "without the blame the deadline flag is left to upstream")
	s.True(other.ReplicaRead)

	// Blame the store stopped reporting has expired with the mark. A timeout now
	// is a disk or network stall, not the group's own queue, and must not renew
	// the overload or the pin on the store's old diagnosis.
	leaderStore.recordHealthFeedback(&kvrpcpb.HealthFeedback{
		StoreId:       leaderStore.storeID,
		FeedbackSeqNo: 1,
		NoisyGroups:   &kvrpcpb.NoisyGroups{Names: []string{group}},
	})
	expired := time.Now().Add(-noisyGroupsFreshDuration)
	leaderStore.noisyGroups.report.Load().at = expired
	stale := newReq(kv.ReplicaReadLeader)
	staleSel, err := newReplicaSelector(s.cache, regionLoc.Region, stale)
	s.Nil(err)
	rpcCtx, err = staleSel.next(bo, stale)
	s.Nil(err)
	s.Equal(rpcCtx.Peer.Id, s.leaderPeer)
	handled, err = staleSel.onNoisyTenantTimeout(bo, rpcCtx, stale)
	s.Nil(err)
	s.False(handled, "a timeout does not renew expired blame")
	s.False(staleSel.pinnedByNoisyReply)
}

func (s *testRegionRequestToThreeStoresSuite) TestNoisyGroupFeedbackPinsToLeader() {
	if config.NextGen {
		s.T().Skip("NextGen does not support replica read")
	}
	const group = "uds_006"

	regionLoc, err := s.cache.LocateRegionByID(s.bo, s.regionID)
	s.Nil(err)
	s.NotNil(regionLoc)
	bo := retry.NewBackoffer(context.Background(), -1)
	newReq := func(g string, readType kv.ReplicaReadType) *tikvrpc.Request {
		req := tikvrpc.NewReplicaReadRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{}, readType, nil)
		req.BusyThresholdMs = 50
		if g != "" {
			req.ResourceControlContext = &kvrpcpb.ResourceControlContext{ResourceGroupName: g}
		}
		return req
	}
	selectOnce := func(req *tikvrpc.Request) *RPCContext {
		selector, err := newReplicaSelector(s.cache, regionLoc.Region, req)
		s.Nil(err)
		rpcCtx, err := selector.next(bo, req)
		s.Nil(err)
		return rpcCtx
	}

	// Find the leader's store the way a request does, then let it report that a
	// group is noisy, as it would on its next health feedback.
	probe := newReq(group, kv.ReplicaReadLeader)
	leaderStore := selectOnce(probe).Store
	defer func() {
		leaderStore.noisyGroups.replace(nil, time.Now())
	}()
	s.Equal(uint32(50), probe.BusyThresholdMs, "nothing steered before the store says anything")

	leaderStore.recordHealthFeedback(&kvrpcpb.HealthFeedback{
		StoreId:     leaderStore.storeID,
		NoisyGroups: &kvrpcpb.NoisyGroups{Names: []string{group}},
	})

	// Every non-stale read type from the named group now resolves to the
	// leader: a follower would only return here for a ReadIndex, and that
	// message shares raft connections with this group's own traffic.
	for _, readType := range []kv.ReplicaReadType{
		kv.ReplicaReadLeader, kv.ReplicaReadFollower,
		kv.ReplicaReadMixed, kv.ReplicaReadPreferLeader,
	} {
		req := newReq(group, readType)
		rpcCtx := selectOnce(req)
		s.NotNil(rpcCtx, "readType=%v", readType)
		s.Equal(rpcCtx.Peer.Id, s.leaderPeer, "readType=%v", readType)
		s.False(req.ReplicaRead, "readType=%v", readType)
		s.Zero(req.BusyThresholdMs, "readType=%v", readType)
	}

	// A write from the named group is bound to the leader already, so there is
	// nothing to steer and nothing to count.
	write := tikvrpc.NewRequest(tikvrpc.CmdPrewrite, &kvrpcpb.PrewriteRequest{}, kvrpcpb.Context{
		ResourceControlContext: &kvrpcpb.ResourceControlContext{ResourceGroupName: group},
	})
	readCounter := func(col prometheus.Collector) float64 {
		ch := make(chan prometheus.Metric, 1)
		col.Collect(ch)
		var m dto.Metric
		s.Nil((<-ch).Write(&m))
		return m.Counter.GetValue()
	}
	pinnedBefore := readCounter(metrics.TiKVNoisyTenantLeaderPinnedCounter)
	writeSel, err := newReplicaSelector(s.cache, regionLoc.Region, write)
	s.Nil(err)
	rpcCtx, err := writeSel.next(bo, write)
	s.Nil(err)
	s.NotNil(rpcCtx)
	s.Equal(rpcCtx.Peer.Id, s.leaderPeer)
	s.Equal(pinnedBefore, readCounter(metrics.TiKVNoisyTenantLeaderPinnedCounter), "a write is not counted as pinned")

	// Nobody else is steered. A bystander, and a request with no group at all,
	// keep the routing and the busy threshold they came with -- the overload is
	// the named group's to answer for, and moving everyone onto the leader adds
	// load to the store that just said it was overloaded.
	for _, readType := range []kv.ReplicaReadType{
		kv.ReplicaReadLeader, kv.ReplicaReadFollower,
		kv.ReplicaReadMixed, kv.ReplicaReadPreferLeader,
	} {
		for _, g := range []string{"uds_007", ""} {
			req := newReq(g, readType)
			rpcCtx := selectOnce(req)
			s.NotNil(rpcCtx, "readType=%v group=%q", readType, g)
			s.Equal(uint32(50), req.BusyThresholdMs, "readType=%v group=%q", readType, g)
			if readType == kv.ReplicaReadFollower {
				s.NotEqual(rpcCtx.Peer.Id, s.leaderPeer, "readType=%v group=%q", readType, g)
			}
		}
	}

	// A stale read is left alone: it is served from a follower's own state
	// without a ReadIndex, so it already keeps off the leader, and steering it
	// would move load onto the store that just said it was overloaded.
	stale := newReq(group, kv.ReplicaReadMixed)
	stale.StaleRead = true
	selectOnce(stale)
	s.True(stale.StaleRead)
	s.Equal(uint32(50), stale.BusyThresholdMs)

	// Once the store reports that it blames nobody, steering stops.
	leaderStore.recordHealthFeedback(&kvrpcpb.HealthFeedback{
		StoreId:     leaderStore.storeID,
		NoisyGroups: &kvrpcpb.NoisyGroups{},
	})
	after := newReq(group, kv.ReplicaReadLeader)
	selectOnce(after)
	s.Equal(uint32(50), after.BusyThresholdMs)
}

func (s *testRegionRequestToThreeStoresSuite) TestPinnedLeaderIsKeptOutOfSlowScore() {
	const group = "uds_006"

	regionLoc, err := s.cache.LocateRegionByID(s.bo, s.regionID)
	s.Nil(err)
	s.NotNil(regionLoc)

	newReq := func(g string) *tikvrpc.Request {
		req := tikvrpc.NewReplicaReadRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{}, kv.ReplicaReadPreferLeader, nil)
		if g != "" {
			req.ResourceControlContext = &kvrpcpb.ResourceControlContext{ResourceGroupName: g}
		}
		return req
	}

	// Find the leader's store the way a request does, so the feedback below can
	// be given to the store the sends will land on.
	selector, err := newReplicaSelector(s.cache, regionLoc.Region, newReq(group))
	s.Nil(err)
	probeCtx, err := selector.next(retry.NewBackoffer(context.Background(), -1), newReq(group))
	s.Nil(err)
	leaderStore := probeCtx.Store
	s.Equal(s.leaderPeer, probeCtx.Peer.Id)
	defer func() {
		leaderStore.noisyGroups.replace(nil, time.Now())
	}()

	// Runs while the request is in flight, standing in for a HealthFeedback
	// the batch receiver applies before it delivers this reply.
	var inFlight func()
	sender := NewRegionRequestSender(s.cache, &fnClient{fn: func(
		ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration,
	) (*tikvrpc.Response, error) {
		if inFlight != nil {
			inFlight()
		}
		return &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{}}, nil
	}}, oracle.NoopReadTSValidator{})
	// Sends one request to the leader and reports whether that attempt's latency
	// was added to the store's client-side slow score.
	send := func(g string) bool {
		before := atomic.LoadUint64(&leaderStore.healthStatus.clientSideSlowScore.intervalUpdCount)
		bo := retry.NewBackoffer(context.Background(), -1)
		resp, rpcCtx, _, err := sender.SendReqCtx(bo, newReq(g), regionLoc.Region, time.Second, tikvrpc.TiKV)
		s.Nil(err)
		s.NotNil(resp)
		if rpcCtx != nil { // the async path does not hand one back
			s.Equal(leaderStore, rpcCtx.Store)
		}
		return atomic.LoadUint64(&leaderStore.healthStatus.clientSideSlowScore.intervalUpdCount) > before
	}

	// The sync and async send paths each carry their own copy of the condition.
	for _, async := range []bool{false, true} {
		if async {
			s.Nil(failpoint.Enable("tikvclient/useSendReqAsync", `return(true)`))
		}

		leaderStore.noisyGroups.replace(nil, time.Now())
		s.True(send(group), "normal routing is ordinary traffic, async=%v", async)

		leaderStore.recordHealthFeedback(&kvrpcpb.HealthFeedback{
			StoreId:     leaderStore.storeID,
			NoisyGroups: &kvrpcpb.NoisyGroups{Names: []string{group}},
		})

		// The store blames this group. Its latency is the group's own
		// throttling, and the slow score is store-wide with no group dimension
		// to keep it out of, so the attempt is not measured, however it was
		// routed.
		s.False(send(group), "a blamed group's attempt is not measured, async=%v", async)
		// A bystander reaching the same store was routed normally, and is.
		s.True(send("uds_007"), "a bystander is still measured, async=%v", async)

		// The blame was in force when the attempt was sent, so its latency is
		// the group's throttling even if the blame is gone by the reply.
		inFlight = func() { leaderStore.noisyGroups.replace(nil, time.Now()) }
		s.False(send(group), "a blame withdrawn in flight still excludes the attempt, async=%v", async)
		s.True(send("uds_007"), "a bystander is measured through the withdrawal, async=%v", async)
		leaderStore.recordHealthFeedback(&kvrpcpb.HealthFeedback{
			StoreId:     leaderStore.storeID,
			NoisyGroups: &kvrpcpb.NoisyGroups{Names: []string{group}},
		})
		inFlight = func() {
			leaderStore.noisyGroups.replace([]string{group}, time.Now().Add(-noisyGroupsFreshDuration))
		}
		s.False(send(group), "a blame expired in flight still excludes the attempt, async=%v", async)
		inFlight = nil

		if async {
			s.Nil(failpoint.Disable("tikvclient/useSendReqAsync"))
		}
	}
}

func (s *testRegionRequestToThreeStoresSuite) TestLoadBasedReplicaRead() {
	if config.NextGen {
		s.T().Skip("NextGen does not support replica read")
	}
	regionLoc, err := s.cache.LocateRegionByID(s.bo, s.regionID)
	s.Nil(err)
	s.NotNil(regionLoc)
	region := s.cache.GetCachedRegionWithRLock(regionLoc.Region)
	req := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{}, kvrpcpb.Context{
		BusyThresholdMs: 50,
	})

	replicaSelector, err := newReplicaSelector(s.cache, regionLoc.Region, req)
	s.NotNil(replicaSelector)
	s.Nil(err)
	s.Equal(replicaSelector.region, region)
	// The busyThreshold in replicaSelector should be initialized with the request context.
	s.Equal(replicaSelector.busyThreshold, 50*time.Millisecond)

	bo := retry.NewBackoffer(context.Background(), -1)
	rpcCtx, err := replicaSelector.next(bo, req)
	s.Nil(err)
	s.Equal(rpcCtx.Peer.Id, s.leaderPeer)
	s.False(req.ReplicaRead)
	s.Equal(req.BusyThresholdMs, uint32(50))

	// Receive a ServerIsBusy error
	replicaSelector.onServerIsBusy(bo, rpcCtx, req, &errorpb.ServerIsBusy{
		EstimatedWaitMs: 500,
	})

	rpcCtx, err = replicaSelector.next(bo, req)
	s.Nil(err)
	s.NotEqual(rpcCtx.Peer.Id, s.leaderPeer)
	s.True(req.ReplicaRead)
	s.Equal(req.BusyThresholdMs, uint32(50))
	lastPeerID := rpcCtx.Peer.Id

	replicaSelector.onServerIsBusy(bo, rpcCtx, req, &errorpb.ServerIsBusy{
		EstimatedWaitMs: 800,
	})

	rpcCtx, err = replicaSelector.next(bo, req)
	s.Nil(err)
	// Should choose a peer different from before
	s.NotEqual(rpcCtx.Peer.Id, s.leaderPeer)
	s.NotEqual(rpcCtx.Peer.Id, lastPeerID)
	s.True(req.ReplicaRead)
	s.Equal(req.BusyThresholdMs, uint32(50))

	// All peers are too busy
	replicaSelector.onServerIsBusy(bo, rpcCtx, req, &errorpb.ServerIsBusy{
		EstimatedWaitMs: 150,
	})
	lessBusyPeer := rpcCtx.Peer.Id

	// Then, send to the leader again with no threshold.
	rpcCtx, err = replicaSelector.next(bo, req)
	s.Nil(err)
	s.Equal(rpcCtx.Peer.Id, s.leaderPeer)
	s.False(req.ReplicaRead)
	s.Equal(req.BusyThresholdMs, uint32(0))
	s.True(replicaSelector.region.isValid()) // don't invalidate region when can't find an idle replica.

	time.Sleep(120 * time.Millisecond)

	// When there comes a new request, it should skip busy leader and choose a less busy store
	req.BusyThresholdMs = 50
	replicaSelector, err = newReplicaSelector(s.cache, regionLoc.Region, req)
	s.NotNil(replicaSelector)
	s.Nil(err)
	rpcCtx, err = replicaSelector.next(bo, req)
	s.Nil(err)
	s.Equal(rpcCtx.Peer.Id, lessBusyPeer)
	s.True(req.ReplicaRead)
}

// TestServerIsBusyOnlyTaintsReadStateForReadRequests verifies that a ServerIsBusy
// rejected by write flow control (tikv/tikv#20076) does not update the store's
// read-side load/health state, while read-path rejections still do.
func (s *testRegionRequestToThreeStoresSuite) TestServerIsBusyOnlyTaintsReadStateForReadRequests() {
	regionLoc, err := s.cache.LocateRegionByID(s.bo, s.regionID)
	s.Nil(err)
	s.NotNil(regionLoc)

	bo := retry.NewBackoffer(context.Background(), -1)
	// The read-state update in onServerIsBusy happens before any backoff, so use a
	// noop backoffer to return immediately instead of sleeping for seconds. That
	// keeps the assertion right next to the update and avoids the async health
	// check decaying the score in between.
	noopBo := retry.NewNoopBackoff(context.Background())

	// probe sends the given request through a fresh replica selector, delivers a
	// ServerIsBusy to the selected store and returns that store. The store's
	// read-side state is reset before each probe so cases don't leak into each
	// other.
	probe := func(req *tikvrpc.Request, busy *errorpb.ServerIsBusy) *Store {
		selector, err := newReplicaSelector(s.cache, regionLoc.Region, req)
		s.Nil(err)
		s.NotNil(selector)
		rpcCtx, err := selector.next(bo, req)
		s.Nil(err)
		s.NotNil(rpcCtx)
		store := rpcCtx.Store
		s.NotNil(store)
		store.healthStatus.clientSideSlowScore.resetSlowScore()
		store.healthStatus.updateSlowFlag()
		store.loadStats.Store(nil)
		_, _ = selector.onServerIsBusy(noopBo, rpcCtx, req, busy)
		return store
	}

	prewrite := tikvrpc.NewRequest(tikvrpc.CmdPrewrite, &kvrpcpb.PrewriteRequest{}, kvrpcpb.Context{})
	get := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{}, kvrpcpb.Context{})

	// A write rejected by write flow control must not be treated as read-side pressure.
	store := probe(prewrite, &errorpb.ServerIsBusy{})
	s.False(store.GetHealthStatus().IsSlow())
	s.Zero(store.EstimatedWaitTime())

	// Raw writes go through the same write flow control, so they must not taint read state either.
	store = probe(tikvrpc.NewRequest(tikvrpc.CmdRawPut, &kvrpcpb.RawPutRequest{}, kvrpcpb.Context{}), &errorpb.ServerIsBusy{})
	s.False(store.GetHealthStatus().IsSlow())
	s.Zero(store.EstimatedWaitTime())

	// A read-path rejection still marks the store as read-slow.
	store = probe(get, &errorpb.ServerIsBusy{})
	s.True(store.GetHealthStatus().IsSlow())

	// Raw reads go through the read pool as well, so they must keep updating read state.
	store = probe(tikvrpc.NewRequest(tikvrpc.CmdRawGet, &kvrpcpb.RawGetRequest{}, kvrpcpb.Context{}), &errorpb.ServerIsBusy{})
	s.True(store.GetHealthStatus().IsSlow())

	// BufferBatchGet is served by the read pool too.
	store = probe(tikvrpc.NewRequest(tikvrpc.CmdBufferBatchGet, &kvrpcpb.BufferBatchGetRequest{}, kvrpcpb.Context{}), &errorpb.ServerIsBusy{})
	s.True(store.GetHealthStatus().IsSlow())

	// ScanLock and RawChecksum are served by the read pool directly (without the
	// busy check), so a read-side ServerIsBusy from them must be honored too.
	store = probe(tikvrpc.NewRequest(tikvrpc.CmdScanLock, &kvrpcpb.ScanLockRequest{}, kvrpcpb.Context{}), &errorpb.ServerIsBusy{})
	s.True(store.GetHealthStatus().IsSlow())
	store = probe(tikvrpc.NewRequest(tikvrpc.CmdRawChecksum, &kvrpcpb.RawChecksumRequest{}, kvrpcpb.Context{}), &errorpb.ServerIsBusy{})
	s.True(store.GetHealthStatus().IsSlow())

	// An estimated wait carried by a write rejection must not pollute read load stats.
	store = probe(prewrite, &errorpb.ServerIsBusy{EstimatedWaitMs: 500})
	s.Zero(store.EstimatedWaitTime())
	store = probe(tikvrpc.NewRequest(tikvrpc.CmdRawPut, &kvrpcpb.RawPutRequest{}, kvrpcpb.Context{}), &errorpb.ServerIsBusy{EstimatedWaitMs: 500})
	s.Zero(store.EstimatedWaitTime())

	// The same wait carried by a read is recorded as before.
	store = probe(get, &errorpb.ServerIsBusy{EstimatedWaitMs: 500})
	s.NotZero(store.EstimatedWaitTime())
}

func (s *testRegionRequestToThreeStoresSuite) TestReplicaReadWithFlashbackInProgress() {
	if config.NextGen {
		s.T().Skip("NextGen does not support replica read")
	}
	regionLoc, err := s.cache.LocateRegionByID(s.bo, s.regionID)
	s.Nil(err)
	s.NotNil(regionLoc)

	s.regionRequestSender.client = &fnClient{fn: func(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (response *tikvrpc.Response, err error) {
		// Return serverIsBusy when accesses the leader with busy threshold.
		if addr == s.cluster.GetStore(s.storeIDs[0]).Address {
			if req.BusyThresholdMs > 0 {
				return &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{RegionError: &errorpb.Error{
					ServerIsBusy: &errorpb.ServerIsBusy{EstimatedWaitMs: 500},
				}}}, nil
			} else {
				return &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{Value: []byte("value")}}, nil
			}
		}
		return &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{RegionError: &errorpb.Error{
			FlashbackInProgress: &errorpb.FlashbackInProgress{
				RegionId: regionLoc.Region.GetID(),
			},
		}}}, nil
	}}

	reqs := []*tikvrpc.Request{
		tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{Key: []byte("key")}, kvrpcpb.Context{
			BusyThresholdMs: 50,
		}),
		tikvrpc.NewReplicaReadRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{Key: []byte("key")}, kv.ReplicaReadFollower, nil),
	}

	for _, req := range reqs {
		bo := retry.NewBackoffer(context.Background(), -1)
		s.Nil(err)
		resp, retry, err := s.regionRequestSender.SendReq(bo, req, regionLoc.Region, time.Second)
		s.Nil(err)
		s.GreaterOrEqual(retry, 1)
		s.Equal(resp.Resp.(*kvrpcpb.GetResponse).Value, []byte("value"))
	}
}

func (s *testRegionRequestToThreeStoresSuite) TestAccessFollowerAfter1TiKVDown() {
	if config.NextGen {
		s.T().Skip("NextGen does not support replica read")
	}
	var leaderAddr string
	s.regionRequestSender.client = &fnClient{fn: func(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (response *tikvrpc.Response, err error) {
		// Returns error when accesses non-leader.
		if leaderAddr != addr {
			return nil, context.DeadlineExceeded
		}
		return &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{
			Value: []byte("value"),
		}}, nil
	}}

	req := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{
		Key: []byte("key"),
	})
	req.ReplicaReadType = kv.ReplicaReadMixed

	loc, err := s.cache.LocateKey(s.bo, []byte("key"))
	s.Nil(err)
	region := s.cache.GetCachedRegionWithRLock(loc.Region)
	s.NotNil(region)
	regionStore := region.getStore()
	leaderAddr = regionStore.stores[regionStore.workTiKVIdx].GetAddr()
	s.NotEqual(leaderAddr, "")
	for i := 0; i < 30; i++ {
		bo := retry.NewBackofferWithVars(context.Background(), 100, nil)
		resp, _, _, err := s.regionRequestSender.SendReqCtx(bo, req, loc.Region, client.ReadTimeoutShort, tikvrpc.TiKV)
		s.Nil(err)
		s.NotNil(resp)

		// Since send req to follower will receive error, then all follower will be marked as unreachable and epoch stale.
		allFollowerStoreEpochStale := true
		for i, store := range regionStore.stores {
			if i == int(regionStore.workTiKVIdx) {
				continue
			}
			if store.epoch == regionStore.storeEpochs[i] {
				allFollowerStoreEpochStale = false
				break
			} else {
				s.Equal(store.getLivenessState(), unreachable)
			}
		}
		if allFollowerStoreEpochStale {
			break
		}
	}

	// mock for GC leader reload all regions.
	bo := retry.NewBackofferWithVars(context.Background(), 10, nil)
	_, err = s.cache.BatchLoadRegionsWithKeyRange(bo, []byte(""), nil, 1)
	s.Nil(err)

	loc, err = s.cache.LocateKey(s.bo, []byte("key"))
	s.Nil(err)
	region = s.cache.GetCachedRegionWithRLock(loc.Region)
	s.NotNil(region)
	regionStore = region.getStore()
	for i, store := range regionStore.stores {
		if i == int(regionStore.workTiKVIdx) {
			continue
		}
		// After reload region, the region epoch will be updated, but the store liveness state is still unreachable.
		s.Equal(store.epoch, regionStore.storeEpochs[i])
		s.Equal(store.getLivenessState(), unreachable)
	}

	for i := 0; i < 100; i++ {
		bo := retry.NewBackofferWithVars(context.Background(), 1, nil)
		resp, _, retryTimes, err := s.regionRequestSender.SendReqCtx(bo, req, loc.Region, client.ReadTimeoutShort, tikvrpc.TiKV)
		s.Nil(err)
		s.NotNil(resp)
		// since all follower'store is unreachable, the request will be sent to leader, the backoff times should be 0.
		s.Equal(0, bo.GetTotalBackoffTimes())
		s.Equal(0, retryTimes)
	}
}

func (s *testRegionRequestToThreeStoresSuite) TestSendReqFirstTimeout() {
	if config.NextGen {
		s.T().Skip("NextGen does not support replica-read or stale-read feature")
	}
	leaderAddr := ""
	reqTargetAddrs := make(map[string]struct{})
	s.regionRequestSender.Stats = NewRegionRequestRuntimeStats()
	bo := retry.NewBackoffer(context.Background(), 10000)
	mockRPCClient := &fnClient{fn: func(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
		reqTargetAddrs[addr] = struct{}{}
		if req.MaxExecutionDurationMs < 10 {
			return nil, context.DeadlineExceeded
		}
		if addr != leaderAddr && !req.ReplicaRead && !req.StaleRead {
			return &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{RegionError: &errorpb.Error{NotLeader: &errorpb.NotLeader{}}}}, nil
		}
		return &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{Value: []byte("value")}}, nil
	}}
	getLocFn := func() *KeyLocation {
		loc, err := s.regionRequestSender.regionCache.LocateKey(bo, []byte("a"))
		s.Nil(err)
		region := s.regionRequestSender.regionCache.GetCachedRegionWithRLock(loc.Region)
		leaderStore, _, _, _ := region.WorkStorePeer(region.getStore())
		leaderAddr, err = s.regionRequestSender.regionCache.getStoreAddr(s.bo, region, leaderStore)
		s.Nil(err)
		return loc
	}
	resetStats := func() {
		reqTargetAddrs = make(map[string]struct{})
		s.regionRequestSender = NewRegionRequestSender(s.cache, mockRPCClient, oracle.NoopReadTSValidator{})
		s.regionRequestSender.Stats = NewRegionRequestRuntimeStats()
	}

	//Test different read type.
	staleReadTypes := []bool{false, true}
	replicaReadTypes := []kv.ReplicaReadType{kv.ReplicaReadLeader, kv.ReplicaReadFollower, kv.ReplicaReadMixed}
	for _, staleRead := range staleReadTypes {
		for _, tp := range replicaReadTypes {
			log.Info("TestSendReqFirstTimeout", zap.Bool("stale-read", staleRead), zap.String("replica-read-type", tp.String()))
			resetStats()
			req := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{Key: []byte("a")}, kvrpcpb.Context{})
			if staleRead {
				req.EnableStaleWithMixedReplicaRead()
			} else {
				req.ReplicaRead = tp.IsFollowerRead()
				req.ReplicaReadType = tp
			}
			loc := getLocFn()
			resp, _, _, err := s.regionRequestSender.SendReqCtx(bo, req, loc.Region, time.Millisecond, tikvrpc.TiKV)
			s.Nil(err)
			regionErr, err := resp.GetRegionError()
			s.Nil(err)
			s.True(retry.IsFakeRegionError(regionErr))
			s.Equal(1, s.regionRequestSender.Stats.GetRPCStatsCount())
			s.Equal(uint32(3), s.regionRequestSender.Stats.GetCmdRPCCount(tikvrpc.CmdGet)) // 3 rpc
			s.Equal(3, len(reqTargetAddrs))                                                // each rpc to a different store.
			s.Equal(0, bo.GetTotalBackoffTimes())                                          // no backoff since fast retry.
			// warn: must rest MaxExecutionDurationMs before retry.
			resetStats()
			if staleRead {
				req.EnableStaleWithMixedReplicaRead()
			} else {
				req.ReplicaRead = tp.IsFollowerRead()
				req.ReplicaReadType = tp
			}
			req.MaxExecutionDurationMs = 0
			resp, _, _, err = s.regionRequestSender.SendReqCtx(bo, req, loc.Region, time.Second, tikvrpc.TiKV)
			s.Nil(err)
			regionErr, err = resp.GetRegionError()
			s.Nil(err)
			s.Nil(regionErr)
			s.Equal([]byte("value"), resp.Resp.(*kvrpcpb.GetResponse).Value)
			s.Equal(1, s.regionRequestSender.Stats.GetRPCStatsCount())
			s.Equal(uint32(1), s.regionRequestSender.Stats.GetCmdRPCCount(tikvrpc.CmdGet)) // 1 rpc
			s.Equal(0, bo.GetTotalBackoffTimes())                                          // no backoff since fast retry.
		}
	}

	// Test for write request.
	reachable.injectConstantLiveness(s.cache.stores)
	resetStats()
	req := tikvrpc.NewRequest(tikvrpc.CmdPrewrite, &kvrpcpb.PrewriteRequest{}, kvrpcpb.Context{})
	req.ReplicaReadType = kv.ReplicaReadLeader
	loc := getLocFn()
	bo = retry.NewBackoffer(context.Background(), 1000)
	resp, _, _, err := s.regionRequestSender.SendReqCtx(bo, req, loc.Region, time.Millisecond, tikvrpc.TiKV)
	s.Nil(resp)
	s.Equal(context.DeadlineExceeded, err)
	backoffTimes := bo.GetBackoffTimes()
	s.True(backoffTimes["tikvRPC"] > 0) // write request timeout won't do fast retry, so backoff times should be more than 0.
}

func (s *testRegionRequestToThreeStoresSuite) TestReplicaReadFallbackToLeaderRegionError() {
	if config.NextGen {
		s.T().Skip("NextGen does not support replica-read or stale-read feature")
	}
	regionLoc, err := s.cache.LocateRegionByID(s.bo, s.regionID)
	s.Nil(err)
	s.NotNil(regionLoc)

	s.regionRequestSender.client = &fnClient{fn: func(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (response *tikvrpc.Response, err error) {
		select {
		case <-ctx.Done():
			return nil, errors.New("timeout")
		default:
		}
		// Return `mismatch peer id` when accesses the leader.
		if addr == s.cluster.GetStore(s.storeIDs[0]).Address {
			return &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{RegionError: &errorpb.Error{
				MismatchPeerId: &errorpb.MismatchPeerId{
					RequestPeerId: 1,
					StorePeerId:   2,
				},
			}}}, nil
		}
		return &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{RegionError: &errorpb.Error{
			DataIsNotReady: &errorpb.DataIsNotReady{},
		}}}, nil
	}}

	region, _ := s.cache.searchCachedRegionByID(regionLoc.Region.GetID())
	s.True(region.isValid())

	req := tikvrpc.NewReplicaReadRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{Key: []byte("key")}, kv.ReplicaReadLeader, nil)
	req.ReadReplicaScope = oracle.GlobalTxnScope
	req.TxnScope = oracle.GlobalTxnScope
	req.EnableStaleWithMixedReplicaRead()
	req.ReplicaReadType = kv.ReplicaReadFollower

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	bo := retry.NewBackoffer(ctx, -1)
	s.Nil(err)
	resp, _, _, err := s.regionRequestSender.SendReqCtx(bo, req, regionLoc.Region, time.Second, tikvrpc.TiKV)
	s.Nil(err)
	regionErr, err := resp.GetRegionError()
	s.Nil(err)
	s.Equal(regionErrorToLabel(regionErr), "mismatch_peer_id")
	// return non-epoch-not-match region error and the upper layer can auto retry.
	s.Nil(regionErr.GetEpochNotMatch())
	// after region error returned, the region should be invalidated.
	s.False(region.isValid())
}

func (s *testRegionRequestToThreeStoresSuite) TestLogging() {
	req := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{
		Key: []byte("key"),
	})
	region, err := s.cache.LocateRegionByID(s.bo, s.regionID)
	s.Nil(err)
	s.NotNil(region)

	oc := s.regionRequestSender.client
	defer func() {
		s.regionRequestSender.client = oc
	}()

	s.regionRequestSender.client = &fnClient{fn: func(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (response *tikvrpc.Response, err error) {
		response = &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{
			RegionError: &errorpb.Error{NotLeader: &errorpb.NotLeader{}},
		}}
		return response, nil
	}}

	bo := retry.NewBackofferWithVars(context.Background(), 5, nil)
	resp, _, err := s.regionRequestSender.SendReq(bo, req, region.Region, time.Second)
	s.Nil(err)
	s.NotNil(resp)
	regionErr, _ := resp.GetRegionError()
	s.NotNil(regionErr)
}

func (s *testRegionRequestToThreeStoresSuite) TestRetryRequestSource() {
	if config.NextGen {
		s.T().Skip("NextGen does not support replica-read or stale-read feature")
	}
	leaderStore, _ := s.loadAndGetLeaderStore()
	regionLoc, err := s.cache.LocateRegionByID(s.bo, s.regionID)
	s.Nil(err)
	req := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{
		Key: []byte("key"),
	})
	req.InputRequestSource = "test"

	setReadType := func(req *tikvrpc.Request, readType string) {
		req.StaleRead = false
		req.ReplicaRead = false
		switch readType {
		case "leader":
			return
		case "follower":
			req.ReplicaRead = true
			req.ReplicaReadType = kv.ReplicaReadFollower
		case "stale_follower", "stale_leader":
			req.EnableStaleWithMixedReplicaRead()
		default:
			panic("unreachable")
		}
	}

	setTargetReplica := func(selector *replicaSelector, readType string) {
		var leader bool
		switch readType {
		case "leader", "stale_leader":
			leader = true
		case "follower", "stale_follower":
			leader = false
		default:
			panic("unreachable")
		}
		for _, replica := range selector.replicas {
			if replica.store.storeID == leaderStore.storeID && leader {
				selector.target = replica
				return
			}
			if replica.store.storeID != leaderStore.storeID && !leader {
				selector.target = replica
				return
			}
		}
		panic("unreachable")
	}

	firstReadReplicas := []string{"leader", "follower", "stale_follower", "stale_leader"}
	retryReadReplicas := []string{"leader", "follower"}
	for _, firstReplica := range firstReadReplicas {
		for _, retryReplica := range retryReadReplicas {
			bo := retry.NewBackoffer(context.Background(), -1)
			req.IsRetryRequest = false
			setReadType(req, firstReplica)
			replicaSelector, err := newReplicaSelector(s.cache, regionLoc.Region, req)
			s.Nil(err)
			setTargetReplica(replicaSelector, firstReplica)
			rpcCtx, err := replicaSelector.buildRPCContext(bo, replicaSelector.target, replicaSelector.proxy)
			s.Nil(err)
			s.NotNil(rpcCtx)
			patchRequestSource(req, replicaSelector.replicaType())
			s.Equal(firstReplica+"_test", req.RequestSource)

			// retry
			setReadType(req, retryReplica)
			replicaSelector, err = newReplicaSelector(s.cache, regionLoc.Region, req)
			s.Nil(err)
			setTargetReplica(replicaSelector, retryReplica)
			rpcCtx, err = replicaSelector.buildRPCContext(bo, replicaSelector.target, replicaSelector.proxy)
			s.Nil(err)
			s.NotNil(rpcCtx)
			req.IsRetryRequest = true
			patchRequestSource(req, replicaSelector.replicaType())
			s.Equal("retry_"+firstReplica+"_"+retryReplica+"_test", req.RequestSource)
		}
	}
}

func (s *testRegionRequestToThreeStoresSuite) TestStaleReadTryFollowerAfterTimeout() {
	if config.NextGen {
		s.T().Skip("NextGen does not support stale-read feature")
	}
	var (
		leaderAddr  string
		leaderLabel []*metapb.StoreLabel
	)
	bo := retry.NewBackoffer(context.Background(), 10000)
	mockRPCClient := &fnClient{fn: func(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
		if addr == leaderAddr {
			return nil, context.DeadlineExceeded
		}
		return &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{Value: []byte("value")}}, nil
	}}
	s.regionRequestSender = NewRegionRequestSender(s.cache, mockRPCClient, oracle.NoopReadTSValidator{})
	s.regionRequestSender.Stats = NewRegionRequestRuntimeStats()
	getLocFn := func() *KeyLocation {
		loc, err := s.regionRequestSender.regionCache.LocateKey(bo, []byte("a"))
		s.Nil(err)
		region := s.regionRequestSender.regionCache.GetCachedRegionWithRLock(loc.Region)
		leaderStore, _, _, _ := region.WorkStorePeer(region.getStore())
		leaderAddr, err = s.regionRequestSender.regionCache.getStoreAddr(s.bo, region, leaderStore)
		s.Nil(err)
		leaderLabel = []*metapb.StoreLabel{{Key: "id", Value: strconv.FormatUint(leaderStore.StoreID(), 10)}}
		return loc
	}
	req := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{Key: []byte("a")}, kvrpcpb.Context{})
	req.EnableStaleWithMixedReplicaRead()
	loc := getLocFn()
	var ops []StoreSelectorOption
	ops = append(ops, WithMatchLabels(leaderLabel))
	resp, _, _, err := s.regionRequestSender.SendReqCtx(bo, req, loc.Region, time.Second, tikvrpc.TiKV, ops...)
	s.Nil(err)
	regionErr, err := resp.GetRegionError()
	s.Nil(err)
	s.Nil(regionErr)
	s.Equal([]byte("value"), resp.Resp.(*kvrpcpb.GetResponse).Value)
	s.Equal(1, s.regionRequestSender.Stats.GetRPCStatsCount())
	s.Equal(uint32(2), s.regionRequestSender.Stats.GetCmdRPCCount(tikvrpc.CmdGet)) // 2 rpc
	s.Equal(0, bo.GetTotalBackoffTimes())                                          // no backoff since fast retry.
}

func (s *testRegionRequestToThreeStoresSuite) TestDoNotTryUnreachableLeader() {
	key := []byte("key")
	region, err := s.regionRequestSender.regionCache.findRegionByKey(s.bo, key, false)
	s.Nil(err)
	regionStore := region.getStore()
	leader, _, _, _ := region.WorkStorePeer(regionStore)
	follower, _, _, _ := region.FollowerStorePeer(regionStore, 0, &storeSelectorOp{})

	s.regionRequestSender.client = &fnClient{fn: func(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (response *tikvrpc.Response, err error) {
		return &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{
			Value: []byte(addr),
		}}, nil
	}}
	atomic.StoreUint32(&leader.livenessState, uint32(unreachable))

	req := tikvrpc.NewReplicaReadRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{Key: key}, kv.ReplicaReadLeader, nil)
	req.ReadReplicaScope = oracle.GlobalTxnScope
	req.TxnScope = oracle.GlobalTxnScope
	req.EnableStaleWithMixedReplicaRead()
	bo := retry.NewBackoffer(context.Background(), -1)
	resp, _, _, err := s.regionRequestSender.SendReqCtx(bo, req, region.VerID(), time.Second, tikvrpc.TiKV, WithMatchLabels(follower.GetLabels()))
	s.Nil(err)
	// `tryFollower` always try the local peer firstly
	s.Equal(follower.GetAddr(), string(resp.Resp.(*kvrpcpb.GetResponse).Value))
}

func (s *testRegionRequestToThreeStoresSuite) TestPreferLeader() {
	if config.NextGen {
		s.T().Skip("NextGen does not support replica read")
	}
	key := []byte("key")
	bo := retry.NewBackoffer(context.Background(), -1)

	// load region into cache
	loc, err := s.cache.LocateKey(bo, key)
	s.Require().NoError(err)

	region := s.cache.GetCachedRegionWithRLock(loc.Region)
	leader, _, _, _ := region.WorkStorePeer(region.getStore())

	// make request
	req := tikvrpc.NewReplicaReadRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{Key: key}, kv.ReplicaReadPreferLeader, nil)
	req.ReadReplicaScope = oracle.GlobalTxnScope
	req.TxnScope = oracle.GlobalTxnScope

	// setup mock client
	s.regionRequestSender.client = &fnClient{fn: func(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (response *tikvrpc.Response, err error) {
		val := "follower"
		if addr == leader.GetAddr() {
			val = "leader"
		}
		return &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{Value: []byte(val)}}, nil
	}}

	// access leader when all peers are reachable
	resp, _, _, err := s.regionRequestSender.SendReqCtx(bo, req, loc.Region, time.Second, tikvrpc.TiKV)
	s.NoError(err)
	regionErr, err := resp.GetRegionError()
	s.NoError(err)
	s.Nil(regionErr)
	s.Equal("leader", string(resp.Resp.(*kvrpcpb.GetResponse).Value))

	// access follower when leader is unreachable
	atomic.StoreUint32(&leader.livenessState, uint32(unreachable))

	resp, _, _, err = s.regionRequestSender.SendReqCtx(bo, req, loc.Region, time.Second, tikvrpc.TiKV)
	s.NoError(err)
	regionErr, err = resp.GetRegionError()
	s.NoError(err)
	s.Nil(regionErr)
	s.Equal("follower", string(resp.Resp.(*kvrpcpb.GetResponse).Value))

	// access the rest follower when leader and one follower are unreachable
	follower, _, _, _ := region.FollowerStorePeer(region.getStore(), 0, &storeSelectorOp{})
	atomic.StoreUint32(&follower.livenessState, uint32(unreachable))

	resp, _, _, err = s.regionRequestSender.SendReqCtx(bo, req, loc.Region, time.Second, tikvrpc.TiKV)
	s.NoError(err)
	regionErr, err = resp.GetRegionError()
	s.NoError(err)
	s.Nil(regionErr)
	s.Equal("follower", string(resp.Resp.(*kvrpcpb.GetResponse).Value))

	// return fake error when all peers are unreachable
	follower, _, _, _ = region.FollowerStorePeer(region.getStore(), 1, &storeSelectorOp{})
	atomic.StoreUint32(&follower.livenessState, uint32(unreachable))

	resp, _, _, err = s.regionRequestSender.SendReqCtx(bo, req, loc.Region, time.Second, tikvrpc.TiKV)
	s.NoError(err)
	regionErr, err = resp.GetRegionError()
	s.NoError(err)
	s.True(retry.IsFakeRegionError(regionErr))
}

func (s *testRegionRequestToThreeStoresSuite) TestLeaderStuck() {
	key := []byte("key")
	value := []byte("value1")

	s.NoError(failpoint.Enable("tikvclient/injectLiveness", `return("reachable")`))
	defer func() {
		s.NoError(failpoint.Disable("tikvclient/injectLiveness"))
	}()

	region, err := s.regionRequestSender.regionCache.findRegionByKey(s.bo, key, false)
	s.Nil(err)
	regionStore := region.getStore()
	oldLeader, oldLeaderPeer, _, _ := region.WorkStorePeer(regionStore)
	// The follower will become the new leader later
	follower, followerPeer, _, _ := region.FollowerStorePeer(regionStore, 0, &storeSelectorOp{})

	currLeader := struct {
		sync.Mutex
		addr string
		peer *metapb.Peer
	}{
		addr: oldLeader.GetAddr(),
		peer: oldLeaderPeer,
	}

	requestHandled := false

	s.regionRequestSender.client = &fnClient{
		fn: func(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
			if addr == oldLeader.GetAddr() {
				time.Sleep(timeout)
				return nil, context.DeadlineExceeded
			}

			currLeader.Lock()
			leaderAddr := currLeader.addr
			leaderPeer := currLeader.peer
			currLeader.Unlock()

			if addr != leaderAddr {
				return &tikvrpc.Response{Resp: &kvrpcpb.PrewriteResponse{RegionError: &errorpb.Error{NotLeader: &errorpb.NotLeader{
					RegionId: region.GetID(),
					Leader:   leaderPeer,
				}}}}, nil
			}

			requestHandled = true
			return &tikvrpc.Response{Resp: &kvrpcpb.PrewriteResponse{}}, nil
		},
	}

	// Simulate the attempted time is nearly reached so that the test won't take too much time to run.
	// But the `replicaSelector` of the request sender is not initialized yet before sending any request.
	// So try to control it by using a failpoint.
	s.NoError(failpoint.Enable("tikvclient/newReplicaSelectorInitialAttemptedTime", fmt.Sprintf(`return("%s")`, (maxReplicaAttemptTime-time.Second).String())))
	defer func() {
		s.NoError(failpoint.Disable("tikvclient/newReplicaSelectorInitialAttemptedTime"))
	}()

	resCh := make(chan struct {
		resp *tikvrpc.Response
		err  error
	})
	startTime := time.Now()
	go func() {
		bo := retry.NewBackoffer(context.Background(), -1)
		req := tikvrpc.NewRequest(tikvrpc.CmdPrewrite, &kvrpcpb.PrewriteRequest{
			Mutations: []*kvrpcpb.Mutation{{
				Op:    kvrpcpb.Op_Put,
				Key:   key,
				Value: value,
			}},
			StartVersion: 100,
		})
		resp, _, _, err := s.regionRequestSender.SendReqCtx(bo, req, region.VerID(), time.Second*2, tikvrpc.TiKV)
		resCh <- struct {
			resp *tikvrpc.Response
			err  error
		}{resp: resp, err: err}
	}()

	select {
	case res := <-resCh:
		s.Fail("request finished too early", fmt.Sprintf("resp: %s, error: %+q", res.resp, res.err))
	case <-time.After(time.Millisecond * 200):
	}

	s.cluster.ChangeLeader(region.GetID(), followerPeer.GetId())
	currLeader.Lock()
	currLeader.addr = follower.GetAddr()
	currLeader.peer = followerPeer
	currLeader.Unlock()

	res := <-resCh
	elapsed := time.Since(startTime)

	s.NoError(res.err)
	s.Nil(res.resp.GetRegionError())
	s.IsType(&kvrpcpb.PrewriteResponse{}, res.resp.Resp)
	s.Less(elapsed, time.Millisecond*2500)
	s.True(requestHandled)
}

func (s *testRegionRequestToThreeStoresSuite) TestTiKVRecoveredFromDown() {
	if config.NextGen {
		s.T().Skip("NextGen does not support replica read")
	}
	s.onClosed = func() { SetRegionCacheTTLWithJitter(600, 60) }
	SetRegionCacheTTLWithJitter(2, 0)

	bo := retry.NewBackoffer(context.Background(), -1)
	key := []byte("key")

	req := tikvrpc.NewReplicaReadRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{Key: key}, kv.ReplicaReadMixed, nil)
	req.ReadReplicaScope = oracle.GlobalTxnScope
	req.TxnScope = oracle.GlobalTxnScope

	downStore := s.cluster.GetStore(s.storeIDs[2])
	s.cluster.MarkPeerDown(s.peerIDs[2])
	s.regionRequestSender.client = &fnClient{fn: func(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
		s.Require().NotEqual(addr, downStore.Address)
		return &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{Value: []byte(addr)}}, nil
	}}
	for i := 0; i < 15; i++ {
		time.Sleep(200 * time.Millisecond)
		loc, err := s.cache.LocateKey(bo, key)
		s.Require().Nil(err)
		resp, rpcCtx, _, err := s.regionRequestSender.SendReqCtx(bo, req, loc.Region, time.Second, tikvrpc.TiKV, WithMatchLabels(downStore.Labels))
		s.Require().Nil(err)
		s.Require().Equal(rpcCtx.Addr, string(resp.Resp.(*kvrpcpb.GetResponse).Value), "should access other peers")
	}

	s.cluster.RemoveDownPeer(s.peerIDs[2])
	s.regionRequestSender.client = &fnClient{fn: func(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
		return &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{Value: []byte(addr)}}, nil
	}}
	for i := 0; i < 15; i++ {
		time.Sleep(200 * time.Millisecond)
		loc, err := s.cache.LocateKey(bo, key)
		s.Require().Nil(err)
		_, rpcCtx, _, err := s.regionRequestSender.SendReqCtx(bo, req, loc.Region, time.Second, tikvrpc.TiKV, WithMatchLabels(downStore.Labels))
		s.Require().Nil(err)
		if rpcCtx.Addr == downStore.Address {
			return
		}
	}
	s.Require().Fail("should access recovered peer after region reloading within RegionCacheTTL")
}

func (s *testRegionRequestToThreeStoresSuite) TestStaleReadMetrics() {
	if config.NextGen {
		s.T().Skip("NextGen does not support replica read")
	}
	readMetric := func(col prometheus.Collector) int {
		ch := make(chan prometheus.Metric, 1)
		col.Collect(ch)
		var m dto.Metric
		s.Nil((<-ch).Write(&m))
		return int(*m.Counter.Value + 0.000001) // round to int and avoid floating point precision issues
	}

	// set the "zone" label for all stores.
	for _, storeID := range s.storeIDs {
		s.cluster.UpdateStoreLabels(storeID, []*metapb.StoreLabel{
			{
				Key:   "zone",
				Value: fmt.Sprintf("zone%d", storeID),
			},
		})
	}

	// set the global config zone label to the first store's zone.
	localZone := fmt.Sprintf("zone%d", s.storeIDs[0])
	var oldZoneLabel string
	config.UpdateGlobal(func(cfg *config.Config) {
		oldZoneLabel = cfg.ZoneLabel
		cfg.ZoneLabel = localZone
	})
	defer func() {
		config.UpdateGlobal(func(cfg *config.Config) {
			cfg.ZoneLabel = oldZoneLabel
		})
	}()

	for _, staleReadHit := range []bool{false, true} {
		for _, asyncReq := range []bool{false, true} {
			caseName := fmt.Sprintf("async=%t, staleReadHit=%t", asyncReq, staleReadHit)
			// Delete all vectors and recreate them before each test case.
			metrics.TiKVStaleReadCounter.Reset()
			metrics.TiKVStaleReadReqCounter.Reset()
			metrics.TiKVStaleReadBytes.Reset()
			metrics.StaleReadHitCounter = metrics.TiKVStaleReadCounter.WithLabelValues("hit")
			metrics.StaleReadMissCounter = metrics.TiKVStaleReadCounter.WithLabelValues("miss")
			metrics.StaleReadReqLocalCounter = metrics.TiKVStaleReadReqCounter.WithLabelValues("local")
			metrics.StaleReadReqCrossZoneCounter = metrics.TiKVStaleReadReqCounter.WithLabelValues("cross-zone")
			metrics.StaleReadLocalInBytes = metrics.TiKVStaleReadBytes.WithLabelValues("local", "in")
			metrics.StaleReadLocalOutBytes = metrics.TiKVStaleReadBytes.WithLabelValues("local", "out")
			metrics.StaleReadRemoteInBytes = metrics.TiKVStaleReadBytes.WithLabelValues("cross-zone", "in")
			metrics.StaleReadRemoteOutBytes = metrics.TiKVStaleReadBytes.WithLabelValues("cross-zone", "out")

			key := []byte("key")
			value := []byte("value")

			s.regionRequestSender.client = &fnClient{fn: func(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (resp *tikvrpc.Response, err error) {
				if req.StaleRead && !staleReadHit {
					return &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{RegionError: &errorpb.Error{
						DataIsNotReady: &errorpb.DataIsNotReady{},
					}}}, nil
				}
				return &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{Value: value}}, nil
			}}

			req := tikvrpc.NewReplicaReadRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{Key: key}, kv.ReplicaReadLeader, nil)
			req.ReadReplicaScope = oracle.GlobalTxnScope
			req.EnableStaleWithMixedReplicaRead()

			ctx := context.WithValue(context.Background(), util.ExecDetailsKey, &util.ExecDetails{})
			bo := retry.NewBackoffer(ctx, -1)
			loc, err := s.cache.LocateKey(bo, key)
			s.Require().Nil(err)
			var resp *tikvrpc.Response
			if asyncReq {
				complete := false
				rl := async.NewRunLoop()
				s.regionRequestSender.SendReqAsync(bo, req, loc.Region, time.Second, async.NewCallback(rl, func(innerResp *tikvrpc.ResponseExt, innerErr error) {
					resp, err = &innerResp.Response, innerErr
					complete = true
				}), WithMatchLabels(s.cluster.GetStore(s.storeIDs[0]).Labels))
				for !complete {
					_, err := rl.Exec(ctx)
					s.Nil(err)
				}
			} else {
				resp, _, _, err = s.regionRequestSender.SendReqCtx(bo, req, loc.Region, time.Second, tikvrpc.TiKV, WithMatchLabels(s.cluster.GetStore(s.storeIDs[0]).Labels))
			}
			s.Require().Nil(err)
			s.Equal(value, resp.Resp.(*kvrpcpb.GetResponse).Value)

			hits, misses := readMetric(metrics.StaleReadHitCounter), readMetric(metrics.StaleReadMissCounter)
			localReq, remoteReq := readMetric(metrics.StaleReadReqLocalCounter), readMetric(metrics.StaleReadReqCrossZoneCounter)
			localInBytes, localOutBytes := readMetric(metrics.StaleReadLocalInBytes), readMetric(metrics.StaleReadLocalOutBytes)
			remoteInBytes, remoteOutBytes := readMetric(metrics.StaleReadRemoteInBytes), readMetric(metrics.StaleReadRemoteOutBytes)
			if staleReadHit {
				// when stale read hitting
				// local metrics should be counted
				s.Equal(1, hits, caseName)
				s.Equal(1, localReq, caseName)
				s.Greater(localInBytes, 0, caseName)
				s.Greater(localOutBytes, 0, caseName)
				// remote metrics should be zero
				s.Zero(misses, caseName)
				s.Zero(remoteReq, caseName)
				s.Zero(remoteInBytes, caseName)
				s.Zero(remoteOutBytes, caseName)
			} else {
				// when stale read missing
				s.Zero(hits, caseName)
				// local replica is tried first, so local metrics will also be counted
				s.Greater(localReq, 0, caseName)
				s.Greater(localInBytes, 0, caseName)
				s.Greater(localOutBytes, 0, caseName)
				// remote metrics should be counted
				s.Equal(1, misses, caseName)
				s.Equal(1, remoteReq, caseName)
				s.Greater(remoteInBytes, 0, caseName)
				s.Greater(remoteInBytes, 0, caseName)
			}
		}
	}
}

func (s *testRegionRequestToThreeStoresSuite) TestNoisyTenantStaleRetryBacksOff() {
	const group = "uds_006"

	regionLoc, err := s.cache.LocateRegionByID(s.bo, s.regionID)
	s.Nil(err)
	region := s.cache.GetCachedRegionWithRLock(regionLoc.Region)
	s.NotNil(region)
	var leaderStore *Store
	var follower *replica
	for _, r := range buildTiKVReplicas(region) {
		if r.peer.Id == s.leaderPeer {
			leaderStore = r.store
		} else if follower == nil {
			follower = r
		}
	}
	s.NotNil(leaderStore)
	s.NotNil(follower)
	defer func() {
		leaderStore.noisyGroups.replace(nil, time.Now())
	}()
	leaderStore.recordHealthFeedback(&kvrpcpb.HealthFeedback{
		StoreId:     leaderStore.storeID,
		NoisyGroups: &kvrpcpb.NoisyGroups{Names: []string{group}},
	})

	newStale := func(g string) *tikvrpc.Request {
		req := tikvrpc.NewReplicaReadRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{}, kv.ReplicaReadMixed, nil)
		req.StaleRead = true
		req.ResourceControlContext = &kvrpcpb.ResourceControlContext{ResourceGroupName: g}
		return req
	}
	// Place the first attempt on a follower, as a stale read's normally is,
	// without depending on how the mixed strategy breaks ties.
	firstAttemptOnFollower := func(sel *replicaSelector) {
		sel.attempts = 1
		for _, r := range sel.replicas {
			if r.peer.Id == follower.peer.Id {
				sel.target = r
			}
		}
		s.NotNil(sel.target)
		sel.target.attempts++
	}

	// The first attempt is not steered: a stale read stays off the leader
	// while a follower can answer it, blame or no blame.
	req := newStale(group)
	sel, err := newReplicaSelector(s.cache, regionLoc.Region, req)
	s.Nil(err)
	bo := retry.NewBackoffer(context.Background(), -1)
	firstAttemptOnFollower(sel)
	s.True(req.StaleRead)

	// The follower missed. Upstream sends the retry to the leader at once; the
	// leader blames this group, so the retry waits first.
	sel.onDataIsNotReady()
	rpcCtx, err := sel.next(bo, req)
	s.Nil(err)
	s.NotNil(rpcCtx)
	s.Equal(rpcCtx.Peer.Id, s.leaderPeer)
	s.Greater(bo.GetTotalSleep(), 0)
	s.False(req.StaleRead, "the retry is a plain leader read, as upstream sends it")

	// A bystander's stale read retries without waiting.
	other := newStale("uds_007")
	otherSel, err := newReplicaSelector(s.cache, regionLoc.Region, other)
	s.Nil(err)
	bo = retry.NewBackoffer(context.Background(), -1)
	firstAttemptOnFollower(otherSel)
	otherSel.onDataIsNotReady()
	rpcCtx, err = otherSel.next(bo, other)
	s.Nil(err)
	s.Equal(rpcCtx.Peer.Id, s.leaderPeer)
	s.Zero(bo.GetTotalSleep())

	// A retry that a busy reply from the blaming store already pinned has paid
	// its backoff in that handler and is not charged twice.
	pinned := newStale(group)
	pinnedSel, err := newReplicaSelector(s.cache, regionLoc.Region, pinned)
	s.Nil(err)
	bo = retry.NewBackoffer(context.Background(), -1)
	rpcCtx, err = pinnedSel.next(bo, pinned)
	s.Nil(err)
	retryable, err := pinnedSel.onNoisyTenantServerIsBusy(bo, rpcCtx, pinned)
	s.Nil(err)
	s.True(retryable)
	slept := bo.GetTotalSleep()
	s.Greater(slept, 0)
	rpcCtx, err = pinnedSel.next(bo, pinned)
	s.Nil(err)
	s.NotNil(rpcCtx)
	s.Equal(rpcCtx.Peer.Id, s.leaderPeer)
	s.Equal(slept, bo.GetTotalSleep(), "no second backoff on the pinned retry")
}

func (s *testRegionRequestToThreeStoresSuite) TestFastLeaderPathAndLazySelectorMaterialization() {
	regionLoc, err := s.cache.LocateKey(s.bo, []byte("a"))
	s.Require().NoError(err)
	region := s.cache.GetCachedRegionWithRLock(regionLoc.Region)
	s.Require().NotNil(region)
	leaderStore, leaderPeer, _, _ := region.WorkStorePeer(region.getStore())
	leaderAddr, err := s.cache.getStoreAddr(s.bo, region, leaderStore)
	s.Require().NoError(err)

	var followerPeer *metapb.Peer
	var followerAddr string
	for _, peer := range region.GetMeta().Peers {
		if peer.Id != leaderPeer.Id {
			st, ok := s.cache.stores.get(peer.StoreId)
			s.Require().True(ok)
			followerPeer = peer
			followerAddr = st.GetAddr()
			break
		}
	}
	s.Require().NotNil(followerPeer)

	// Case 1: fast leader path bypasses replicaSelector on clean 1st-attempt leader read.
	var gotAddr string
	var gotReqSource string
	sender := NewRegionRequestSender(s.cache, &fnClient{fn: func(_ context.Context, addr string, req *tikvrpc.Request, _ time.Duration) (*tikvrpc.Response, error) {
		gotAddr = addr
		gotReqSource = req.RequestSource
		return &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{Value: []byte("ok")}}, nil
	}}, oracle.NoopReadTSValidator{})
	sender.Stats = &RegionRequestRuntimeStats{}
	req := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{Key: []byte("a")}, kvrpcpb.Context{})
	req.InputRequestSource = "external"
	bo := retry.NewBackoffer(context.Background(), 5000)
	resp, rpcCtx, retryTimes, err := sender.SendReqCtx(bo, req, regionLoc.Region, time.Second, tikvrpc.TiKV)
	s.Require().NoError(err)
	s.Require().Zero(retryTimes)
	s.Require().NotNil(resp)
	s.Require().Nil(sender.replicaSelector)
	s.Equal(leaderAddr, gotAddr)
	s.Equal(leaderPeer.Id, rpcCtx.Peer.Id)
	s.Equal("leader", req.ReadType)
	s.Equal("leader_external", gotReqSource)
	s.Equal(uint32(1), sender.Stats.GetCmdRPCCount(tikvrpc.CmdGet))

	// Case 2: NotLeader on attempt 1 lazily materializes replicaSelector and retries on hinted leader.
	attempts := 0
	var retryAddrs []string
	var retrySources []string
	sender2 := NewRegionRequestSender(s.cache, &fnClient{fn: func(_ context.Context, addr string, req *tikvrpc.Request, _ time.Duration) (*tikvrpc.Response, error) {
		attempts++
		retryAddrs = append(retryAddrs, addr)
		retrySources = append(retrySources, req.RequestSource)
		if attempts == 1 {
			return &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{
				RegionError: &errorpb.Error{NotLeader: &errorpb.NotLeader{Leader: followerPeer}},
			}}, nil
		}
		return &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{Value: []byte("ok2")}}, nil
	}}, oracle.NoopReadTSValidator{})
	req2 := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{Key: []byte("a")}, kvrpcpb.Context{})
	req2.InputRequestSource = "external"
	bo2 := retry.NewBackoffer(context.Background(), 5000)
	resp2, rpcCtx2, retryTimes2, err := sender2.SendReqCtx(bo2, req2, regionLoc.Region, time.Second, tikvrpc.TiKV)
	s.Require().NoError(err)
	s.Require().Equal(1, retryTimes2)
	s.Require().NotNil(resp2)
	s.Require().NotNil(sender2.replicaSelector)
	s.Equal([]string{leaderAddr, followerAddr}, retryAddrs)
	s.Equal([]string{"leader_external", "retry_leader_leader_external"}, retrySources)
	s.Equal(followerPeer.Id, rpcCtx2.Peer.Id)
	// Restore cached leader so other suite tests see initial topology.
	region.switchWorkLeaderToPeer(leaderPeer)

	// Case 3: send error on attempt 1 lazily materializes replicaSelector before onSendFail.
	attempts = 0
	sender3 := NewRegionRequestSender(s.cache, &fnClient{fn: func(_ context.Context, _ string, _ *tikvrpc.Request, _ time.Duration) (*tikvrpc.Response, error) {
		attempts++
		if attempts == 1 {
			return nil, errors.New("mock send err")
		}
		return &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{Value: []byte("ok3")}}, nil
	}}, oracle.NoopReadTSValidator{})
	req3 := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{Key: []byte("a")}, kvrpcpb.Context{})
	bo3 := retry.NewBackoffer(context.Background(), 5000)
	resp3, _, retryTimes3, err := sender3.SendReqCtx(bo3, req3, regionLoc.Region, time.Second, tikvrpc.TiKV)
	s.Require().NoError(err)
	s.Require().Equal(1, retryTimes3)
	s.Require().NotNil(resp3)
	s.Require().NotNil(sender3.replicaSelector)
}
