// Copyright 2026 TiKV Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

package locate

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/config/retry"
	"github.com/tikv/client-go/v2/internal/apicodec"
	"github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/oracle"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/pd/client/clients/router"
)

func BenchmarkWorkStoreRangeStatus(b *testing.B) {
	for _, count := range []int{100, 10000, 100000} {
		b.Run(fmt.Sprintf("regions=%d", count), func(b *testing.B) {
			c := &RegionCache{}
			c.mu.sorted = NewSortedRegions(btreeDegree)
			ttl := time.Now().Unix() + 3600
			rs := &regionStore{stores: []*Store{{storeID: 2}}}
			rs.accessIndex[tiKVOnly] = []int{0}
			for i := 0; i < count; i++ {
				r := &Region{meta: &metapb.Region{
					Id:       uint64(i + 1),
					StartKey: []byte(fmt.Sprintf("%08d", i)),
					EndKey:   []byte(fmt.Sprintf("%08d", i+1)),
					Peers:    []*metapb.Peer{{Id: uint64(i + 1), StoreId: 2}},
				}, ttl: ttl}
				r.setStore(rs)
				c.mu.sorted.ReplaceOrInsert(r)
			}
			start := []byte(fmt.Sprintf("%08d", count/2))
			end := []byte(fmt.Sprintf("%08d", count/2+1))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if !c.IsWorkStoreRangeResolved(start, end, 1) {
					b.Fatal("range unresolved")
				}
			}
		})
	}
}

func BenchmarkCountWorkStoreMatches(b *testing.B) {
	b.ReportAllocs()
	c := &RegionCache{}
	c.mu.regions = make(map[RegionVerID]*Region, 10000)
	now := time.Now().Unix() + 3600
	for i := 0; i < 10000; i++ {
		st := &Store{storeID: 1, addr: "127.0.0.1:20160"}
		rs := &regionStore{
			stores:      []*Store{st},
			storeEpochs: []uint32{1},
			workTiKVIdx: 0,
		}
		rs.accessIndex[tiKVOnly] = []int{0}
		r := &Region{
			meta: &metapb.Region{
				Id:          uint64(i + 1),
				StartKey:    []byte{byte(i >> 8), byte(i)},
				RegionEpoch: &metapb.RegionEpoch{ConfVer: 1, Version: 1},
				Peers:       []*metapb.Peer{{Id: uint64(i + 1), StoreId: 1}},
			},
			ttl: now,
		}
		r.setStore(rs)
		c.mu.regions[r.VerID()] = r
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if n := c.CountWorkStoreMatches(1); n != 10000 {
			b.Fatalf("count=%d", n)
		}
	}
}

func TestClassifyWorkStoreNilStoreIsGone(t *testing.T) {
	c := &RegionCache{}
	c.mu.regions = make(map[RegionVerID]*Region)
	r := &Region{
		meta: &metapb.Region{
			Id:          1,
			RegionEpoch: &metapb.RegionEpoch{ConfVer: 1, Version: 1},
			Peers:       []*metapb.Peer{{Id: 1, StoreId: 1}},
		},
		ttl: time.Now().Unix() + 3600,
	}
	c.mu.regions[r.VerID()] = r
	require.Equal(t, WorkStoreGone, c.ClassifyWorkStore(r.VerID(), 1))
	require.NotPanics(t, func() { _ = r.GetLeaderStoreID() })
}

func newTestRegionCache(regions ...*Region) *RegionCache {
	cache := &RegionCache{}
	cache.mu = *newRegionIndexMu(regions)
	return cache
}

func TestTiFlashOnlyCachedRegionTiKVRouting(t *testing.T) {
	newCache := func(t *testing.T) (*RegionCache, *Region) {
		t.Helper()
		r := &Region{
			meta: &metapb.Region{
				Id:    1,
				Peers: []*metapb.Peer{{Id: 1, StoreId: 1, Role: metapb.PeerRole_Learner}},
			},
			ttl: time.Now().Add(time.Hour).Unix(),
		}
		rs := &regionStore{
			stores:       []*Store{newStore(1, "tiflash", "", "", tikvrpc.TiFlash, resolved, nil)},
			storeEpochs:  []uint32{0},
			proxyTiKVIdx: -1,
		}
		rs.accessIndex[tiFlashOnly] = []int{0}
		r.setStore(rs)
		cache := newTestRegionCache(r)
		cache.codec = apicodec.NewCodecV1(apicodec.ModeTxn)
		require.True(t, r.isValid())
		return cache, r
	}

	t.Run("leader IDs", func(t *testing.T) {
		_, r := newCache(t)
		require.Zero(t, r.GetLeaderPeerID())
		require.Zero(t, r.GetLeaderStoreID())
		require.True(t, r.isValid())
	})

	for _, tt := range []struct {
		name string
		mode kv.ReplicaReadType
	}{
		{"Leader", kv.ReplicaReadLeader},
		{"Follower", kv.ReplicaReadFollower},
		{"Mixed", kv.ReplicaReadMixed},
		{"PreferLeader", kv.ReplicaReadPreferLeader},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cache, r := newCache(t)
			rpcCtx, err := cache.GetTiKVRPCContext(retry.NewNoopBackoff(context.Background()), r.VerID(), tt.mode, 0)
			require.NoError(t, err)
			require.Nil(t, rpcCtx)
			require.False(t, r.isValid())
			require.Equal(t, StoreNotFound, r.invalidReason)
		})
	}

	t.Run("replica selector", func(t *testing.T) {
		cache, r := newCache(t)
		req := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{Key: []byte("key")})
		selector, err := newReplicaSelector(cache, r.VerID(), req)
		require.NoError(t, err)
		require.Nil(t, selector)
		require.False(t, r.isValid())
		require.Equal(t, StoreNotFound, r.invalidReason)
	})

	t.Run("request sender", func(t *testing.T) {
		cache, r := newCache(t)
		sender := NewRegionRequestSender(cache, nil, oracle.NoopReadTSValidator{})
		req := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{Key: []byte("key")})
		resp, rpcCtx, _, err := sender.SendReqCtx(retry.NewNoopBackoff(context.Background()), req, r.VerID(), time.Second, tikvrpc.TiKV)
		require.NoError(t, err)
		require.Nil(t, rpcCtx)
		require.NotNil(t, resp)
		regionErr, err := resp.GetRegionError()
		require.NoError(t, err)
		require.True(t, retry.IsFakeRegionError(regionErr))
		require.False(t, r.isValid())
		require.Equal(t, StoreNotFound, r.invalidReason)
	})

	t.Run("tiflash-only replacement of no-leader region", func(t *testing.T) {
		oldRegion := &Region{
			meta: &metapb.Region{
				Id:          1,
				StartKey:    []byte("a"),
				EndKey:      []byte("z"),
				RegionEpoch: &metapb.RegionEpoch{ConfVer: 1, Version: 1},
				Peers:       []*metapb.Peer{{Id: 1, StoreId: 1}},
			},
			ttl: time.Now().Add(time.Hour).Unix(),
		}
		oldRS := &regionStore{
			stores:      []*Store{newStore(1, "tikv", "", "", tikvrpc.TiKV, resolved, nil)},
			storeEpochs: []uint32{0},
		}
		oldRS.accessIndex[tiKVOnly] = []int{0}
		oldRegion.setStore(oldRS)
		oldRegion.invalidate(NoLeader)
		cache := newTestRegionCache(oldRegion)

		newRegion := &Region{
			meta: &metapb.Region{
				Id:          1,
				StartKey:    []byte("a"),
				EndKey:      []byte("z"),
				RegionEpoch: &metapb.RegionEpoch{ConfVer: 2, Version: 2},
				Peers:       []*metapb.Peer{{Id: 2, StoreId: 2, Role: metapb.PeerRole_Learner}},
			},
			ttl: time.Now().Add(time.Hour).Unix(),
		}
		newRS := &regionStore{
			stores:       []*Store{newStore(2, "tiflash", "", "", tikvrpc.TiFlash, resolved, nil)},
			storeEpochs:  []uint32{0},
			proxyTiKVIdx: -1,
		}
		newRS.accessIndex[tiFlashOnly] = []int{0}
		newRegion.setStore(newRS)

		cache.mu.Lock()
		inserted := cache.mu.insertRegionToCache(newRegion, true, false)
		cache.mu.Unlock()
		require.True(t, inserted)
		require.Zero(t, newRS.workTiKVIdx)
		require.NotPanics(t, func() { newRS.switchNextTiKVPeer(newRegion, 0) })
		require.Zero(t, newRS.workTiKVIdx)
	})
}

func TestOnSendFailAfterSameVersionRegionReplacement(t *testing.T) {
	failedPeer := &metapb.Peer{Id: 1, StoreId: 1, Role: metapb.PeerRole_Learner}
	otherFlashPeer := &metapb.Peer{Id: 2, StoreId: 2, Role: metapb.PeerRole_Learner}
	tikvPeer := &metapb.Peer{Id: 3, StoreId: 3}
	for _, tt := range []struct {
		name        string
		oldPeers    []*metapb.Peer
		newPeers    []*metapb.Peer
		oldDownPeer *metapb.Peer
		newDownPeer *metapb.Peer
		wantReload  bool
	}{
		{
			name:        "TiFlash replaced by TiKV",
			oldPeers:    []*metapb.Peer{failedPeer, tikvPeer},
			newPeers:    []*metapb.Peer{failedPeer, tikvPeer},
			oldDownPeer: tikvPeer,
			newDownPeer: failedPeer,
		},
		{
			name:       "TiFlash peers reordered",
			oldPeers:   []*metapb.Peer{failedPeer, otherFlashPeer},
			newPeers:   []*metapb.Peer{otherFlashPeer, failedPeer},
			wantReload: true,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			bo := retry.NewNoopBackoff(context.Background())
			cache := newTestRegionCache()
			cache.stores = &storeCacheImpl{}
			cache.stores.clear()
			failedStore := newStore(1, "tiflash1", "", "", tikvrpc.TiFlash, resolved, nil)
			otherFlashStore := newStore(2, "tiflash2", "", "", tikvrpc.TiFlash, resolved, nil)
			tikvStore := newStore(3, "tikv", "", "", tikvrpc.TiKV, resolved, nil)
			cache.stores.put(failedStore)
			cache.stores.put(otherFlashStore)
			cache.stores.put(tikvStore)
			insertRegion := func(peers []*metapb.Peer, downPeer *metapb.Peer) *Region {
				pdRegion := &router.Region{Meta: &metapb.Region{
					Id:          1,
					RegionEpoch: &metapb.RegionEpoch{ConfVer: 1, Version: 1},
					Peers:       append([]*metapb.Peer(nil), peers...),
				}}
				if downPeer != nil {
					pdRegion.DownPeers = []*metapb.Peer{downPeer}
				}
				r, err := newRegion(bo, cache, pdRegion)
				require.NoError(t, err)
				require.True(t, cache.insertRegionToCache(r, true, false))
				return r
			}

			oldRegion := insertRegion(tt.oldPeers, tt.oldDownPeer)
			ctx, detail, err := cache.GetTiFlashRPCContext(bo, oldRegion.VerID(), false, LabelFilterAllNode)
			require.NoError(t, err)
			require.Equal(t, TiFlashRPCContextAvailable, detail.Reason)
			require.NotNil(t, ctx)
			require.Same(t, failedStore, ctx.Store)
			require.Equal(t, tiFlashOnly, ctx.AccessMode)
			require.Zero(t, ctx.AccessIdx)

			current := insertRegion(tt.newPeers, tt.newDownPeer)
			require.Equal(t, ctx.Region, current.VerID())
			require.Len(t, current.meta.Peers, len(ctx.Meta.Peers))
			require.NotPanics(t, func() {
				cache.OnSendFail(bo, ctx, true, errors.New("send failed"))
			})
			require.Equal(t, tt.wantReload, current.checkSyncFlags(needReloadOnAccess))
			require.Zero(t, atomic.LoadUint32(&otherFlashStore.epoch))
			require.Zero(t, atomic.LoadUint32(&tikvStore.epoch))
			if tt.wantReload {
				require.Equal(t, uint32(1), atomic.LoadUint32(&failedStore.epoch))
				rs := current.getStore()
				_, nextStore := rs.accessStore(tiFlashOnly, AccessIndex(rs.workTiFlashIdx.Load()))
				require.Same(t, otherFlashStore, nextStore)
			} else {
				require.Zero(t, atomic.LoadUint32(&failedStore.epoch))
			}
		})
	}
}

func TestWorkStoreRangeStatus(t *testing.T) {
	type span struct {
		start, end string
		onStore    bool
		expired    bool
		tiFlash    bool
	}
	tests := []struct {
		name                string
		spans               []span
		start, end, covered string
		complete, resolved  bool
	}{
		{name: "empty cache", start: "b", end: "y", covered: "b"},
		{name: "start in hole", spans: []span{{start: "m", end: "z"}}, start: "b", end: "y", covered: "b"},
		{name: "merged region", spans: []span{{start: "a", end: "z"}}, start: "b", end: "y", covered: "z", complete: true, resolved: true},
		{name: "split regions", spans: []span{{start: "a", end: "m"}, {start: "m", end: "z"}}, start: "b", end: "y", covered: "z", complete: true, resolved: true},
		{name: "split sibling on store", spans: []span{{start: "a", end: "m"}, {start: "m", end: "z", onStore: true}}, start: "b", end: "y", covered: "z", complete: true},
		{name: "on store outside range", spans: []span{{start: "a", end: "m"}, {start: "m", end: "z", onStore: true}}, start: "b", end: "m", covered: "m", complete: true, resolved: true},
		{name: "interior hole", spans: []span{{start: "a", end: "m"}, {start: "n", end: "z"}}, start: "b", end: "y", covered: "m"},
		{name: "expired first", spans: []span{{start: "a", end: "m", expired: true}, {start: "m", end: "z"}}, start: "b", end: "y", covered: "b"},
		{name: "expired sibling", spans: []span{{start: "a", end: "m"}, {start: "m", end: "z", expired: true}}, start: "b", end: "y", covered: "m"},
		{name: "TiFlash-only first", spans: []span{{start: "a", end: "m", tiFlash: true}, {start: "m", end: "z"}}, start: "b", end: "y", covered: "b"},
		{name: "TiFlash-only sibling", spans: []span{{start: "a", end: "m"}, {start: "m", end: "s", tiFlash: true}, {start: "s", end: "z"}}, start: "b", end: "y", covered: "m"},
		{name: "missing tail", spans: []span{{start: "a", end: "m"}}, start: "b", covered: "m"},
		{name: "infinite tail", spans: []span{{start: "a", end: "m"}, {start: "m"}}, start: "b", complete: true, resolved: true},
		{name: "whole keyspace", spans: []span{{end: "m"}, {start: "m"}}, complete: true, resolved: true},
		{name: "empty finite range", spans: []span{{start: "a", end: "z"}}, start: "b", end: "b", covered: "b"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := &RegionCache{}
			c.mu.sorted = NewSortedRegions(btreeDegree)
			var regions []*Region
			for i, sp := range tt.spans {
				storeID := uint64(2)
				if sp.onStore {
					storeID = 1
				}
				ttl := time.Now().Unix() + 3600
				if sp.expired {
					ttl = time.Now().Unix() - 1
				}
				r := &Region{meta: &metapb.Region{
					Id: uint64(i + 1), StartKey: []byte(sp.start), EndKey: []byte(sp.end),
					Peers: []*metapb.Peer{{Id: uint64(i + 1), StoreId: storeID}},
				}, ttl: ttl}
				store := &Store{storeID: storeID}
				rs := &regionStore{stores: []*Store{store}}
				if sp.tiFlash {
					store.storeType = tikvrpc.TiFlash
					rs.accessIndex[tiFlashOnly] = []int{0}
				} else {
					rs.accessIndex[tiKVOnly] = []int{0}
				}
				r.setStore(rs)
				c.mu.sorted.ReplaceOrInsert(r)
				regions = append(regions, r)
			}
			ttls := make([]int64, len(regions))
			for i, r := range regions {
				ttls[i] = r.ttl
			}
			covered, complete, resolved := c.WorkStoreRangeStatus([]byte(tt.start), []byte(tt.end), 1)
			require.Equal(t, tt.covered, string(covered))
			require.Equal(t, tt.complete, complete)
			require.Equal(t, tt.resolved, resolved)
			require.Equal(t, tt.resolved, c.IsWorkStoreRangeResolved([]byte(tt.start), []byte(tt.end), 1))
			for i, r := range regions {
				require.Equal(t, ttls[i], r.ttl, "range checks must not renew TTL")
			}
			if len(covered) > 0 {
				covered[0] = '!'
				again, _, _ := c.WorkStoreRangeStatus([]byte(tt.start), []byte(tt.end), 1)
				require.Equal(t, tt.covered, string(again), "returned boundary must not alias cached keys")
			}
		})
	}
}

func TestClassifyWorkStoreConcurrentInvalidate(t *testing.T) {
	c := &RegionCache{}
	c.mu.regions = make(map[RegionVerID]*Region)
	st := &Store{storeID: 1, addr: "127.0.0.1:20160"}
	rs := &regionStore{
		stores:      []*Store{st},
		storeEpochs: []uint32{1},
		workTiKVIdx: 0,
	}
	rs.accessIndex[tiKVOnly] = []int{0}
	r := &Region{
		meta: &metapb.Region{
			Id:          1,
			RegionEpoch: &metapb.RegionEpoch{ConfVer: 1, Version: 1},
			Peers:       []*metapb.Peer{{Id: 1, StoreId: 1}},
		},
		ttl: time.Now().Unix() + 3600,
	}
	r.setStore(rs)
	c.mu.regions[r.VerID()] = r
	id := r.VerID()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 1000; i++ {
			_ = c.ClassifyWorkStore(id, 1)
			_ = r.GetLeaderStoreID()
		}
	}()
	for i := 0; i < 1000; i++ {
		r.setStore(nil)
		r.setStore(rs)
	}
	<-done
}

func TestStoreCacheSwitchWorkLeaderUpdatesGlobalEpoch(t *testing.T) {
	tests := []struct {
		name        string
		conditional bool
	}{
		{name: "switchWorkLeaderToPeer"},
		{name: "switchWorkLeaderToPeerIfOnStore", conditional: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			peers := []*metapb.Peer{
				{Id: 1, StoreId: 1},
				{Id: 2, StoreId: 2, Role: metapb.PeerRole_Learner},
				{Id: 3, StoreId: 3},
			}
			r := &Region{
				meta: &metapb.Region{Id: 1, Peers: peers},
				ttl:  time.Now().Unix() + 3600,
			}
			rs := &regionStore{
				stores: []*Store{
					newStore(1, "store1", "", "", tikvrpc.TiKV, resolved, nil),
					newStore(2, "store2", "", "", tikvrpc.TiFlash, resolved, nil),
					newStore(3, "store3", "", "", tikvrpc.TiKV, resolved, nil),
				},
				storeEpochs: []uint32{0, 0, 0},
			}
			rs.accessIndex[tiKVOnly] = []int{0, 2}
			rs.accessIndex[tiFlashOnly] = []int{1}
			r.setStore(rs)
			cache := newTestRegionCache(r)

			atomic.AddUint32(&rs.stores[1].epoch, 1)
			leaderEpoch := atomic.AddUint32(&rs.stores[2].epoch, 2)
			if tt.conditional {
				applied, moved := r.switchWorkLeaderToPeerIfOnStore(peers[2], 1)
				require.True(t, applied)
				require.False(t, moved)
			} else {
				require.True(t, r.switchWorkLeaderToPeer(peers[2]))
			}
			got := r.getStore()
			require.Equal(t, AccessIndex(1), got.workTiKVIdx)
			assert.Equal(t, []uint32{0, 0, leaderEpoch}, got.storeEpochs)

			req := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{Key: []byte("key")})
			selector, err := newReplicaSelector(cache, r.VerID(), req)
			require.NoError(t, err)
			require.NotNil(t, selector)
			rpcCtx, err := selector.next(retry.NewNoopBackoff(context.Background()), req)
			require.NoError(t, err)
			require.NotNil(t, rpcCtx)
			require.Equal(t, peers[2], rpcCtx.Peer)
		})
	}
}
