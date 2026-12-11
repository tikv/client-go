// Copyright 2022 TiKV Authors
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

package tikv

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"github.com/tikv/client-go/v2/config/retry"
	tikverr "github.com/tikv/client-go/v2/error"
	"github.com/tikv/client-go/v2/internal/mockstore/mocktikv"
	"github.com/tikv/client-go/v2/oracle"
	"github.com/tikv/client-go/v2/testutils"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/txnkv/transaction"
	"github.com/tikv/client-go/v2/txnkv/txnlock"
	"github.com/tikv/client-go/v2/util"
	"github.com/tikv/client-go/v2/util/intest"
	pdhttp "github.com/tikv/pd/client/http"
)

func TestKV(t *testing.T) {
	util.EnableFailpoints()
	suite.Run(t, new(testKVSuite))
}

func TestBeginWithContextCancellation(t *testing.T) {
	for _, name := range []string{"canceled", "expired", "cancel RPC", "deadline RPC", "cancel backoff"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				wantErr := context.Canceled
				switch name {
				case "canceled":
					cancel()
				case "expired":
					ctx, cancel = context.WithDeadline(ctx, time.Now().Add(-time.Second))
					defer cancel()
					wantErr = context.DeadlineExceeded
				case "deadline RPC":
					ctx, cancel = context.WithTimeout(ctx, time.Second)
					defer cancel()
					wantErr = context.DeadlineExceeded
				}

				calls := 0
				store := &KVStore{oracle: &beginContextOracle{getTimestamp: func(gotCtx context.Context, opt *oracle.Option) (uint64, error) {
					calls++
					require.Equal(t, "dc-1", opt.TxnScope)
					// Let a legacy Begin that ignores ctx finish so the assertions detect it.
					if gotCtx != ctx {
						return 42, nil
					}
					if name == "cancel RPC" || name == "deadline RPC" {
						<-gotCtx.Done()
						return 0, gotCtx.Err()
					}
					return 0, errors.New("temporary TSO failure")
				}}}
				result := make(chan error, 1)
				go func() {
					txn, err := store.BeginWithContext(ctx, WithTxnScope("dc-1"))
					if txn != nil {
						require.NoError(t, txn.Rollback())
					}
					result <- err
				}()
				synctest.Wait()
				if name == "cancel RPC" || name == "cancel backoff" {
					cancel()
				}
				require.ErrorIs(t, <-result, wantErr)
				if name == "canceled" || name == "expired" {
					require.Zero(t, calls)
				} else {
					require.Equal(t, 1, calls)
				}
			})
		})
	}
}

func TestBeginWithContextRetryBudget(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		for _, recoverTSO := range []bool{false, true} {
			t.Run(fmt.Sprintf("legacy=%t/recovery=%t", legacy, recoverTSO), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					start := time.Now()
					calls := 0
					store := &KVStore{oracle: &beginContextOracle{getTimestamp: func(gotCtx context.Context, opt *oracle.Option) (uint64, error) {
						calls++
						require.Equal(t, oracle.GlobalTxnScope, opt.TxnScope)
						if !legacy {
							require.Same(t, ctx, gotCtx)
						}
						if recoverTSO && time.Since(start) >= 20*time.Second {
							return 42, nil
						}
						return 0, errors.New("temporary TSO failure")
					}}}
					begin := store.Begin
					if !legacy {
						begin = func(opts ...TxnOption) (*transaction.KVTxn, error) {
							return store.BeginWithContext(ctx, opts...)
						}
					}
					txn, err := begin()
					if txn != nil {
						require.Equal(t, uint64(42), txn.StartTS())
						require.NoError(t, txn.Rollback())
					}
					require.Greater(t, calls, 1)
					if recoverTSO {
						require.NoError(t, err)
						require.GreaterOrEqual(t, time.Since(start), 20*time.Second)
						require.Less(t, time.Since(start), 30*time.Second)
					} else {
						var timeout *tikverr.ErrPDServerTimeout
						require.ErrorAs(t, err, &timeout)
						require.GreaterOrEqual(t, time.Since(start), 30*time.Second)
						require.Less(t, time.Since(start), 33*time.Second)
					}
				})
			})
		}
	}
}

func TestBeginWithContextStartTS(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	calls := 0
	store := &KVStore{oracle: &beginContextOracle{getTimestamp: func(context.Context, *oracle.Option) (uint64, error) {
		calls++
		return 0, errors.New("unexpected timestamp request")
	}}}
	txn, err := store.BeginWithContext(ctx, WithStartTS(42), WithTxnScope("dc-1"))
	require.NoError(t, err)
	require.Equal(t, uint64(42), txn.StartTS())
	require.Equal(t, "dc-1", txn.GetScope())
	require.Zero(t, calls)
	require.NoError(t, txn.Rollback())
}

type beginContextOracle struct {
	oracle.Oracle
	getTimestamp func(context.Context, *oracle.Option) (uint64, error)
}

func (o *beginContextOracle) GetTimestamp(ctx context.Context, opt *oracle.Option) (uint64, error) {
	return o.getTimestamp(ctx, opt)
}

type testKVSuite struct {
	suite.Suite
	store          *KVStore
	cluster        *mocktikv.Cluster
	tikvStoreID    uint64
	tiflashStoreID uint64

	mockGetMinResolvedTSByStoresIDs atomic.Pointer[func(ctx context.Context, ids []uint64) (uint64, map[uint64]uint64, error)]
}

func (s *testKVSuite) SetupTest() {
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	s.Require().Nil(err)
	s.setGetMinResolvedTSByStoresIDs(func(ctx context.Context, ids []uint64) (uint64, map[uint64]uint64, error) {
		return 0, nil, nil
	})
	store, err := NewTestTiKVStore(client, pdClient, nil, nil, 0, Option(func(store *KVStore) {
		store.pdHttpClient = &mockPDHTTPClient{
			Client:                          pdhttp.NewClientWithServiceDiscovery("test", nil),
			mockGetMinResolvedTSByStoresIDs: &s.mockGetMinResolvedTSByStoresIDs,
		}
	}))
	s.Require().Nil(err)

	s.store = store
	s.cluster = cluster

	storeIDs, _, _, _ := mocktikv.BootstrapWithMultiStores(s.cluster, 2)
	s.tikvStoreID = storeIDs[0]
	s.tiflashStoreID = storeIDs[1]

	var labels []*metapb.StoreLabel
	labels = append(cluster.GetStore(s.tikvStoreID).Labels,
		&metapb.StoreLabel{Key: DCLabelKey, Value: "z1"})
	s.cluster.UpdateStorePeerAddr(s.tikvStoreID, s.storeAddr(s.tikvStoreID), labels...)
	s.store.regionCache.SetRegionCacheStore(s.tikvStoreID, s.storeAddr(s.tikvStoreID), s.storeAddr(s.tikvStoreID), tikvrpc.TiKV, 1, labels)

	labels = append(cluster.GetStore(s.tiflashStoreID).Labels,
		&metapb.StoreLabel{Key: DCLabelKey, Value: "z2"},
		&metapb.StoreLabel{Key: "engine", Value: "tiflash"})
	s.cluster.UpdateStorePeerAddr(s.tiflashStoreID, s.storeAddr(s.tiflashStoreID), labels...)
	s.store.regionCache.SetRegionCacheStore(s.tiflashStoreID, s.storeAddr(s.tiflashStoreID), s.storeAddr(s.tiflashStoreID), tikvrpc.TiFlash, 1, labels)

}

func (s *testKVSuite) TearDownTest() {
	s.Require().Nil(s.store.Close())
}

func (s *testKVSuite) storeAddr(id uint64) string {
	return fmt.Sprintf("store%d", id)
}

func (s *testKVSuite) setGetMinResolvedTSByStoresIDs(f func(ctx context.Context, ids []uint64) (uint64, map[uint64]uint64, error)) {
	s.mockGetMinResolvedTSByStoresIDs.Store(&f)
}

type storeSafeTsMockClient struct {
	Client
	requestCount int32
	testSuite    *testKVSuite

	tikvSafeTs    uint64
	tiflashSafeTs uint64
}

type splitRegionKeyErrorMockClient struct {
	Client
	responses []*tikvrpc.Response
	calls     atomic.Int32
}

func (c *splitRegionKeyErrorMockClient) SendRequest(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
	if req.Type == tikvrpc.CmdSplitRegion {
		call := int(c.calls.Add(1)) - 1
		if call < len(c.responses) {
			return c.responses[call], nil
		}
	}
	return c.Client.SendRequest(ctx, addr, req, timeout)
}

func newStoreSafeTsMockClient(s *testKVSuite) *storeSafeTsMockClient {
	return &storeSafeTsMockClient{
		Client:        s.store.GetTiKVClient(),
		testSuite:     s,
		tikvSafeTs:    100,
		tiflashSafeTs: 80,
	}
}

func (s *testKVSuite) TestSplitRegionsPreservesLegacyKeyErrorBehavior() {
	// Given
	client := &splitRegionKeyErrorMockClient{
		Client: s.store.GetTiKVClient(),
		responses: []*tikvrpc.Response{{Resp: &kvrpcpb.SplitRegionResponse{
			Errors: []*kvrpcpb.KeyError{{Locked: &kvrpcpb.LockInfo{
				Key: []byte("k"), LockVersion: 1, LockTtl: 1,
			}}},
		}}},
	}
	s.store.SetTiKVClient(client)
	resolver := txnlock.LockResolverProbe{LockResolver: s.store.GetLockResolver()}
	resolver.SetMeetLockCallback(func([]*txnlock.Lock) {
		panic("generic split must not resolve locks")
	})

	// When
	var regionIDs []uint64
	var err error
	require.NotPanics(s.T(), func() {
		regionIDs, err = s.store.SplitRegions(context.Background(), [][]byte{[]byte("k")}, false, nil)
	})

	// Then
	s.Require().NoError(err)
	s.Require().Empty(regionIDs)
	s.Require().Equal(int32(1), client.calls.Load())
}

func (s *testKVSuite) TestSplitTxnFileRegionsResolvesLockAndRetries() {
	// Given
	client := &splitRegionKeyErrorMockClient{
		Client: s.store.GetTiKVClient(),
		responses: []*tikvrpc.Response{{Resp: &kvrpcpb.SplitRegionResponse{
			Errors: []*kvrpcpb.KeyError{{Locked: &kvrpcpb.LockInfo{
				Key: []byte("k"), PrimaryLock: []byte("k"), LockVersion: 1,
			}}},
		}}},
	}
	s.store.SetTiKVClient(client)
	var observed atomic.Int32
	resolver := txnlock.LockResolverProbe{LockResolver: s.store.GetLockResolver()}
	resolver.SetMeetLockCallback(func([]*txnlock.Lock) {
		observed.Add(1)
	})

	// When
	err := s.store.SplitTxnFileRegions(context.Background(), [][]byte{[]byte("k")})

	// Then
	s.Require().NoError(err)
	s.Require().GreaterOrEqual(observed.Load(), int32(1))
	s.Require().GreaterOrEqual(client.calls.Load(), int32(2))
}

func (s *testKVSuite) TestSplitTxnFileRegionsSplitsWithoutScattering() {
	// Given
	require.NoError(s.T(), failpoint.Enable("tikvclient/mockScatterRegionTimeout", `return(true)`))
	s.T().Cleanup(func() {
		require.NoError(s.T(), failpoint.Disable("tikvclient/mockScatterRegionTimeout"))
	})
	splitKey := []byte("txn-file-split")

	// When
	err := s.store.SplitTxnFileRegions(context.Background(), [][]byte{splitKey})

	// Then
	s.Require().NoError(err)
}

func (c *storeSafeTsMockClient) SendRequest(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
	if req.Type != tikvrpc.CmdStoreSafeTS {
		return c.Client.SendRequest(ctx, addr, req, timeout)
	}
	atomic.AddInt32(&c.requestCount, 1)
	resp := &tikvrpc.Response{}
	if addr == c.testSuite.storeAddr(c.testSuite.tiflashStoreID) {
		resp.Resp = &kvrpcpb.StoreSafeTSResponse{SafeTs: c.tiflashSafeTs}
	} else {
		resp.Resp = &kvrpcpb.StoreSafeTSResponse{SafeTs: c.tikvSafeTs}
	}
	return resp, nil
}

func (c *storeSafeTsMockClient) Close() error {
	return c.Client.Close()
}

func (c *storeSafeTsMockClient) CloseAddr(addr string) error {
	return c.Client.CloseAddr(addr)
}

type mockPDHTTPClient struct {
	pdhttp.Client
	mockGetMinResolvedTSByStoresIDs *atomic.Pointer[func(ctx context.Context, ids []uint64) (uint64, map[uint64]uint64, error)]
}

func (c *mockPDHTTPClient) GetMinResolvedTSByStoresIDs(ctx context.Context, storeIDs []uint64) (uint64, map[uint64]uint64, error) {
	if f := c.mockGetMinResolvedTSByStoresIDs.Load(); f != nil {
		return (*f)(ctx, storeIDs)
	}
	return c.Client.GetMinResolvedTSByStoresIDs(ctx, storeIDs)
}

func (s *testKVSuite) TestMinSafeTsFromStores() {
	mockClient := newStoreSafeTsMockClient(s)
	s.store.SetTiKVClient(mockClient)

	s.Eventually(func() bool {
		ts := s.store.GetMinSafeTS(oracle.GlobalTxnScope)
		s.Require().False(math.MaxUint64 == ts)
		return ts == mockClient.tiflashSafeTs
	}, 15*time.Second, time.Second)
	s.Require().GreaterOrEqual(atomic.LoadInt32(&mockClient.requestCount), int32(2))
	s.Require().Equal(mockClient.tiflashSafeTs, s.store.GetMinSafeTS(oracle.GlobalTxnScope))
	ok, ts := s.store.getSafeTS(s.tikvStoreID)
	s.Require().True(ok)
	s.Require().Equal(mockClient.tikvSafeTs, ts)
}

func (s *testKVSuite) TestHandleSplitRegionKeyErrorsExpandsSharedLockHolders() {
	var observed []*txnlock.Lock
	resolver := txnlock.LockResolverProbe{LockResolver: s.store.GetLockResolver()}
	resolver.SetMeetLockCallback(func(locks []*txnlock.Lock) {
		observed = locks
		panic("captured shared locks")
	})
	keyErrs := []*kvrpcpb.KeyError{{
		Locked: &kvrpcpb.LockInfo{
			Key:      []byte("k"),
			LockType: kvrpcpb.Op_SharedLock,
			SharedLockInfos: []*kvrpcpb.LockInfo{
				{Key: []byte("k"), LockVersion: 1, LockType: kvrpcpb.Op_PessimisticLock},
				{Key: []byte("k"), LockVersion: 1, LockType: kvrpcpb.Op_Lock},
			},
		},
	}}

	require.PanicsWithValue(s.T(), "captured shared locks", func() {
		_ = s.store.handleSplitRegionKeyErrors(retry.NewBackoffer(context.Background(), 1000), keyErrs)
	})
	require.Len(s.T(), observed, 2)
	require.Equal(s.T(), kvrpcpb.Op_PessimisticLock, observed[0].LockType)
	require.Equal(s.T(), kvrpcpb.Op_Lock, observed[1].LockType)
}

func (s *testKVSuite) TestMinSafeTsFromStoresWithAllZeros() {
	// ref https://github.com/tikv/client-go/issues/1276
	mockClient := newStoreSafeTsMockClient(s)
	mockClient.tikvSafeTs = 0
	mockClient.tiflashSafeTs = 0
	s.store.SetTiKVClient(mockClient)

	s.Eventually(func() bool {
		return atomic.LoadInt32(&mockClient.requestCount) >= 4
	}, 15*time.Second, time.Second)

	s.Require().Equal(uint64(0), s.store.GetMinSafeTS(oracle.GlobalTxnScope))
}

func (s *testKVSuite) TestMinSafeTsFromStoresWithSomeZeros() {
	// ref https://github.com/tikv/tikv/issues/13675 & https://github.com/tikv/client-go/pull/615
	mockClient := newStoreSafeTsMockClient(s)
	mockClient.tiflashSafeTs = 0
	s.store.SetTiKVClient(mockClient)

	s.Eventually(func() bool {
		return atomic.LoadInt32(&mockClient.requestCount) >= 4
	}, 15*time.Second, time.Second)

	s.Require().Equal(mockClient.tikvSafeTs, s.store.GetMinSafeTS(oracle.GlobalTxnScope))
}

func (s *testKVSuite) TestMinSafeTsFromPD() {
	mockClient := newStoreSafeTsMockClient(s)
	s.store.SetTiKVClient(mockClient)
	s.setGetMinResolvedTSByStoresIDs(func(ctx context.Context, ids []uint64) (uint64, map[uint64]uint64, error) {
		return 90, nil, nil
	})
	s.Eventually(func() bool {
		ts := s.store.GetMinSafeTS(oracle.GlobalTxnScope)
		s.Require().False(math.MaxUint64 == ts)
		return ts == 90
	}, 15*time.Second, time.Second)
	s.Require().Equal(atomic.LoadInt32(&mockClient.requestCount), int32(0))
	s.Require().Equal(uint64(90), s.store.GetMinSafeTS(oracle.GlobalTxnScope))
}

func (s *testKVSuite) TestMinSafeTsFromPDByStores() {
	mockClient := newStoreSafeTsMockClient(s)
	s.store.SetTiKVClient(mockClient)
	s.setGetMinResolvedTSByStoresIDs(func(ctx context.Context, ids []uint64) (uint64, map[uint64]uint64, error) {
		m := make(map[uint64]uint64)
		for _, id := range ids {
			m[id] = uint64(100) + id
		}
		return math.MaxUint64, m, nil
	})
	s.Eventually(func() bool {
		ts := s.store.GetMinSafeTS(oracle.GlobalTxnScope)
		s.Require().False(math.MaxUint64 == ts)
		return ts == uint64(100)+s.tikvStoreID
	}, 15*time.Second, time.Second)
	s.Require().Equal(atomic.LoadInt32(&mockClient.requestCount), int32(0))
	s.Require().Equal(uint64(100)+s.tikvStoreID, s.store.GetMinSafeTS(oracle.GlobalTxnScope))
}

func (s *testKVSuite) TestMinSafeTsFromMixed1() {
	mockClient := newStoreSafeTsMockClient(s)
	s.store.SetTiKVClient(mockClient)
	s.setGetMinResolvedTSByStoresIDs(func(ctx context.Context, ids []uint64) (uint64, map[uint64]uint64, error) {
		m := make(map[uint64]uint64)
		for _, id := range ids {
			if id == s.tiflashStoreID {
				m[id] = 0
			} else {
				m[id] = uint64(10)
			}
		}
		return math.MaxUint64, m, nil
	})
	s.Eventually(func() bool {
		ts := s.store.GetMinSafeTS("z1")
		s.Require().False(math.MaxUint64 == ts)
		return ts == uint64(10) && s.store.GetMinSafeTS(oracle.GlobalTxnScope) == uint64(10)
	}, 15*time.Second, time.Second)
	s.Require().GreaterOrEqual(atomic.LoadInt32(&mockClient.requestCount), int32(1))
	s.Require().Equal(uint64(10), s.store.GetMinSafeTS(oracle.GlobalTxnScope))
	s.Require().Equal(uint64(10), s.store.GetMinSafeTS("z1"))
	s.Require().Equal(mockClient.tiflashSafeTs, s.store.GetMinSafeTS("z2"))
}

func (s *testKVSuite) TestMinSafeTsFromMixed2() {
	mockClient := newStoreSafeTsMockClient(s)
	s.store.SetTiKVClient(mockClient)
	s.setGetMinResolvedTSByStoresIDs(func(ctx context.Context, ids []uint64) (uint64, map[uint64]uint64, error) {
		m := make(map[uint64]uint64)
		for _, id := range ids {
			if id == s.tiflashStoreID {
				m[id] = uint64(10)
			} else {
				m[id] = math.MaxUint64
			}
		}
		return math.MaxUint64, m, nil
	})
	s.Eventually(func() bool {
		ts := s.store.GetMinSafeTS("z2")
		s.Require().False(math.MaxUint64 == ts)
		return ts == uint64(10) && s.store.GetMinSafeTS(oracle.GlobalTxnScope) == uint64(10)
	}, 15*time.Second, time.Second)
	s.Require().GreaterOrEqual(atomic.LoadInt32(&mockClient.requestCount), int32(1))
	s.Require().Equal(uint64(10), s.store.GetMinSafeTS(oracle.GlobalTxnScope))
	s.Require().Equal(mockClient.tikvSafeTs, s.store.GetMinSafeTS("z1"))
	s.Require().Equal(uint64(10), s.store.GetMinSafeTS("z2"))
}

func (s *testKVSuite) TestErrorHalfwayInNewKVStore() {
	if !intest.InTest {
		s.T().Skip("requires intest error injection")
	}
	// this is a leak test, TestMain will check goroutine leak
	_, err := NewKVStore("TestErrorHalfwayInNewKVStore", s.store.pdClient, NewMockSafePointKV(), &mocktikv.RPCClient{})
	require.Error(s.T(), err)
}

func TestKVStoreCloseCheckRegionCacheClosedBeforePDClose(t *testing.T) {
	util.EnableFailpoints()
	require.NoError(t, failpoint.Enable("tikvclient/checkRegionCacheClosedBeforePDClose", "return(true)"))
	t.Cleanup(func() {
		require.NoError(t, failpoint.Disable("tikvclient/checkRegionCacheClosedBeforePDClose"))
	})

	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	_, _, _, _ = mocktikv.BootstrapWithMultiStores(cluster, 1)

	store, err := NewTestTiKVStore(client, pdClient, nil, nil, 0)
	require.NoError(t, err)
	require.NoError(t, store.Close())
}

func TestSyncEtcdEndpointsWithRetry(t *testing.T) {
	defer func(backoff time.Duration) { etcdSyncBackoff = backoff }(etcdSyncBackoff)
	etcdSyncBackoff = time.Millisecond

	addrs := []string{"pd:2379"}
	transientErr := fmt.Errorf("context deadline exceeded")

	// Succeeds after transient failures, each attempt with its own deadline.
	calls := 0
	err := syncEtcdEndpointsWithRetry(addrs, func(ctx context.Context) error {
		calls++
		deadline, ok := ctx.Deadline()
		require.True(t, ok)
		require.LessOrEqual(t, time.Until(deadline), etcdSyncTimeout)
		if calls < etcdSyncMaxAttempts {
			return transientErr
		}
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, etcdSyncMaxAttempts, calls)

	// Returns the last error once the attempts are exhausted.
	calls = 0
	err = syncEtcdEndpointsWithRetry(addrs, func(ctx context.Context) error {
		calls++
		return transientErr
	})
	require.ErrorIs(t, err, transientErr)
	require.Equal(t, etcdSyncMaxAttempts, calls)

	// Does not retry after a success.
	calls = 0
	err = syncEtcdEndpointsWithRetry(addrs, func(ctx context.Context) error {
		calls++
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, 1, calls)
}
