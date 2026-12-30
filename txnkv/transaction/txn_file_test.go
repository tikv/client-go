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

package transaction

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/errorpb"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"
	"github.com/pkg/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/config"
	"github.com/tikv/client-go/v2/config/retry"
	tikverr "github.com/tikv/client-go/v2/error"
	"github.com/tikv/client-go/v2/internal/apicodec"
	"github.com/tikv/client-go/v2/internal/client"
	"github.com/tikv/client-go/v2/internal/latch"
	"github.com/tikv/client-go/v2/internal/locate"
	"github.com/tikv/client-go/v2/internal/unionstore"
	tikv "github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/oracle"
	"github.com/tikv/client-go/v2/testutils"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/txnkv/txnlock"
	"github.com/tikv/client-go/v2/util"
	resourceControlClient "github.com/tikv/pd/client/resource_group/controller"
)

func TestTxnFileCleanupContextUsesStoreContext(t *testing.T) {
	transactionCtx := context.WithValue(context.Background(), retry.TxnStartKey, uint64(42))
	cancelledCtx, cancel := context.WithCancel(transactionCtx)
	cleanupCtx := txnFileCleanupContext(context.Background(), cancelledCtx)
	cancel()

	require.NoError(t, cleanupCtx.Err())
	require.Equal(t, uint64(42), cleanupCtx.Value(retry.TxnStartKey))
}

func TestTxnFileMaxChunksInParallel(t *testing.T) {
	tests := []struct {
		name           string
		chunkMaxSize   uint64
		expectedResult int
	}{
		{
			name:           "default chunk size",
			chunkMaxSize:   128 * 1024 * 1024,
			expectedResult: 32,
		},
		{
			name:           "parallel budget boundary",
			chunkMaxSize:   config.MaxTxnChunkSizeInParallel,
			expectedResult: 1,
		},
		{
			name:           "chunk size exceeds parallel budget",
			chunkMaxSize:   config.MaxTxnChunkSizeInParallel + 1,
			expectedResult: 1,
		},
		{
			name:           "zero chunk size",
			chunkMaxSize:   0,
			expectedResult: 1,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.expectedResult, txnFileMaxChunksInParallel(test.chunkMaxSize))
		})
	}
}

type txnFileCommitTSOracle struct {
	unimplementedOracle

	expired bool
	calls   int
	startTS uint64
	ttl     uint64
	option  *oracle.Option
}

func TestCloseTxnFileIdleConnections(t *testing.T) {
	original := cli.Load()
	t.Cleanup(func() {
		cli.Store(original)
	})

	idle := make(chan struct{}, 1)
	closed := make(chan struct{}, 1)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		switch state {
		case http.StateIdle:
			select {
			case idle <- struct{}{}:
			default:
			}
		case http.StateClosed:
			select {
			case closed <- struct{}{}:
			default:
			}
		}
	}
	server.Start()
	t.Cleanup(server.Close)
	client := server.Client()
	cli.Store(client)

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL, nil)
	require.NoError(t, err)
	resp, err := client.Do(req)
	require.NoError(t, err)
	_, err = io.Copy(io.Discard, resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	select {
	case <-idle:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "HTTP connection did not become idle")
	}

	CloseTxnFileIdleConnections()

	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "idle HTTP connection was not closed")
	}
}

func TestCloseTxnFileIdleConnectionsBeforeInitialization(t *testing.T) {
	original := cli.Load()
	t.Cleanup(func() {
		cli.Store(original)
	})
	cli.Store(nil)

	require.NotPanics(t, CloseTxnFileIdleConnections)
}

func TestTxnFileHTTPClientHasIdleConnectionTimeout(t *testing.T) {
	t.Cleanup(func() {
		once = sync.Once{}
		cli.Store(nil)
		errCli = nil
		scheme = ""
	})
	once = sync.Once{}
	cli.Store(nil)
	errCli = nil
	scheme = ""

	client, err := getHTTPClient()

	require.NoError(t, err)
	transport, ok := client.Transport.(*http.Transport)
	require.True(t, ok)
	require.Equal(t, 90*time.Second, transport.IdleConnTimeout)
}

func (o *txnFileCommitTSOracle) IsExpired(startTS uint64, ttl uint64, option *oracle.Option) bool {
	o.calls++
	o.startTS = startTS
	o.ttl = ttl
	o.option = option
	return o.expired
}

type txnFileCommitTSStore struct {
	unimplementedKVStore

	timestamps     []uint64
	timestampCalls int
	timestampErr   error
	backoffer      *retry.Backoffer
	oracle         *txnFileCommitTSOracle
	regionCache    *locate.RegionCache
	client         client.Client
	lockResolver   *txnlock.LockResolver
}

func (s *txnFileCommitTSStore) GetTimestampWithRetry(bo *retry.Backoffer, _ string) (uint64, error) {
	s.timestampCalls++
	s.backoffer = bo
	if s.timestampErr != nil {
		return 0, s.timestampErr
	}
	if len(s.timestamps) == 0 {
		return 0, errors.New("no timestamp configured")
	}
	ts := s.timestamps[0]
	s.timestamps = s.timestamps[1:]
	return ts, nil
}

func (s *txnFileCommitTSStore) GetOracle() oracle.Oracle {
	return s.oracle
}

func (s *txnFileCommitTSStore) GetRegionCache() *locate.RegionCache {
	return s.regionCache
}

func (s *txnFileCommitTSStore) GetTiKVClient() client.Client {
	return s.client
}

func (s *txnFileCommitTSStore) GetLockResolver() *txnlock.LockResolver {
	return s.lockResolver
}

func (s *txnFileCommitTSStore) CheckVisibility(uint64) error {
	return nil
}

type txnFileSchemaVer int64

func (v txnFileSchemaVer) SchemaMetaVersion() int64 {
	return int64(v)
}

type txnFileSchemaLeaseChecker struct {
	err       error
	calls     int
	checkTS   uint64
	schemaVer SchemaVer
}

func (c *txnFileSchemaLeaseChecker) CheckBySchemaVer(checkTS uint64, schemaVer SchemaVer) (*RelatedSchemaChange, error) {
	c.calls++
	c.checkTS = checkTS
	c.schemaVer = schemaVer
	return nil, c.err
}

func newTxnFileCommitTSTestCommitter(
	store *txnFileCommitTSStore,
	checker SchemaLeaseChecker,
	upperBoundCheck func(uint64) bool,
) *twoPhaseCommitter {
	txn := &KVTxn{
		store:                   store,
		startTS:                 1,
		schemaVer:               txnFileSchemaVer(10),
		schemaLeaseChecker:      checker,
		scope:                   oracle.GlobalTxnScope,
		commitTSUpperBoundCheck: upperBoundCheck,
	}
	committer := &twoPhaseCommitter{
		store:     store,
		txn:       txn,
		startTS:   txn.startTS,
		sessionID: 7,
	}
	committer.setDetail(&util.CommitDetails{})
	return committer
}

func TestPrepareTxnFileCommitTS(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		commitOracle := &txnFileCommitTSOracle{}
		store := &txnFileCommitTSStore{
			timestamps: []uint64{100, 102},
			oracle:     commitOracle,
		}
		checker := &txnFileSchemaLeaseChecker{}
		upperBoundCalls := 0
		committer := newTxnFileCommitTSTestCommitter(store, checker, func(commitTS uint64) bool {
			upperBoundCalls++
			return commitTS == 102
		})
		committer.txn.SetCommitWaitUntilTSO(101)
		committer.txn.SetCommitWaitUntilTSOTimeout(time.Second)

		commitTS, err := committer.prepareTxnFileCommitTS(retry.NewBackoffer(context.Background(), TsoMaxBackoff))

		require.NoError(t, err)
		require.Equal(t, uint64(102), commitTS)
		require.Equal(t, 2, store.timestampCalls)
		require.Equal(t, 1, checker.calls)
		require.Equal(t, commitTS, checker.checkTS)
		require.Equal(t, txnFileSchemaVer(10), checker.schemaVer)
		require.Equal(t, 1, commitOracle.calls)
		require.Equal(t, uint64(1), commitOracle.startTS)
		require.Equal(t, uint64(MaxTxnTimeUse), commitOracle.ttl)
		require.Equal(t, oracle.GlobalTxnScope, commitOracle.option.TxnScope)
		require.Equal(t, 1, upperBoundCalls)
		require.Equal(t, uint64(100), committer.getDetail().LagDetails.FirstLagTS)
		require.Equal(t, uint64(101), committer.getDetail().LagDetails.WaitUntilTS)
		require.Equal(t, 1, committer.getDetail().LagDetails.BackoffCnt)
	})

	t.Run("schema invalid", func(t *testing.T) {
		schemaErr := errors.New("schema changed")
		commitOracle := &txnFileCommitTSOracle{}
		store := &txnFileCommitTSStore{timestamps: []uint64{100}, oracle: commitOracle}
		checker := &txnFileSchemaLeaseChecker{err: schemaErr}
		upperBoundCalls := 0
		committer := newTxnFileCommitTSTestCommitter(store, checker, func(uint64) bool {
			upperBoundCalls++
			return true
		})

		commitTS, err := committer.prepareTxnFileCommitTS(retry.NewBackoffer(context.Background(), TsoMaxBackoff))

		require.Zero(t, commitTS)
		require.ErrorIs(t, err, schemaErr)
		require.Equal(t, 1, checker.calls)
		require.Zero(t, commitOracle.calls)
		require.Zero(t, upperBoundCalls)
	})

	t.Run("transaction expired", func(t *testing.T) {
		commitOracle := &txnFileCommitTSOracle{expired: true}
		store := &txnFileCommitTSStore{timestamps: []uint64{100}, oracle: commitOracle}
		checker := &txnFileSchemaLeaseChecker{}
		upperBoundCalls := 0
		committer := newTxnFileCommitTSTestCommitter(store, checker, func(uint64) bool {
			upperBoundCalls++
			return true
		})

		commitTS, err := committer.prepareTxnFileCommitTS(retry.NewBackoffer(context.Background(), TsoMaxBackoff))

		require.Zero(t, commitTS)
		require.ErrorContains(t, err, "txn takes too much time")
		require.Equal(t, 1, checker.calls)
		require.Equal(t, 1, commitOracle.calls)
		require.Zero(t, upperBoundCalls)
	})

	t.Run("commit timestamp exceeds upper bound", func(t *testing.T) {
		commitOracle := &txnFileCommitTSOracle{}
		store := &txnFileCommitTSStore{timestamps: []uint64{100}, oracle: commitOracle}
		checker := &txnFileSchemaLeaseChecker{}
		upperBoundCalls := 0
		committer := newTxnFileCommitTSTestCommitter(store, checker, func(uint64) bool {
			upperBoundCalls++
			return false
		})

		commitTS, err := committer.prepareTxnFileCommitTS(retry.NewBackoffer(context.Background(), TsoMaxBackoff))

		require.Zero(t, commitTS)
		require.ErrorContains(t, err, "check commit ts upper bound fail")
		require.Equal(t, 1, checker.calls)
		require.Equal(t, 1, commitOracle.calls)
		require.Equal(t, 1, upperBoundCalls)
	})
}

func TestTxnFileCommitTSExpiredRetryUsesPreparedTimestamp(t *testing.T) {
	pd := &mockPDClient{}
	regionCache := locate.NewTestRegionCache()
	regionCache.SetPDClient(pd)
	defer regionCache.Close()

	commitOracle := &txnFileCommitTSOracle{}
	checker := &txnFileSchemaLeaseChecker{}
	requestCount := 0
	kvClient := &fnClient{}
	kvClient.onSend = func(_ context.Context, _ string, req *tikvrpc.Request, _ time.Duration) (*tikvrpc.Response, error) {
		requestCount++
		if requestCount == 1 {
			return &tikvrpc.Response{Resp: &kvrpcpb.CommitResponse{Error: &kvrpcpb.KeyError{
				CommitTsExpired: &kvrpcpb.CommitTsExpired{
					StartTs:           1,
					AttemptedCommitTs: req.Commit().CommitVersion,
					MinCommitTs:       100,
					Key:               []byte("k"),
				},
			}}}, nil
		}
		require.Equal(t, uint64(102), req.Commit().CommitVersion)
		return &tikvrpc.Response{Resp: &kvrpcpb.CommitResponse{}}, nil
	}
	store := &txnFileCommitTSStore{
		timestamps:  []uint64{102},
		oracle:      commitOracle,
		regionCache: regionCache,
		client:      kvClient,
	}
	upperBoundCalls := 0
	committer := newTxnFileCommitTSTestCommitter(store, checker, func(commitTS uint64) bool {
		upperBoundCalls++
		return commitTS == 102
	})
	committer.commitTS = 2
	committer.primaryKey = []byte("k")
	taggerCalls := 0
	committer.resourceGroupTagger = func(*tikvrpc.Request) {
		taggerCalls++
	}

	bo := retry.NewBackoffer(context.Background(), 1000)
	location, err := regionCache.LocateKey(bo, []byte("k"))
	require.NoError(t, err)
	batch := chunkBatch{
		txnChunkSlice: txnChunkSlice{
			chunkIDs: []uint64{1},
			chunkRanges: []txnChunkRange{{
				smallest: []byte("k"),
				biggest:  []byte("k"),
			}},
		},
		region:         location,
		sampleDataKeys: [][]byte{[]byte("k")},
		firstKey:       []byte("k"),
		isPrimary:      true,
	}

	_, err = (txnFileCommitAction{}).executeBatch(committer, bo, batch)

	require.NoError(t, err)
	require.Equal(t, 2, requestCount)
	require.Equal(t, uint64(102), committer.commitTS)
	require.Equal(t, 1, store.timestampCalls)
	require.Same(t, bo, store.backoffer)
	require.Equal(t, 1, checker.calls)
	require.Equal(t, 1, commitOracle.calls)
	require.Equal(t, 1, upperBoundCalls)
	require.Equal(t, 1, taggerCalls)

	requestCount = 0
	store.timestamps = []uint64{104}
	store.timestampCalls = 0
	checker.calls = 0
	commitOracle.calls = 0
	upperBoundCalls = 0
	committer.commitTS = 2
	batch.isPrimary = false
	kvClient.onSend = func(_ context.Context, _ string, req *tikvrpc.Request, _ time.Duration) (*tikvrpc.Response, error) {
		requestCount++
		return &tikvrpc.Response{Resp: &kvrpcpb.CommitResponse{Error: &kvrpcpb.KeyError{
			CommitTsExpired: &kvrpcpb.CommitTsExpired{
				StartTs:           1,
				AttemptedCommitTs: req.Commit().CommitVersion,
				MinCommitTs:       100,
			},
		}}}, nil
	}

	_, err = (txnFileCommitAction{}).executeBatch(committer, bo, batch)

	require.ErrorContains(t, err, "key is not the primary key")
	require.Equal(t, 1, requestCount)
	require.Equal(t, uint64(2), committer.commitTS)
	require.Zero(t, store.timestampCalls)
	require.Zero(t, checker.calls)
	require.Zero(t, commitOracle.calls)
	require.Zero(t, upperBoundCalls)

	requestCount = 0
	store.timestamps = []uint64{106}
	store.timestampCalls = 0
	checker.calls = 0
	commitOracle.calls = 0
	upperBoundCalls = 0
	committer.commitTS = 2
	batch.isPrimary = true
	kvClient.onSend = func(_ context.Context, _ string, req *tikvrpc.Request, _ time.Duration) (*tikvrpc.Response, error) {
		requestCount++
		return &tikvrpc.Response{Resp: &kvrpcpb.CommitResponse{Error: &kvrpcpb.KeyError{
			CommitTsExpired: &kvrpcpb.CommitTsExpired{
				StartTs:           1,
				AttemptedCommitTs: req.Commit().CommitVersion,
				MinCommitTs:       100,
				Key:               []byte("not-primary"),
			},
		}}}, nil
	}

	_, err = (txnFileCommitAction{}).executeBatch(committer, bo, batch)

	require.ErrorContains(t, err, "key is not the primary key")
	require.Equal(t, 1, requestCount)
	require.Equal(t, uint64(2), committer.commitTS)
	require.Zero(t, store.timestampCalls)
	require.Zero(t, checker.calls)
	require.Zero(t, commitOracle.calls)
	require.Zero(t, upperBoundCalls)
}

func newTxnFileCommitTestBatch(
	t *testing.T,
	onSend func(context.Context, string, *tikvrpc.Request, time.Duration) (*tikvrpc.Response, error),
) (*twoPhaseCommitter, *retry.Backoffer, chunkBatch) {
	t.Helper()

	pd := &mockPDClient{}
	regionCache := locate.NewTestRegionCache()
	regionCache.SetPDClient(pd)
	t.Cleanup(regionCache.Close)

	store := &txnFileCommitTSStore{
		oracle:      &txnFileCommitTSOracle{},
		regionCache: regionCache,
		client:      &fnClient{onSend: onSend},
	}
	store.lockResolver = txnlock.NewLockResolver(store)
	t.Cleanup(store.lockResolver.Close)
	committer := newTxnFileCommitTSTestCommitter(store, &txnFileSchemaLeaseChecker{}, nil)
	committer.commitTS = 2

	bo := retry.NewBackoffer(context.Background(), 1000)
	location, err := regionCache.LocateKey(bo, []byte("k"))
	require.NoError(t, err)
	batch := chunkBatch{
		txnChunkSlice: txnChunkSlice{
			chunkIDs: []uint64{1},
			chunkRanges: []txnChunkRange{{
				smallest: []byte("k"),
				biggest:  []byte("k"),
			}},
		},
		region:         location,
		sampleDataKeys: [][]byte{[]byte("k")},
		firstKey:       []byte("k"),
		isPrimary:      true,
	}
	committer.txnFileCtx = txnFileCtx{slice: batch.txnChunkSlice}
	return committer, bo, batch
}

func TestTxnFilePrewriteUsesPrimaryKey(t *testing.T) {
	committer, bo, batch := newTxnFileCommitTestBatch(t, func(_ context.Context, _ string, req *tikvrpc.Request, _ time.Duration) (*tikvrpc.Response, error) {
		require.Equal(t, []byte("primary"), req.Prewrite().PrimaryLock)
		return &tikvrpc.Response{Resp: &kvrpcpb.PrewriteResponse{}}, nil
	})
	committer.primaryKey = []byte("primary")

	_, err := (txnFilePrewriteAction{}).executeBatch(committer, bo, batch)

	require.NoError(t, err)
}

func TestTxnFilePrewriteExpandsSharedLockHolders(t *testing.T) {
	committer, bo, batch := newTxnFileCommitTestBatch(t, func(_ context.Context, _ string, _ *tikvrpc.Request, _ time.Duration) (*tikvrpc.Response, error) {
		return &tikvrpc.Response{Resp: &kvrpcpb.PrewriteResponse{Errors: []*kvrpcpb.KeyError{{
			Locked: &kvrpcpb.LockInfo{
				Key:      []byte("k"),
				LockType: kvrpcpb.Op_SharedLock,
				SharedLockInfos: []*kvrpcpb.LockInfo{
					{Key: []byte("k"), LockVersion: 1, LockType: kvrpcpb.Op_PessimisticLock},
					{Key: []byte("k"), LockVersion: 1, LockType: kvrpcpb.Op_Lock},
				},
			},
		}}}}, nil
	})
	var observed []*txnlock.Lock
	resolver := txnlock.LockResolverProbe{LockResolver: committer.store.GetLockResolver()}
	resolver.SetMeetLockCallback(func(locks []*txnlock.Lock) {
		observed = locks
		panic("captured shared locks")
	})

	require.PanicsWithValue(t, "captured shared locks", func() {
		_, _ = (txnFilePrewriteAction{}).executeBatch(committer, bo, batch)
	})
	require.Len(t, observed, 2)
	require.Equal(t, kvrpcpb.Op_PessimisticLock, observed[0].LockType)
	require.Equal(t, kvrpcpb.Op_Lock, observed[1].LockType)
}

func TestTxnFilePrimaryBatchIndexFindsPrimaryRegion(t *testing.T) {
	committer := &twoPhaseCommitter{primaryKey: []byte("primary")}
	batches := []chunkBatch{
		{region: &locate.KeyLocation{EndKey: []byte("primary")}},
		{region: &locate.KeyLocation{StartKey: []byte("primary")}},
	}

	index, err := committer.txnFilePrimaryBatchIndex(batches)

	require.NoError(t, err)
	require.Equal(t, 1, index)
}

func TestTxnFilePrimaryRollbackPropagatesKeyError(t *testing.T) {
	committer, bo, batch := newTxnFileCommitTestBatch(t, func(context.Context, string, *tikvrpc.Request, time.Duration) (*tikvrpc.Response, error) {
		return &tikvrpc.Response{Resp: &kvrpcpb.BatchRollbackResponse{Error: &kvrpcpb.KeyError{
			Abort: "primary rollback failed",
		}}}, nil
	})

	regionErr, err := committer.executeTxnFilePrimaryBatch(bo, batch, txnFileRollbackAction{})

	require.Nil(t, regionErr)
	require.ErrorContains(t, err, "session 7 txn file cleanup failed")
}

func TestTxnFileActionsApplyResourceGroupTagger(t *testing.T) {
	tests := []struct {
		name        string
		action      txnFileAction
		requestType tikvrpc.CmdType
		newResponse func() *tikvrpc.Response
	}{
		{
			name:        "prewrite",
			action:      txnFilePrewriteAction{},
			requestType: tikvrpc.CmdPrewrite,
			newResponse: func() *tikvrpc.Response {
				return &tikvrpc.Response{Resp: &kvrpcpb.PrewriteResponse{}}
			},
		},
		{
			name:        "commit",
			action:      txnFileCommitAction{},
			requestType: tikvrpc.CmdCommit,
			newResponse: func() *tikvrpc.Response {
				return &tikvrpc.Response{Resp: &kvrpcpb.CommitResponse{}}
			},
		},
		{
			name:        "rollback",
			action:      txnFileRollbackAction{},
			requestType: tikvrpc.CmdBatchRollback,
			newResponse: func() *tikvrpc.Response {
				return &tikvrpc.Response{Resp: &kvrpcpb.BatchRollbackResponse{}}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			taggerCalls := 0
			committer, bo, batch := newTxnFileCommitTestBatch(t, func(_ context.Context, _ string, req *tikvrpc.Request, _ time.Duration) (*tikvrpc.Response, error) {
				require.Equal(t, tt.requestType, req.Type)
				require.Equal(t, []byte("dynamic-tag"), req.ResourceGroupTag)
				require.Equal(t, "txn-file-test", req.ResourceControlContext.GetResourceGroupName())
				require.EqualValues(t, 1, req.ResourceControlContext.GetOverridePriority())
				switch req.Type {
				case tikvrpc.CmdPrewrite:
					prewrite := req.Prewrite()
					require.Empty(t, prewrite.Mutations)
					require.Equal(t, []uint64{1}, prewrite.TxnFileChunks)
					require.Equal(t, []byte("k"), prewrite.PrimaryLock)
					require.NotNil(t, req.ResourceControlContext)
					require.Equal(t, "txn-file-test", req.ResourceControlContext.ResourceGroupName)
				case tikvrpc.CmdCommit:
					require.Equal(t, [][]byte{[]byte("k")}, req.Commit().Keys)
				case tikvrpc.CmdBatchRollback:
					require.Equal(t, [][]byte{[]byte("k")}, req.BatchRollback().Keys)
				}
				return tt.newResponse(), nil
			})
			committer.resourceGroupName = "original-group"
			committer.txnFileCtx.admittedGroup = "txn-file-test"
			committer.txn.resourceContext = func() (string, uint64) { return "later-group", 1 }
			committer.resourceGroupTagger = func(req *tikvrpc.Request) {
				taggerCalls++
				require.Equal(t, tt.requestType, req.Type)
				require.NotNil(t, req.ResourceControlContext)
				require.Equal(t, "txn-file-test", req.ResourceControlContext.ResourceGroupName)
				switch req.Type {
				case tikvrpc.CmdPrewrite:
					prewrite := req.Prewrite()
					require.Len(t, prewrite.Mutations, 1)
					require.Equal(t, batch.firstKey, prewrite.Mutations[0].Key)
					prewrite.PrimaryLock[0] = 'x'
					prewrite.TxnFileChunks[0] = 99
					req.ResourceControlContext.ResourceGroupName = "tagger-mutated"
				case tikvrpc.CmdCommit:
					require.Equal(t, batch.sampleDataKeys, req.Commit().Keys)
				case tikvrpc.CmdBatchRollback:
					require.Equal(t, batch.sampleDataKeys, req.BatchRollback().Keys)
				}
				req.ResourceGroupTag = []byte("dynamic-tag")
			}

			_, err := tt.action.executeBatch(committer, bo, batch)

			require.NoError(t, err)
			require.Equal(t, 1, taggerCalls)
		})
	}
}

func TestTxnFileResourceControlContext(t *testing.T) {
	var priority uint64
	calls := 0
	committer := &twoPhaseCommitter{txn: &KVTxn{
		resourceContext: func() (string, uint64) {
			calls++
			return "later-group", priority
		},
	}}
	rc := committer.txnFileResourceControlContext()
	require.Empty(t, rc.ResourceGroupName)
	require.Zero(t, rc.OverridePriority)
	require.Zero(t, calls)

	committer.txnFileCtx.admittedGroup = "admitted-group"
	require.Zero(t, committer.txnFileResourceControlContext().OverridePriority)
	priority = 1
	rc = committer.txnFileResourceControlContext()
	require.Equal(t, "admitted-group", rc.ResourceGroupName)
	require.Equal(t, priority, rc.OverridePriority)
	require.Equal(t, 2, calls)
}

func TestTxnFileActionsPreserveStaticResourceGroupTag(t *testing.T) {
	tests := []struct {
		name        string
		action      txnFileAction
		requestType tikvrpc.CmdType
		newResponse func() *tikvrpc.Response
	}{
		{
			name:        "prewrite",
			action:      txnFilePrewriteAction{},
			requestType: tikvrpc.CmdPrewrite,
			newResponse: func() *tikvrpc.Response {
				return &tikvrpc.Response{Resp: &kvrpcpb.PrewriteResponse{}}
			},
		},
		{
			name:        "commit",
			action:      txnFileCommitAction{},
			requestType: tikvrpc.CmdCommit,
			newResponse: func() *tikvrpc.Response {
				return &tikvrpc.Response{Resp: &kvrpcpb.CommitResponse{}}
			},
		},
		{
			name:        "rollback",
			action:      txnFileRollbackAction{},
			requestType: tikvrpc.CmdBatchRollback,
			newResponse: func() *tikvrpc.Response {
				return &tikvrpc.Response{Resp: &kvrpcpb.BatchRollbackResponse{}}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			taggerCalls := 0
			committer, bo, batch := newTxnFileCommitTestBatch(t, func(_ context.Context, _ string, req *tikvrpc.Request, _ time.Duration) (*tikvrpc.Response, error) {
				require.Equal(t, tt.requestType, req.Type)
				require.Equal(t, []byte("static-tag"), req.ResourceGroupTag)
				return tt.newResponse(), nil
			})
			committer.resourceGroupTag = []byte("static-tag")
			committer.resourceGroupTagger = func(*tikvrpc.Request) {
				taggerCalls++
			}

			_, err := tt.action.executeBatch(committer, bo, batch)

			require.NoError(t, err)
			require.Zero(t, taggerCalls)
		})
	}
}

func TestTxnFilePrewriteTaggerUsesFirstKeyWithoutSampleDataKeys(t *testing.T) {
	taggerCalls := 0
	committer, bo, batch := newTxnFileCommitTestBatch(t, func(_ context.Context, _ string, req *tikvrpc.Request, _ time.Duration) (*tikvrpc.Response, error) {
		require.Empty(t, req.ResourceGroupTag)
		require.Empty(t, req.Prewrite().Mutations)
		return &tikvrpc.Response{Resp: &kvrpcpb.PrewriteResponse{}}, nil
	})
	batch.sampleDataKeys = nil
	committer.resourceGroupTagger = func(req *tikvrpc.Request) {
		taggerCalls++
		require.Len(t, req.Prewrite().Mutations, 1)
		require.Equal(t, batch.firstKey, req.Prewrite().Mutations[0].Key)
	}

	_, err := (txnFilePrewriteAction{}).executeBatch(committer, bo, batch)

	require.NoError(t, err)
	require.Equal(t, 1, taggerCalls)
}

func TestTxnFilePrewriteTaggerAppliesWithoutFirstKey(t *testing.T) {
	taggerCalls := 0
	committer, bo, batch := newTxnFileCommitTestBatch(t, func(_ context.Context, _ string, req *tikvrpc.Request, _ time.Duration) (*tikvrpc.Response, error) {
		require.Equal(t, []byte("metadata-tag"), req.ResourceGroupTag)
		require.Empty(t, req.Prewrite().Mutations)
		return &tikvrpc.Response{Resp: &kvrpcpb.PrewriteResponse{}}, nil
	})
	batch.firstKey = nil
	batch.sampleDataKeys = nil
	committer.resourceGroupTagger = func(req *tikvrpc.Request) {
		taggerCalls++
		require.Empty(t, req.Prewrite().Mutations)
		req.ResourceGroupTag = []byte("metadata-tag")
	}

	_, err := (txnFilePrewriteAction{}).executeBatch(committer, bo, batch)

	require.NoError(t, err)
	require.Equal(t, 1, taggerCalls)
}

func TestTxnFileCommitPrimaryRPCErrorMarksResultUndetermined(t *testing.T) {
	committer, bo, batch := newTxnFileCommitTestBatch(t, func(context.Context, string, *tikvrpc.Request, time.Duration) (*tikvrpc.Response, error) {
		return nil, context.Canceled
	})

	_, err := (txnFileCommitAction{}).executeBatch(committer, bo, batch)

	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, context.Canceled, errors.Cause(committer.getUndeterminedErr()))
}

func TestTxnFileCommitSecondaryRPCErrorIsNotResultUndetermined(t *testing.T) {
	committer, bo, batch := newTxnFileCommitTestBatch(t, func(context.Context, string, *tikvrpc.Request, time.Duration) (*tikvrpc.Response, error) {
		return nil, context.Canceled
	})
	batch.isPrimary = false

	_, err := (txnFileCommitAction{}).executeBatch(committer, bo, batch)

	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, committer.getUndeterminedErr())
}

func TestTxnFileCommitPrimaryResponseResolvesUndeterminedErr(t *testing.T) {
	tests := []struct {
		name             string
		resp             *kvrpcpb.CommitResponse
		hadRPCError      bool
		wantUndetermined bool
	}{
		{
			name:        "success after RPC error",
			resp:        &kvrpcpb.CommitResponse{},
			hadRPCError: true,
		},
		{
			name: "abort without RPC error",
			resp: &kvrpcpb.CommitResponse{Error: &kvrpcpb.KeyError{Abort: "aborted"}},
		},
		{
			name:             "abort after RPC error",
			resp:             &kvrpcpb.CommitResponse{Error: &kvrpcpb.KeyError{Abort: "aborted"}},
			hadRPCError:      true,
			wantUndetermined: true,
		},
		{
			name: "primary rejection before TSO cancellation",
			resp: &kvrpcpb.CommitResponse{Error: &kvrpcpb.KeyError{CommitTsExpired: &kvrpcpb.CommitTsExpired{
				StartTs: 1, AttemptedCommitTs: 2, MinCommitTs: 3, Key: []byte("k"),
			}}},
			hadRPCError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			committer, bo, batch := newTxnFileCommitTestBatch(t, func(context.Context, string, *tikvrpc.Request, time.Duration) (*tikvrpc.Response, error) {
				return &tikvrpc.Response{Resp: tt.resp}, nil
			})
			committer.primaryKey = []byte("k")
			committer.store.(*txnFileCommitTSStore).timestampErr = context.Canceled
			rpcErr := errors.New("lost primary commit response")
			if tt.hadRPCError {
				committer.setUndeterminedErr(rpcErr)
			}

			_, err := (txnFileCommitAction{}).executeBatch(committer, bo, batch)

			if tt.resp.GetError() == nil {
				require.NoError(t, err)
			} else if tt.resp.GetError().GetCommitTsExpired() != nil {
				require.ErrorIs(t, err, context.Canceled)
			} else {
				require.ErrorContains(t, err, "aborted")
			}
			if tt.wantUndetermined {
				require.Same(t, rpcErr, committer.getUndeterminedErr())
			} else {
				require.Nil(t, committer.getUndeterminedErr())
			}
		})
	}
}

func TestTxnFileCommitDoesNotRestoreResolvedRPCError(t *testing.T) {
	util.EnableFailpoints()
	require.NoError(t, failpoint.Enable("tikvclient/injectLiveness", `return("reachable")`))
	t.Cleanup(func() {
		require.NoError(t, failpoint.Disable("tikvclient/injectLiveness"))
		_ = failpoint.Disable("tikvclient/tikvStoreSendReqResult")
	})
	requests := 0
	committer, bo, batch := newTxnFileCommitTestBatch(t, func(context.Context, string, *tikvrpc.Request, time.Duration) (*tikvrpc.Response, error) {
		requests++
		if requests == 1 {
			return nil, context.DeadlineExceeded
		}
		require.Equal(t, 2, requests)
		// Fail the next SendReq before it sends another primary commit request.
		require.NoError(t, failpoint.Enable("tikvclient/tikvStoreSendReqResult", `return("timeout")`))
		return &tikvrpc.Response{Resp: &kvrpcpb.CommitResponse{Error: &kvrpcpb.KeyError{CommitTsExpired: &kvrpcpb.CommitTsExpired{
			StartTs: 1, AttemptedCommitTs: 2, MinCommitTs: 3, Key: []byte("k"),
		}}}}, nil
	})
	committer.primaryKey = []byte("k")
	committer.store.(*txnFileCommitTSStore).timestamps = []uint64{4}

	_, err := (txnFileCommitAction{}).executeBatch(committer, bo, batch)

	require.Equal(t, 2, requests)
	require.ErrorContains(t, err, "timeout")
	require.Nil(t, committer.getUndeterminedErr())
}

func TestTxnFileCommitPrimaryUndeterminedRegionError(t *testing.T) {
	regionErr := &errorpb.Error{UndeterminedResult: &errorpb.UndeterminedResult{}}
	requestCount := 0
	committer, bo, batch := newTxnFileCommitTestBatch(t, func(context.Context, string, *tikvrpc.Request, time.Duration) (*tikvrpc.Response, error) {
		requestCount++
		return &tikvrpc.Response{Resp: &kvrpcpb.CommitResponse{RegionError: regionErr}}, nil
	})

	_, err := (txnFileCommitAction{}).executeBatch(committer, bo, batch)

	require.ErrorIs(t, err, tikverr.ErrResultUndetermined)
	require.Equal(t, regionErr.String(), errors.Cause(committer.getUndeterminedErr()).Error())
	require.Equal(t, 1, requestCount)
}

func TestTxnFileCommitPrimaryRPCErrorIsNormalized(t *testing.T) {
	pd := &mockPDClient{}
	regionCache := locate.NewTestRegionCache()
	regionCache.SetPDClient(pd)
	defer regionCache.Close()

	chunkWriter := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPost, r.Method)
		_, err := w.Write([]byte(`{"chunk_id":1}`))
		assert.NoError(t, err)
	}))
	defer chunkWriter.Close()

	origCfg := config.GetGlobalConfig()
	newCfg := *origCfg
	newCfg.TiKVClient.TxnChunkWriterAddr = chunkWriter.Listener.Addr().String()
	config.StoreGlobalConfig(&newCfg)
	defer func() {
		config.StoreGlobalConfig(origCfg)
		once = sync.Once{}
		cli.Store(nil)
		errCli = nil
		scheme = ""
	}()

	once = sync.Once{}
	cli.Store(nil)
	errCli = nil
	scheme = ""

	var commitRequestCount atomic.Int64
	var rollbackRequestCount atomic.Int64
	store := &txnFileCommitTSStore{
		timestamps:  []uint64{2},
		oracle:      &txnFileCommitTSOracle{},
		regionCache: regionCache,
		client: &fnClient{onSend: func(_ context.Context, _ string, req *tikvrpc.Request, _ time.Duration) (*tikvrpc.Response, error) {
			switch req.Type {
			case tikvrpc.CmdPrewrite:
				return &tikvrpc.Response{Resp: &kvrpcpb.PrewriteResponse{}}, nil
			case tikvrpc.CmdCommit:
				commitRequestCount.Add(1)
				return nil, context.Canceled
			case tikvrpc.CmdBatchRollback:
				rollbackRequestCount.Add(1)
				return &tikvrpc.Response{Resp: &kvrpcpb.BatchRollbackResponse{}}, nil
			default:
				return nil, errors.Errorf("unexpected request type %s", req.Type)
			}
		}},
	}
	memDB := unionstore.NewMemDB()
	require.NoError(t, memDB.Set([]byte("k"), []byte("v")))
	txn := &KVTxn{
		store:              store,
		startTS:            1,
		startTime:          time.Now(),
		schemaVer:          txnFileSchemaVer(10),
		schemaLeaseChecker: &txnFileSchemaLeaseChecker{},
		scope:              oracle.GlobalTxnScope,
		vars:               tikv.DefaultVars,
		us:                 unionstore.NewUnionStore(memDB, nil),
	}
	committer := &twoPhaseCommitter{
		store:         store,
		txn:           txn,
		startTS:       txn.startTS,
		regionTxnSize: map[uint64]int{},
	}
	require.NoError(t, committer.initKeysAndMutations(context.Background()))
	committer.state = stateRunning

	err := committer.executeTxnFile(context.Background())

	require.ErrorIs(t, err, tikverr.ErrResultUndetermined)
	require.Equal(t, context.Canceled, errors.Cause(committer.getUndeterminedErr()))
	require.Equal(t, int64(1), commitRequestCount.Load())
	require.Zero(t, rollbackRequestCount.Load())
}

type txnFileResponseErrorInterceptor struct {
	calculator    resourceControlClient.KVCalculator
	charges       []float64
	requestGroups []string
	responseGroup string
	responseCalls int
}

func (i *txnFileResponseErrorInterceptor) OnRequestWait(
	_ context.Context, group string, info resourceControlClient.RequestInfo,
) (*rmpb.Consumption, *rmpb.Consumption, time.Duration, uint32, error) {
	var charge rmpb.Consumption
	i.calculator.BeforeKVRequest(&charge, info)
	i.charges = append(i.charges, charge.WRU)
	i.requestGroups = append(i.requestGroups, group)
	return &charge, &rmpb.Consumption{}, 0, 0, nil
}

func (i *txnFileResponseErrorInterceptor) OnResponse(
	group string, _ resourceControlClient.RequestInfo, _ resourceControlClient.ResponseInfo,
) (*rmpb.Consumption, error) {
	i.responseCalls++
	i.responseGroup = group
	return nil, errors.New("post-commit accounting failed")
}

func (i *txnFileResponseErrorInterceptor) OnResponseWait(
	context.Context, string, resourceControlClient.RequestInfo, resourceControlClient.ResponseInfo,
) (*rmpb.Consumption, time.Duration, error) {
	return &rmpb.Consumption{}, 0, nil
}

func (i *txnFileResponseErrorInterceptor) IsBackgroundRequest(context.Context, string, string) bool {
	return false
}

func (i *txnFileResponseErrorInterceptor) GetRUVersion() resourceControlClient.RUVersion {
	return resourceControlClient.DefaultRUVersion
}

type filterTxnFileKey string

func (k filterTxnFileKey) IsUnnecessaryKeyValue(key, _ []byte, _ tikv.KeyFlags) (bool, error) {
	return string(key) == string(k), nil
}

func TestTxnFileCommitPreservesCommitOnResourceControlResponseError(t *testing.T) {
	testTxnFileCommitWithResourceControl(t, false)
}

func TestTxnFileAdmissionIgnoresFilteredMutations(t *testing.T) {
	testTxnFileCommitWithResourceControl(t, true)
}

func testTxnFileCommitWithResourceControl(t *testing.T, addFilteredMutation bool) {
	t.Helper()
	pd := &mockPDClient{}
	regionCache := locate.NewTestRegionCache()
	regionCache.SetPDClient(pd)
	defer regionCache.Close()

	memDB := unionstore.NewMemDB()
	require.NoError(t, memDB.Set([]byte("k"), []byte("v")))
	if addFilteredMutation {
		require.NoError(t, memDB.Set([]byte("local"), make([]byte, 64<<10)))
	}
	uploadedChunks := make(chan []byte, 1)
	chunkWriter := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPost, r.Method)
		chunk, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		select {
		case uploadedChunks <- chunk:
		default:
			t.Error("unexpected additional chunk upload")
		}
		_, err = w.Write([]byte(`{"chunk_id":1}`))
		assert.NoError(t, err)
	}))
	defer chunkWriter.Close()

	origCfg := config.GetGlobalConfig()
	newCfg := *origCfg
	newCfg.TiKVClient.TxnChunkWriterAddr = chunkWriter.Listener.Addr().String()
	newCfg.TiKVClient.TxnFileMinMutationSize = 1
	newCfg.TiKVClient.TxnFileRUDiscountRatio = 0.5
	config.StoreGlobalConfig(&newCfg)
	defer func() {
		config.StoreGlobalConfig(origCfg)
		once = sync.Once{}
		cli.Store(nil)
		errCli = nil
		scheme = ""
	}()

	once = sync.Once{}
	cli.Store(nil)
	errCli = nil
	scheme = ""

	prices := &resourceControlClient.RUConfig{WriteBaseCost: 1, WriteBytesCost: 1}
	interceptor := &txnFileResponseErrorInterceptor{calculator: resourceControlClient.KVCalculator{RUConfig: prices}}
	var rcInterceptor resourceControlClient.ResourceGroupKVInterceptor = interceptor
	client.ResourceControlSwitch.Store(true)
	client.ResourceControlInterceptor.Store(&rcInterceptor)
	t.Cleanup(func() {
		client.ResourceControlSwitch.Store(false)
		client.ResourceControlInterceptor.Store(nil)
	})

	var commitRequestCount atomic.Int64
	var rollbackRequestCount atomic.Int64
	store := &txnFileCommitTSStore{
		timestamps:  []uint64{2},
		oracle:      &txnFileCommitTSOracle{},
		regionCache: regionCache,
		client: &fnClient{onSend: func(_ context.Context, _ string, req *tikvrpc.Request, _ time.Duration) (*tikvrpc.Response, error) {
			switch req.Type {
			case tikvrpc.CmdPrewrite:
				return &tikvrpc.Response{Resp: &kvrpcpb.PrewriteResponse{}}, nil
			case tikvrpc.CmdCommit:
				commitRequestCount.Add(1)
				return &tikvrpc.Response{Resp: &kvrpcpb.CommitResponse{}}, nil
			case tikvrpc.CmdBatchRollback:
				rollbackRequestCount.Add(1)
				return &tikvrpc.Response{Resp: &kvrpcpb.BatchRollbackResponse{}}, nil
			default:
				return nil, errors.Errorf("unexpected request type %s", req.Type)
			}
		}},
	}
	txn := &KVTxn{
		store:              store,
		startTS:            1,
		startTime:          time.Now(),
		valid:              true,
		schemaVer:          txnFileSchemaVer(10),
		schemaLeaseChecker: &txnFileSchemaLeaseChecker{},
		scope:              oracle.GlobalTxnScope,
		vars:               tikv.DefaultVars,
		us:                 unionstore.NewUnionStore(memDB, nil),
		resourceGroupName:  "txn-file-test",
		RequestSource:      &util.RequestSource{},
	}
	if addFilteredMutation {
		txn.SetKVFilter(filterTxnFileKey("local"))
	}
	committer, err := newTwoPhaseCommitter(txn, 0)
	require.NoError(t, err)
	txn.committer = committer

	store.client = client.NewInterceptedClient(store.client)
	var estimate float64
	group := "txn-file-test"
	txn.resourceContext = func() (string, uint64) { return group, 0 }
	txn.SetCommitAdmission(true, func(cost CommitCost) error {
		estimate = cost.EstimatedWRU(prices)
		if estimate >= 100 {
			return errors.Errorf("estimated write RU %.0f reaches the query limit of 100", estimate)
		}
		group = "admitted-group"
		return nil
	})
	err = txn.Commit(context.Background())

	require.NoError(t, err)
	// Discounted file payload, prewrite primary key, and commit sample key.
	require.Equal(t, []float64{2, 2, 2}, interceptor.charges)
	require.Equal(t, []string{"admitted-group", "admitted-group", "admitted-group"}, interceptor.requestGroups)
	require.Equal(t, "admitted-group", interceptor.responseGroup)
	require.Equal(t, interceptor.charges[0], estimate, "admission estimates the file precharge")
	expectedChunk := binary.LittleEndian.AppendUint16(nil, uint16(len("k")))
	expectedChunk = append(expectedChunk, "k"...)
	expectedChunk = append(expectedChunk, byte(kvrpcpb.Op_Put))
	expectedChunk = binary.LittleEndian.AppendUint32(expectedChunk, uint32(len("v")))
	expectedChunk = append(expectedChunk, "v"...)
	expectedChunk = binary.LittleEndian.AppendUint32(expectedChunk, crc32.ChecksumIEEE(expectedChunk))
	require.Len(t, uploadedChunks, 1)
	require.Equal(t, expectedChunk, <-uploadedChunks)
	require.Equal(t, int64(1), commitRequestCount.Load())
	require.Zero(t, rollbackRequestCount.Load())
	require.Equal(t, 1, interceptor.responseCalls)
	require.True(t, committer.mu.committed)
	// DiscardValues invalidates the MemDB value log, so reading a value after commit panics by contract.
	require.Panics(t, func() {
		_, _ = memDB.Get(context.Background(), []byte("k"))
	})
}

func TestTxnFileAdmissionAcrossRegionsAndChunks(t *testing.T) {
	restore := config.UpdateGlobal(func(cfg *config.Config) {
		cfg.TiKVClient.TxnChunkMaxSize = 24 // two 10-byte entries and a CRC
		cfg.TiKVClient.TxnFileRUDiscountRatio = 0.5
	})
	defer restore()

	rpc, cluster, pd, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	defer rpc.Close()
	defer pd.Close()
	_, regions, _ := testutils.BootstrapWithMultiRegions(cluster, []byte("b"))
	storeID := cluster.AllocID()
	cluster.AddStore(storeID, "learner")
	cluster.AddLearner(regions[1], storeID, cluster.AllocID())
	voter := cluster.AllocID()
	cluster.AddStore(voter, "second-voter")
	cluster.AddPeer(regions[1], voter, cluster.AllocID())
	txn := newTestTxn(t, 1)
	defer txn.store.cache.Close()
	txn.store.cache.SetPDClient(locate.NewCodecPDClient(apicodec.ModeTxn, pd))
	for _, key := range []byte("abcdefghijk") {
		require.NoError(t, txn.Set([]byte{key}, []byte("vv")))
	}
	var cost CommitCost
	rejected := errors.New("admission rejected")
	txn.SetCommitAdmission(true, func(estimate CommitCost) error {
		cost = estimate
		return rejected
	})
	c, err := newTwoPhaseCommitter(txn.KVTxn, 1)
	require.NoError(t, err)
	c.primaryKey = []byte("b")
	require.NoError(t, c.initKeysAndMutations(context.Background()))
	require.ErrorIs(t, c.executeTxnFile(context.Background()), rejected)
	// The 33 KV bytes discount to 16. Each of the primary Region's two voters
	// accounts for one request and 16 bytes, independent of file layout.
	require.Equal(t, CommitCost{WeightedWriteRequests: 2, WeightedWriteBytes: 32}, cost)
}

func TestChunkSliceSortAndDedup(t *testing.T) {
	assert := assert.New(t)

	genRndChunkIDs := func() []uint64 {
		n := rand.Intn(10)
		ids := make([]uint64, 0, n)
		for i := 0; i < n; i++ {
			ids = append(ids, uint64(rand.Intn(n+n/2+1)))
		}
		return ids
	}

	for i := 0; i < 100; i++ {
		ids := genRndChunkIDs()
		t.Logf("ids: %v\n", ids)

		expected := make([]uint64, len(ids))
		copy(expected, ids)
		slices.Sort(expected)
		expected = slices.Compact(expected)

		chunkSlice := txnChunkSlice{
			chunkIDs:    make([]uint64, 0, len(ids)),
			chunkRanges: make([]txnChunkRange, 0, len(ids)),
		}
		for _, id := range ids {
			chunkSlice.chunkIDs = append(chunkSlice.chunkIDs, id)
			chunkSlice.chunkRanges = append(chunkSlice.chunkRanges, txnChunkRange{
				smallest: []byte(fmt.Sprintf("k%04d", id)),
				biggest:  []byte(fmt.Sprintf("k%04d_end", id)),
				entries:  id + 1,
			})
		}
		chunkSlice.sortAndDedup()

		assert.Equal(expected, chunkSlice.chunkIDs)
		for j, id := range expected {
			assert.Equal(fmt.Sprintf("k%04d", id), string(chunkSlice.chunkRanges[j].smallest),
				"smallest mismatch at index %d", j)
			assert.Equal(fmt.Sprintf("k%04d_end", id), string(chunkSlice.chunkRanges[j].biggest),
				"biggest mismatch at index %d", j)
			assert.Equal(id+1, chunkSlice.chunkRanges[j].entries,
				"entries mismatch at index %d", j)
		}
	}
}

func TestIsRequestSourceUseTxnFile(t *testing.T) {
	assert := assert.New(t)

	cases := []struct {
		reqSource *util.RequestSource
		whitelist []string
		expected  bool
	}{
		{
			reqSource: &util.RequestSource{RequestSourceInternal: false},
			whitelist: []string{},
			expected:  true,
		},
		{
			reqSource: &util.RequestSource{RequestSourceType: "ddl_modify_column", RequestSourceInternal: true},
			whitelist: []string{"ddl_modify_column"},
			expected:  true,
		},
		{
			reqSource: &util.RequestSource{RequestSourceType: "ddl_modify_column", RequestSourceInternal: true},
			whitelist: []string{"ddl_alter_partition", "ddl_modify_column"},
			expected:  true,
		},
		{
			reqSource: &util.RequestSource{RequestSourceType: "ddl_modify_column", RequestSourceInternal: true},
			whitelist: []string{},
			expected:  false,
		},
		{
			reqSource: &util.RequestSource{RequestSourceType: "ddl_modify_column", RequestSourceInternal: true},
			whitelist: []string{"ddl_alter_partition"},
			expected:  false,
		},
	}

	for _, c := range cases {
		conf := &config.Config{
			TiKVClient: config.TiKVClient{
				TxnFileRequestSourceWhitelist: c.whitelist,
			},
		}
		result := IsRequestSourceUseTxnFile(c.reqSource, conf)
		assert.Equal(c.expected, result, "Expected %v for request source %v with whitelist %v", c.expected, c.reqSource.RequestSourceType, c.whitelist)
	}
}

func TestUseTxnFileExcludesPipelinedTxn(t *testing.T) {
	restore := config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVClient.TxnChunkWriterAddr = "127.0.0.1"
		conf.TiKVClient.TxnFileMinMutationSize = 0
	})
	t.Cleanup(restore)

	txn := newTestTxn(t, 1)
	txn.isPipelined = true
	txn.SetAssertionLevel(kvrpcpb.AssertionLevel_Strict)
	committer := &twoPhaseCommitter{txn: txn.KVTxn}

	useTxnFile, err := committer.useTxnFile(context.Background())

	require.NoError(t, err)
	require.False(t, useTxnFile)
}

func TestUseTxnFileExcludesSharedLockTxn(t *testing.T) {
	// Given
	restore := config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVClient.TxnChunkWriterAddr = "127.0.0.1"
		conf.TiKVClient.TxnFileMinMutationSize = 0
	})
	t.Cleanup(restore)

	txn := newTestTxn(t, 1)
	require.NoError(t, txn.Set([]byte("key"), []byte("value")))
	committer, err := newTwoPhaseCommitter(txn.KVTxn, 1)
	require.NoError(t, err)
	require.NoError(t, committer.initKeysAndMutations(context.Background()))
	committer.hasSharedLocks = true

	// When
	useTxnFile, err := committer.useTxnFile(context.Background())

	// Then
	require.NoError(t, err)
	require.False(t, useTxnFile)
}

func TestUseTxnFileExcludesMutationAssertions(t *testing.T) {
	// Given
	restore := config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVClient.TxnChunkWriterAddr = "127.0.0.1"
		conf.TiKVClient.TxnFileMinMutationSize = 0
	})
	t.Cleanup(restore)

	tests := []struct {
		name           string
		assertionLevel kvrpcpb.AssertionLevel
		flag           tikv.FlagsOp
		want           bool
	}{
		{
			name:           "strict assert exists",
			assertionLevel: kvrpcpb.AssertionLevel_Strict,
			flag:           tikv.SetAssertExist,
			want:           false,
		},
		{
			name:           "strict assert not exists",
			assertionLevel: kvrpcpb.AssertionLevel_Strict,
			flag:           tikv.SetAssertNotExist,
			want:           false,
		},
		{
			name:           "strict without mutation assertion",
			assertionLevel: kvrpcpb.AssertionLevel_Strict,
			want:           true,
		},
		{
			name:           "assertion off",
			assertionLevel: kvrpcpb.AssertionLevel_Off,
			flag:           tikv.SetAssertExist,
			want:           true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Given
			txn := newTestTxn(t, 1)
			txn.SetAssertionLevel(tt.assertionLevel)
			key := []byte("key")
			require.NoError(t, txn.Set(key, []byte("value")))
			if tt.flag != 0 {
				txn.GetMemBuffer().UpdateFlags(key, tt.flag)
			}
			committer, err := newTwoPhaseCommitter(txn.KVTxn, 1)
			require.NoError(t, err)
			require.NoError(t, committer.initKeysAndMutations(context.Background()))

			// When
			useTxnFile, err := committer.useTxnFile(context.Background())

			// Then
			require.NoError(t, err)
			require.Equal(t, tt.want, useTxnFile)
		})
	}
}

// stubKVStore implements kvstore with only GetRegionCache and split-call
// recording backed by the mock PD client. All other methods panic because
// buildTxnFiles does not call them.
type stubKVStore struct {
	regionCache              *locate.RegionCache
	splitRegionsCalls        atomic.Uint32
	splitTxnFileRegionsCalls atomic.Uint32
}

func (s *stubKVStore) GetRegionCache() *locate.RegionCache { return s.regionCache }
func (s *stubKVStore) SplitRegions(_ context.Context, _ [][]byte, _ bool, _ *int64) ([]uint64, error) {
	s.splitRegionsCalls.Add(1)
	panic("unexpected generic split path")
}
func (s *stubKVStore) SplitTxnFileRegions(_ context.Context, _ [][]byte) error {
	s.splitTxnFileRegionsCalls.Add(1)
	return nil
}
func (s *stubKVStore) WaitScatterRegionFinish(_ context.Context, _ uint64, _ int) error {
	panic("not implemented")
}
func (s *stubKVStore) GetTimestampWithRetry(_ *retry.Backoffer, _ string) (uint64, error) {
	panic("not implemented")
}
func (s *stubKVStore) GetOracle() oracle.Oracle                  { panic("not implemented") }
func (s *stubKVStore) CurrentTimestamp(_ string) (uint64, error) { panic("not implemented") }
func (s *stubKVStore) SendReq(_ *retry.Backoffer, _ *tikvrpc.Request, _ locate.RegionVerID, _ time.Duration) (*tikvrpc.Response, error) {
	panic("not implemented")
}
func (s *stubKVStore) GetTiKVClient() client.Client           { panic("not implemented") }
func (s *stubKVStore) GetLockResolver() *txnlock.LockResolver { panic("not implemented") }
func (s *stubKVStore) Ctx() context.Context                   { panic("not implemented") }
func (s *stubKVStore) WaitGroup() *sync.WaitGroup             { panic("not implemented") }
func (s *stubKVStore) TxnLatches() *latch.LatchesScheduler    { panic("not implemented") }
func (s *stubKVStore) GetClusterID() uint64                   { return 0 }
func (s *stubKVStore) IsClose() bool                          { return false }
func (s *stubKVStore) Go(_ func()) error                      { panic("not implemented") }
func (s *stubKVStore) CheckVisibility(_ uint64) error         { panic("not implemented") }

func TestPreSplitTxnFileRegionsUsesDedicatedSplitPath(t *testing.T) {
	// Given
	txn := newTestTxn(t, 1)
	for i := 1; i <= 5; i++ {
		require.NoError(t, txn.Set([]byte(fmt.Sprintf("k%d", i)), []byte("v")))
	}
	committer, err := newTwoPhaseCommitter(txn.KVTxn, 1)
	require.NoError(t, err)
	require.NoError(t, committer.initKeysAndMutations(context.Background()))

	store := &stubKVStore{regionCache: txn.store.cache}
	committer.store = store
	slice := txnChunkSlice{
		chunkIDs: []uint64{1, 2, 3, 4, 5},
		chunkRanges: []txnChunkRange{
			newTxnChunkRange([]byte("k1"), []byte("k1"), 1),
			newTxnChunkRange([]byte("k2"), []byte("k2"), 1),
			newTxnChunkRange([]byte("k3"), []byte("k3"), 1),
			newTxnChunkRange([]byte("k4"), []byte("k4"), 1),
			newTxnChunkRange([]byte("k5"), []byte("k5"), 1),
		},
	}
	committer.txnFileCtx = txnFileCtx{slice: slice}

	// When
	require.NotPanics(t, func() {
		err = committer.preSplitTxnFileRegions(retry.NewBackoffer(context.Background(), 1000))
	})

	// Then
	require.NoError(t, err)
	require.Equal(t, uint32(1), store.splitTxnFileRegionsCalls.Load())
	require.Equal(t, uint32(0), store.splitRegionsCalls.Load())
}

func TestBuildTxnFilesEntryCounting(t *testing.T) {
	require := require.New(t)

	var chunkIDCounter atomic.Uint64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		id := chunkIDCounter.Add(1)
		resp, _ := json.Marshal(map[string]uint64{"chunk_id": id})
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(resp)
	}))
	defer srv.Close()

	// Wire size per entry: 2 (key-len) + 3 (key "kXX") + 1 (op) + 4 (val-len) + 3 (val "vXX") = 13 bytes.
	// Flush condition: len(buf)+entrySize+4 > maxChunkSize, where +4 is the CRC trailer reserved space.
	// maxChunkSize=50: after 3 entries (39 bytes), 39+13+4=56 > 50 → flush; 2 entries: 26+13+4=43 ≤ 50 → fits.
	const maxChunkSize = 50

	origCfg := config.GetGlobalConfig()
	newCfg := *origCfg
	newCfg.TiKVClient.TxnChunkWriterAddr = srv.Listener.Addr().String()
	newCfg.TiKVClient.TxnChunkMaxSize = maxChunkSize
	newCfg.TiKVClient.TxnChunkWriterConcurrency = 4
	config.StoreGlobalConfig(&newCfg)
	defer func() {
		config.StoreGlobalConfig(origCfg)
		once = sync.Once{}
		cli.Store(nil)
		errCli = nil
		scheme = ""
	}()

	once = sync.Once{}
	cli.Store(srv.Client())
	errCli = nil
	scheme = "http://"

	_, _, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(err)
	regionCache := locate.NewRegionCache(pdClient)
	defer regionCache.Close()

	store := &stubKVStore{regionCache: regionCache}

	memDB := unionstore.NewMemDB()
	ops := []kvrpcpb.Op{
		kvrpcpb.Op_Put,
		kvrpcpb.Op_Del,
		kvrpcpb.Op_Insert,
		kvrpcpb.Op_Lock,
		kvrpcpb.Op_CheckNotExists,
		kvrpcpb.Op_Put,
		kvrpcpb.Op_Del,
		kvrpcpb.Op_Insert,
		kvrpcpb.Op_Lock,
	}
	for i, op := range ops {
		key := []byte(fmt.Sprintf("k%02d", i))
		val := []byte(fmt.Sprintf("v%02d", i))
		flags := tikv.KeyFlags(0)
		_ = flags
		_ = op
		require.NoError(memDB.Set(key, val))
	}

	txn := &KVTxn{
		store:   store,
		startTS: 1,
		valid:   true,
		vars:    tikv.DefaultVars,
		us:      unionstore.NewUnionStore(memDB, nil),
	}

	muts := NewPlainMutations(len(ops))
	for i, op := range ops {
		key := []byte(fmt.Sprintf("k%02d", i))
		val := []byte(fmt.Sprintf("v%02d", i))
		muts.Push(op, key, val, false, false, false, false)
	}

	c := &twoPhaseCommitter{
		store:         store,
		txn:           txn,
		startTS:       1,
		regionTxnSize: map[uint64]int{},
	}

	bo := retry.NewBackofferWithVars(context.Background(), 60000, nil)
	require.NoError(c.buildTxnFiles(bo, &muts))

	slice := c.txnFileCtx.slice
	require.Equal(3, slice.Len(), "expected 3 chunks")

	totalEntries := uint64(0)
	for i := 0; i < slice.Len(); i++ {
		totalEntries += slice.chunkRanges[i].entries
	}
	require.Equal(uint64(len(ops)), totalEntries, "total entries must equal mutation count")

	for i := 0; i < slice.Len(); i++ {
		require.Equal(uint64(3), slice.chunkRanges[i].entries,
			"chunk %d should have 3 entries", i)
	}

	opsSeen := make(map[kvrpcpb.Op]bool)
	for i := 0; i < muts.Len(); i++ {
		opsSeen[muts.GetOp(i)] = true
	}
	require.True(opsSeen[kvrpcpb.Op_Put])
	require.True(opsSeen[kvrpcpb.Op_Del])
	require.True(opsSeen[kvrpcpb.Op_Insert])
	require.True(opsSeen[kvrpcpb.Op_Lock])
	require.True(opsSeen[kvrpcpb.Op_CheckNotExists])

	// Allocation slack after an oversized entry must not absorb the next key.
	oversized := NewPlainMutations(2)
	oversized.Push(kvrpcpb.Op_Put, []byte("a"), make([]byte, 1024), false, false, false, false)
	oversized.Push(kvrpcpb.Op_Del, []byte("b"), nil, false, false, false, false)
	c.txnFileCtx.slice = txnChunkSlice{}
	require.NoError(c.buildTxnFiles(bo, &oversized))
	require.Len(c.txnFileCtx.slice.chunkRanges, 2)
	require.Equal(uint64(1), c.txnFileCtx.slice.chunkRanges[0].entries)
}

// Ensure stubKVStore satisfies the kvstore interface at compile time.
var _ kvstore = (*stubKVStore)(nil)

// Ensure the codec used by the test RegionCache returns keyspace ID 0 (codecV1).
var _ apicodec.KeyspaceID = apicodec.NullspaceID
