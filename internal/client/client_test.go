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
// https://github.com/pingcap/tidb/tree/cc5e161ac06827589c4966674597c137cc9e809c/store/tikv/client/client_test.go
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

package client

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/opentracing/opentracing-go/mocktracer"
	"github.com/pingcap/kvproto/pkg/coprocessor"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/mpp"
	"github.com/pingcap/kvproto/pkg/tikvpb"
	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/config"
	"github.com/tikv/client-go/v2/internal/apicodec"
	"github.com/tikv/client-go/v2/internal/client/mockserver"
	"github.com/tikv/client-go/v2/internal/logutil"
	"github.com/tikv/client-go/v2/metrics"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/util"
	"github.com/tikv/client-go/v2/util/async"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/metadata"
)

type firstRecvErrTikvClient struct {
	tikvpb.TikvClient
	streamCtx context.Context
	err       error
}

func (c *firstRecvErrTikvClient) CoprocessorStream(ctx context.Context, _ *coprocessor.Request, _ ...grpc.CallOption) (tikvpb.Tikv_CoprocessorStreamClient, error) {
	c.streamCtx = ctx
	return &firstRecvErrCopStream{err: c.err}, nil
}

func (c *firstRecvErrTikvClient) BatchCoprocessor(ctx context.Context, _ *coprocessor.BatchRequest, _ ...grpc.CallOption) (tikvpb.Tikv_BatchCoprocessorClient, error) {
	c.streamCtx = ctx
	return &firstRecvErrBatchCopStream{err: c.err}, nil
}

func (c *firstRecvErrTikvClient) EstablishMPPConnection(ctx context.Context, _ *mpp.EstablishMPPConnectionRequest, _ ...grpc.CallOption) (tikvpb.Tikv_EstablishMPPConnectionClient, error) {
	c.streamCtx = ctx
	return &firstRecvErrMPPStream{err: c.err}, nil
}

type firstRecvErrCopStream struct {
	grpc.ClientStream
	err error
}

func (s *firstRecvErrCopStream) Recv() (*coprocessor.Response, error) {
	return nil, s.err
}

type firstRecvErrBatchCopStream struct {
	grpc.ClientStream
	err error
}

func (s *firstRecvErrBatchCopStream) Recv() (*coprocessor.BatchResponse, error) {
	return nil, s.err
}

type firstRecvErrMPPStream struct {
	grpc.ClientStream
	err error
}

func (s *firstRecvErrMPPStream) Recv() (*mpp.MPPDataPacket, error) {
	return nil, s.err
}

func TestStreamHardTTLForMVMaintenance(t *testing.T) {
	for _, tt := range []struct {
		name      string
		reqSource string
		ctx       context.Context
		want      time.Duration
	}{
		{name: "ordinary request", ctx: context.Background()},
		{name: "other internal request", reqSource: "internal_gc", ctx: util.WithInternalSourceType(context.Background(), "ddl")},
		{name: "MV request source", reqSource: "internal_mview_maintain", ctx: context.Background(), want: 3 * time.Hour},
		{name: "MV request source with task", reqSource: "internal_mview_maintain_refresh", ctx: context.Background(), want: 3 * time.Hour},
		{name: "MV context source", ctx: util.WithInternalSourceType(context.Background(), "mview_maintain"), want: 3 * time.Hour},
		{name: "MV context source with task", reqSource: "external_select", ctx: util.WithInternalSourceAndTaskType(context.Background(), "mview_maintain", "refresh"), want: 3 * time.Hour},
		{name: "similar source names", reqSource: "internal_mview_maintainfoo", ctx: util.WithInternalSourceType(context.Background(), "mview_maintenance")},
	} {
		t.Run(tt.name, func(t *testing.T) {
			req := tikvrpc.NewRequest(tikvrpc.CmdCopStream, &coprocessor.Request{})
			req.RequestSource = tt.reqSource
			require.Equal(t, tt.want, streamHardTTL(tt.ctx, req))
		})
	}
}

func TestStreamFirstRecvErrorClosesLease(t *testing.T) {
	rpcClient := &RPCClient{}
	recvErr := errors.New("first recv failed")
	cases := []struct {
		name string
		req  *tikvrpc.Request
		call func(*firstRecvErrTikvClient, *tikvrpc.Request, *connPool) (*tikvrpc.Response, error)
	}{
		{
			name: "cop stream",
			req:  tikvrpc.NewRequest(tikvrpc.CmdCopStream, &coprocessor.Request{}),
			call: func(client *firstRecvErrTikvClient, req *tikvrpc.Request, connPool *connPool) (*tikvrpc.Response, error) {
				return rpcClient.getCopStreamResponse(context.Background(), client, req, time.Minute, connPool)
			},
		},
		{
			name: "batch cop stream",
			req:  tikvrpc.NewRequest(tikvrpc.CmdBatchCop, &coprocessor.BatchRequest{}),
			call: func(client *firstRecvErrTikvClient, req *tikvrpc.Request, connPool *connPool) (*tikvrpc.Response, error) {
				return rpcClient.getBatchCopStreamResponse(context.Background(), client, req, time.Minute, connPool)
			},
		},
		{
			name: "mpp stream",
			req:  tikvrpc.NewRequest(tikvrpc.CmdMPPConn, &mpp.EstablishMPPConnectionRequest{}),
			call: func(client *firstRecvErrTikvClient, req *tikvrpc.Request, connPool *connPool) (*tikvrpc.Response, error) {
				return rpcClient.getMPPStreamResponse(context.Background(), client, req, time.Minute, connPool)
			},
		},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			client := &firstRecvErrTikvClient{err: recvErr}
			connPool := &connPool{streamTimeout: make(chan *tikvrpc.Lease, 1)}

			resp, err := tt.call(client, tt.req, connPool)

			require.Nil(t, resp)
			require.ErrorContains(t, err, recvErr.Error())
			require.Equal(t, context.Canceled, client.streamCtx.Err())
		})
	}
}

func TestConn(t *testing.T) {
	defer config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVClient.MaxBatchSize = 0
	})()

	client := NewRPCClient()
	defer client.Close()

	addr := "127.0.0.1:6379"
	conn1, err := client.getConnPool(addr, true)
	assert.Nil(t, err)

	conn2, err := client.getConnPool(addr, true)
	assert.Nil(t, err)
	assert.False(t, conn2.Get() == conn1.Get())

	ver := conn2.ver
	assert.Nil(t, client.CloseAddrVer(addr, ver-1))
	_, ok := client.connPools[addr]
	assert.True(t, ok)
	assert.Nil(t, client.CloseAddrVer(addr, ver))
	_, ok = client.connPools[addr]
	assert.False(t, ok)

	conn3, err := client.getConnPool(addr, true)
	assert.Nil(t, err)
	assert.NotNil(t, conn3)
	assert.Equal(t, ver+1, conn3.ver)

	client.Close()
	conn4, err := client.getConnPool(addr, true)
	assert.NotNil(t, err)
	assert.Nil(t, conn4)
}

func TestGetConnAfterClose(t *testing.T) {
	client := NewRPCClient()
	defer client.Close()

	addr := "127.0.0.1:6379"
	connPool, err := client.getConnPool(addr, true)
	assert.Nil(t, err)
	assert.Nil(t, client.CloseAddr(addr))
	conn := connPool.Get()
	state := conn.GetState()
	assert.True(t, state == connectivity.Shutdown)
}

func TestCancelTimeoutRetErr(t *testing.T) {
	req := new(tikvpb.BatchCommandsRequest_Request)
	a := newBatchConn(1, 1, nil)

	ctx, cancel := context.WithCancel(context.TODO())
	cancel()
	_, err := sendBatchRequest(ctx, "", "", a, nil, req, 2*time.Second, 0)
	assert.Equal(t, errors.Cause(err), context.Canceled)

	_, err = sendBatchRequest(context.Background(), "", "", a, nil, req, 0, 0)
	assert.Equal(t, errors.Cause(err), context.DeadlineExceeded)
}

func TestSendRequestCollectsCoprocessorResponseBytes(t *testing.T) {
	server, port := mockserver.StartMockTikvService()
	require.Positive(t, port)
	defer server.Stop()

	handle := func(req *tikvpb.BatchCommandsRequest) (*tikvpb.BatchCommandsResponse, error) {
		ids := req.GetRequestIds()
		require.Len(t, ids, 1)
		return &tikvpb.BatchCommandsResponse{
			RequestIds: ids,
			Responses: []*tikvpb.BatchCommandsResponse_Response{{
				Cmd: &tikvpb.BatchCommandsResponse_Response_Get{Get: &kvrpcpb.GetResponse{
					ExecDetailsV2: &kvrpcpb.ExecDetailsV2{RuV2: &kvrpcpb.RUV2{
						CoprocessorResponseBytes: 13,
						StorageProcessedKeysGet:  7,
					}},
				}},
			}},
		}, nil
	}
	server.OnBatchCommandsRequest.Store(&handle)

	client := NewRPCClient()
	defer client.Close()
	ruDetails := util.NewRUDetails()
	ctx := context.WithValue(context.Background(), util.RUDetailsCtxKey, ruDetails)
	resp, err := client.SendRequest(ctx, server.Addr(), tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{}), 5*time.Second)
	require.NoError(t, err)
	require.NotNil(t, resp)

	drained := ruDetails.DrainRUV2()
	require.NotNil(t, drained)
	require.Equal(t, uint64(13), drained.GetCoprocessorResponseBytes())
	require.Zero(t, drained.GetStorageProcessedKeysGet())
	require.Nil(t, ruDetails.DrainRUV2())
}

func TestSendWhenReconnect(t *testing.T) {
	server, port := mockserver.StartMockTikvService()
	require.True(t, port > 0)
	restoreFn := config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVClient.MaxConcurrencyRequestLimit = 10000
	})

	rpcClient := NewRPCClient()
	defer func() {
		rpcClient.Close()
		restoreFn()
	}()
	addr := server.Addr()
	conn, err := rpcClient.getConnPool(addr, true)
	assert.Nil(t, err)

	// Suppose all connections are re-establishing.
	for _, client := range conn.batchCommandsClients {
		client.lockForRecreate()
	}

	req := tikvrpc.NewRequest(tikvrpc.CmdEmpty, &tikvpb.BatchCommandsEmptyRequest{})
	_, err = rpcClient.SendRequest(context.Background(), addr, req, 5*time.Second)
	require.Regexp(t, "wait recvLoop timeout, timeout:5s.*context deadline exceeded", err.Error())
	server.Stop()
}

// chanClient sends received requests to the channel.
type chanClient struct {
	wg *sync.WaitGroup
	ch chan<- *tikvrpc.Request
}

func (c *chanClient) Close() error {
	return nil
}

func (c *chanClient) CloseAddr(addr string) error {
	return nil
}

func (c *chanClient) SetEventListener(listener ClientEventListener) {}

func (c *chanClient) SendRequest(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
	c.wg.Wait()
	c.ch <- req
	return nil, nil
}

func (c *chanClient) SendRequestAsync(ctx context.Context, addr string, req *tikvrpc.Request, cb async.Callback[*tikvrpc.Response]) {
	go func() {
		c.wg.Wait()
		c.ch <- req
		cb.Schedule(nil, nil)
	}()
}

func TestCollapseResolveLock(t *testing.T) {
	buildResolveLockReq := func(regionID uint64, startTS uint64, commitTS uint64, keys [][]byte, isAsync bool) *tikvrpc.Request {
		region := &metapb.Region{Id: regionID}
		req := tikvrpc.NewRequest(tikvrpc.CmdResolveLock, &kvrpcpb.ResolveLockRequest{
			StartVersion:  startTS,
			CommitVersion: commitTS,
			Keys:          keys,
			IsAsync:       isAsync,
		})
		tikvrpc.SetContextNoAttach(req, region, nil)
		return req
	}
	buildBatchResolveLockReq := func(regionID uint64, txnInfos []*kvrpcpb.TxnInfo) *tikvrpc.Request {
		region := &metapb.Region{Id: regionID}
		req := tikvrpc.NewRequest(tikvrpc.CmdResolveLock, &kvrpcpb.ResolveLockRequest{
			TxnInfos: txnInfos,
		})
		tikvrpc.SetContextNoAttach(req, region, nil)
		return req
	}

	var wg sync.WaitGroup
	reqCh := make(chan *tikvrpc.Request)
	client := reqCollapse{&chanClient{wg: &wg, ch: reqCh}}
	ctx := context.Background()

	// Collapse ResolveLock.
	resolveLockReq := buildResolveLockReq(1, 10, 20, nil, false)
	wg.Add(1)
	go client.SendRequest(ctx, "", resolveLockReq, time.Second)
	go client.SendRequest(ctx, "", resolveLockReq, time.Second)
	time.Sleep(300 * time.Millisecond)
	wg.Done()
	req := <-reqCh
	assert.Equal(t, *req, *resolveLockReq)
	select {
	case <-reqCh:
		assert.Fail(t, "fail to collapse ResolveLock")
	default:
	}

	// Collapse async ResolveLock separately.
	asyncResolveLockReq := buildResolveLockReq(1, 10, 20, nil, true)
	wg.Add(1)
	go client.SendRequest(ctx, "", asyncResolveLockReq, time.Second)
	go client.SendRequest(ctx, "", asyncResolveLockReq, time.Second)
	time.Sleep(300 * time.Millisecond)
	wg.Done()
	req = <-reqCh
	assert.Equal(t, *req, *asyncResolveLockReq)
	select {
	case <-reqCh:
		assert.Fail(t, "fail to collapse async ResolveLock")
	default:
	}

	// Don't collapse sync ResolveLock with async ResolveLock signal.
	wg.Add(1)
	go client.SendRequest(ctx, "", resolveLockReq, time.Second)
	go client.SendRequest(ctx, "", asyncResolveLockReq, time.Second)
	time.Sleep(300 * time.Millisecond)
	wg.Done()
	for i := 0; i < 2; i++ {
		<-reqCh
	}

	// Don't collapse ResolveLockLite.
	resolveLockLiteReq := buildResolveLockReq(1, 10, 20, [][]byte{[]byte("foo")}, false)
	wg.Add(1)
	go client.SendRequest(ctx, "", resolveLockLiteReq, time.Second)
	go client.SendRequest(ctx, "", resolveLockLiteReq, time.Second)
	time.Sleep(300 * time.Millisecond)
	wg.Done()
	for i := 0; i < 2; i++ {
		req := <-reqCh
		assert.Equal(t, *req, *resolveLockLiteReq)
	}

	// Don't collapse BatchResolveLock.
	batchResolveLockReq := buildBatchResolveLockReq(1, []*kvrpcpb.TxnInfo{
		{Txn: 10, Status: 20},
	})
	wg.Add(1)
	go client.SendRequest(ctx, "", batchResolveLockReq, time.Second)
	go client.SendRequest(ctx, "", batchResolveLockReq, time.Second)
	time.Sleep(300 * time.Millisecond)
	wg.Done()
	for i := 0; i < 2; i++ {
		req := <-reqCh
		assert.Equal(t, *req, *batchResolveLockReq)
	}

	// Mixed
	wg.Add(1)
	go client.SendRequest(ctx, "", resolveLockReq, time.Second)
	go client.SendRequest(ctx, "", resolveLockLiteReq, time.Second)
	go client.SendRequest(ctx, "", batchResolveLockReq, time.Second)
	time.Sleep(300 * time.Millisecond)
	wg.Done()
	for i := 0; i < 3; i++ {
		<-reqCh
	}
	select {
	case <-reqCh:
		assert.Fail(t, "unexpected request")
	default:
	}
}

// TestKeyspaceMetadata checks headers received by a real gRPC server, including
// forwarded requests and streams created after replacing a connection pool.
func TestKeyspaceMetadata(t *testing.T) {
	for _, codecCase := range []struct {
		name       string
		apiV2      bool
		keyspaceID uint32
		withCodec  bool
		want       []string
	}{
		{name: "no_codec"},
		{name: "api_v1", withCodec: true},
		{name: "api_v2", withCodec: true, apiV2: true, keyspaceID: 42, want: []string{"42"}},
		{name: "api_v2_default_keyspace", withCodec: true, apiV2: true, want: []string{"0"}},
	} {
		t.Run(codecCase.name, func(t *testing.T) {
			for _, transport := range []string{"unary", "stream", "batch"} {
				t.Run(transport, func(t *testing.T) {
					defer config.UpdateGlobal(func(conf *config.Config) {
						conf.TiKVClient.GrpcConnectionCount = 1
						conf.TiKVClient.MaxBatchSize = 0
						if transport == "batch" {
							conf.TiKVClient.MaxBatchSize = 128
						}
					})()
					server, port := mockserver.StartMockTikvService()
					require.Positive(t, port)
					defer server.Stop()
					received := make(chan metadata.MD, 16)
					server.SetMetaChecker(func(ctx context.Context) error {
						md, _ := metadata.FromIncomingContext(ctx)
						received <- md.Copy()
						return nil
					})

					var opts []Opt
					if codecCase.withCodec {
						codec := apicodec.NewCodecV1(apicodec.ModeTxn)
						if codecCase.apiV2 {
							var err error
							codec, err = apicodec.NewCodecV2(apicodec.ModeTxn, &keyspacepb.KeyspaceMeta{
								Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: codecCase.keyspaceID},
							})
							require.NoError(t, err)
						}
						opts = append(opts, WithCodec(codec))
					}
					client := NewRPCClient(opts...)
					defer client.Close()
					ctx := metadata.AppendToOutgoingContext(context.Background(), "test-header", "preserved")

					for _, replacePool := range []bool{false, true} {
						if replacePool {
							require.NoError(t, client.CloseAddr(server.Addr()))
						}
						for _, host := range []string{"", "127.0.0.1:6666"} {
							for range 2 {
								var req *tikvrpc.Request
								switch transport {
								case "unary":
									req = tikvrpc.NewRequest(tikvrpc.CmdPrewrite, &kvrpcpb.PrewriteRequest{})
								case "stream":
									req = tikvrpc.NewRequest(tikvrpc.CmdBatchCop, &coprocessor.BatchRequest{})
								case "batch":
									req = tikvrpc.NewRequest(tikvrpc.CmdEmpty, &tikvpb.BatchCommandsEmptyRequest{})
								}
								req.ForwardedHost = host
								resp, err := client.SendRequest(ctx, server.Addr(), req, 5*time.Second)
								require.NoError(t, err)
								if transport == "stream" {
									resp.Resp.(*tikvrpc.BatchCopStreamResponse).Close()
								}
							}
							// BatchCommands sends headers once per stream, not once per message.
							wantCalls := 2
							if transport == "batch" {
								wantCalls = 1
							}
							for range wantCalls {
								select {
								case md := <-received:
									require.Equal(t, codecCase.want, md.Get(keyspaceIdMetadataKey))
									if host == "" {
										require.Empty(t, md.Get(forwardMetadataKey))
									} else {
										require.Equal(t, []string{host}, md.Get(forwardMetadataKey))
									}
									if transport == "batch" {
										require.Equal(t, []string{"0"}, md.Get(batchConnIdxMetadataKey))
									} else {
										require.Equal(t, []string{"preserved"}, md.Get("test-header"))
									}
								case <-time.After(5 * time.Second):
									t.Fatal("server did not receive RPC metadata")
								}
							}
							require.Empty(t, received)
						}
					}
				})
			}
		})
	}
}

func TestForwardMetadataByUnaryCall(t *testing.T) {
	server, port := mockserver.StartMockTikvService()
	require.True(t, port > 0)
	defer server.Stop()
	addr := fmt.Sprintf("%s:%d", "127.0.0.1", port)

	// Disable batch.
	defer config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVClient.MaxBatchSize = 0
		conf.TiKVClient.GrpcConnectionCount = 1
	})()
	rpcClient := NewRPCClient()
	defer rpcClient.Close()

	var checkCnt uint64
	// Check no corresponding metadata if ForwardedHost is empty.
	server.SetMetaChecker(func(ctx context.Context) error {
		atomic.AddUint64(&checkCnt, 1)
		// gRPC may set some metadata by default, e.g. "context-type".
		md, ok := metadata.FromIncomingContext(ctx)
		if ok {
			vals := md.Get(forwardMetadataKey)
			assert.Equal(t, len(vals), 0)
		}
		return nil
	})

	// Prewrite represents unary-unary call.
	prewriteReq := tikvrpc.NewRequest(tikvrpc.CmdPrewrite, &kvrpcpb.PrewriteRequest{})
	for i := 0; i < 3; i++ {
		_, err := rpcClient.SendRequest(context.Background(), addr, prewriteReq, 10*time.Second)
		assert.Nil(t, err)
	}
	assert.Equal(t, atomic.LoadUint64(&checkCnt), uint64(3))

	// CopStream represents unary-stream call.
	copStreamReq := tikvrpc.NewRequest(tikvrpc.CmdCopStream, &coprocessor.Request{})
	_, err := rpcClient.SendRequest(context.Background(), addr, copStreamReq, 10*time.Second)
	assert.Nil(t, err)
	assert.Equal(t, atomic.LoadUint64(&checkCnt), uint64(4))

	checkCnt = 0
	forwardedHost := "127.0.0.1:6666"
	// Check the metadata exists.
	server.SetMetaChecker(func(ctx context.Context) error {
		atomic.AddUint64(&checkCnt, 1)
		// gRPC may set some metadata by default, e.g. "context-type".
		md, ok := metadata.FromIncomingContext(ctx)
		assert.True(t, ok)
		vals := md.Get(forwardMetadataKey)
		assert.Equal(t, vals, []string{forwardedHost})
		return nil
	})

	prewriteReq.ForwardedHost = forwardedHost
	for i := 0; i < 3; i++ {
		_, err = rpcClient.SendRequest(context.Background(), addr, prewriteReq, 10*time.Second)
		assert.Nil(t, err)
	}
	// checkCnt should be 3 because we don't use BatchCommands for redirection for now.
	assert.Equal(t, atomic.LoadUint64(&checkCnt), uint64(3))

	copStreamReq.ForwardedHost = forwardedHost
	_, err = rpcClient.SendRequest(context.Background(), addr, copStreamReq, 10*time.Second)
	assert.Nil(t, err)
	assert.Equal(t, atomic.LoadUint64(&checkCnt), uint64(4))
}

func TestForwardMetadataByBatchCommands(t *testing.T) {
	server, port := mockserver.StartMockTikvService()
	require.True(t, port > 0)
	defer server.Stop()
	addr := server.Addr()

	// Enable batch and limit the connection count to 1 so that
	// there is only one BatchCommands stream for each host or forwarded host.
	defer config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVClient.MaxBatchSize = 128
		conf.TiKVClient.GrpcConnectionCount = 1
	})()
	rpcClient := NewRPCClient()
	defer rpcClient.Close()

	var checkCnt uint64
	setCheckHandler := func(forwardedHost string) {
		server.SetMetaChecker(func(ctx context.Context) error {
			atomic.AddUint64(&checkCnt, 1)
			md, ok := metadata.FromIncomingContext(ctx)
			if forwardedHost == "" {
				if ok {
					vals := md.Get(forwardMetadataKey)
					assert.Equal(t, len(vals), 0)
				}
			} else {
				assert.True(t, ok)
				vals := md.Get(forwardMetadataKey)
				assert.Equal(t, vals, []string{forwardedHost})

			}
			return nil
		})
	}

	prewriteReq := tikvrpc.NewRequest(tikvrpc.CmdPrewrite, &kvrpcpb.PrewriteRequest{})
	forwardedHosts := []string{"", "127.0.0.1:6666", "127.0.0.1:7777", "127.0.0.1:8888"}
	for i, forwardedHost := range forwardedHosts {
		setCheckHandler(forwardedHost)
		prewriteReq.ForwardedHost = forwardedHost
		for i := 0; i < 3; i++ {
			_, err := rpcClient.SendRequest(context.Background(), addr, prewriteReq, 10*time.Second)
			assert.Nil(t, err)
		}
		// checkCnt should be i because there is a stream for each forwardedHost.
		assert.Equal(t, atomic.LoadUint64(&checkCnt), 1+uint64(i))
	}

	checkCnt = 0
	// CopStream is a unary-stream call which doesn't support batch.
	copStreamReq := tikvrpc.NewRequest(tikvrpc.CmdCopStream, &coprocessor.Request{})
	// Check no corresponding metadata if forwardedHost is empty.
	setCheckHandler("")
	_, err := rpcClient.SendRequest(context.Background(), addr, copStreamReq, 10*time.Second)
	assert.Nil(t, err)
	assert.Equal(t, atomic.LoadUint64(&checkCnt), uint64(1))

	copStreamReq.ForwardedHost = "127.0.0.1:6666"
	// Check the metadata exists.
	setCheckHandler(copStreamReq.ForwardedHost)
	_, err = rpcClient.SendRequest(context.Background(), addr, copStreamReq, 10*time.Second)
	assert.Nil(t, err)
	assert.Equal(t, atomic.LoadUint64(&checkCnt), uint64(2))
}

func TestBatchCommandsBuilder(t *testing.T) {
	builder := newBatchCommandsBuilder(128)

	// Test no forwarding requests.
	builder.reset()
	req := new(tikvpb.BatchCommandsRequest_Request)
	for i := 0; i < 10; i++ {
		builder.push(&batchCommandsEntry{req: req})
		assert.Equal(t, builder.len(), i+1)
	}
	entryMap := make(map[uint64]*batchCommandsEntry)
	batchedReq, forwardingReqs := builder.buildWithLimit(math.MaxInt64, func(id uint64, e *batchCommandsEntry) {
		entryMap[id] = e
	})
	assert.Equal(t, len(batchedReq.req.GetRequests()), 10)
	assert.Equal(t, len(batchedReq.req.GetRequestIds()), 10)
	assert.Equal(t, len(entryMap), 10)
	for i, id := range batchedReq.req.GetRequestIds() {
		assert.Equal(t, id, uint64(i+1))
		assert.Equal(t, entryMap[id].req, batchedReq.req.GetRequests()[i])
		assert.Nil(t, entryMap[id].batchState.Load())
		assert.Positive(t, entryMap[id].batchSelectedAfterReqArriveNS.Load())
	}
	assert.Equal(t, len(forwardingReqs), 0)
	assert.Equal(t, builder.idAlloc, uint64(10))

	// Test collecting forwarding requests.
	builder.reset()
	forwardedHosts := []string{"", "127.0.0.1:6666", "127.0.0.1:7777", "127.0.0.1:8888"}
	for i := range forwardedHosts {
		for j, host := range forwardedHosts {
			// Each forwarded host has incremental count of requests
			// and interleaves with each other.
			if i <= j {
				builder.push(&batchCommandsEntry{req: req, forwardedHost: host})
			}
		}
	}
	entryMap = make(map[uint64]*batchCommandsEntry)
	batchedReq, forwardingReqs = builder.buildWithLimit(math.MaxInt64, func(id uint64, e *batchCommandsEntry) {
		entryMap[id] = e
	})
	assert.Equal(t, len(batchedReq.req.GetRequests()), 1)
	assert.Equal(t, len(batchedReq.req.GetRequestIds()), 1)
	assert.Equal(t, len(forwardingReqs), 3)
	for i, host := range forwardedHosts[1:] {
		assert.Equal(t, len(forwardingReqs[host].req.GetRequests()), i+2)
		assert.Equal(t, len(forwardingReqs[host].req.GetRequestIds()), i+2)
	}
	assert.Equal(t, int(builder.idAlloc), 20)
	assert.Equal(t, len(entryMap), 10)
	for host, forwardingReq := range forwardingReqs {
		for i, id := range forwardingReq.req.GetRequestIds() {
			assert.Equal(t, entryMap[id].req, forwardingReq.req.GetRequests()[i])
			assert.Equal(t, entryMap[id].forwardedHost, host)
			assert.Nil(t, entryMap[id].batchState.Load())
			assert.Positive(t, entryMap[id].batchSelectedAfterReqArriveNS.Load())
			assert.NotNil(t, forwardingReq.state)
		}
	}

	// Test not collecting canceled requests
	builder.reset()
	entries := []*batchCommandsEntry{
		{canceled: 1, req: req},
		{canceled: 0, req: req},
		{canceled: 1, req: req},
		{canceled: 1, req: req},
		{canceled: 0, req: req},
	}
	for _, entry := range entries {
		builder.push(entry)
	}
	entryMap = make(map[uint64]*batchCommandsEntry)
	batchedReq, forwardingReqs = builder.buildWithLimit(math.MaxInt64, func(id uint64, e *batchCommandsEntry) {
		entryMap[id] = e
	})
	assert.Equal(t, len(batchedReq.req.GetRequests()), 2)
	assert.Equal(t, len(batchedReq.req.GetRequestIds()), 2)
	assert.Equal(t, len(forwardingReqs), 0)
	assert.Equal(t, len(entryMap), 2)
	for i, id := range batchedReq.req.GetRequestIds() {
		assert.Equal(t, entryMap[id].req, batchedReq.req.GetRequests()[i])
		assert.False(t, entryMap[id].isCanceled())
	}

	// Test canceling all requests
	builder.reset()
	entries = entries[:0]
	for i := 0; i < 3; i++ {
		entry := &batchCommandsEntry{req: req, res: make(chan *tikvpb.BatchCommandsResponse_Response, 1)}
		entries = append(entries, entry)
		builder.push(entry)
	}
	err := errors.New("error")
	builder.cancel(err)
	for _, entry := range entries {
		_, ok := <-entry.res
		assert.False(t, ok)
		assert.Equal(t, entry.err, err)
	}

	// Test reset
	builder.reset()
	assert.Equal(t, builder.len(), 0)
	assert.NotNil(t, builder.directGroup.req)
	assert.Nil(t, builder.directGroup.state)
	assert.Len(t, builder.directGroup.req.GetRequests(), 0)
	assert.Len(t, builder.directGroup.req.GetRequestIds(), 0)
	assert.Equal(t, len(builder.forwardingGroups), 0)
	assert.NotEqual(t, builder.idAlloc, 0)
}

func TestBatchRequestTerminalOutcome(t *testing.T) {
	testCases := []struct {
		name    string
		err     error
		outcome batchRequestOutcome
	}{
		{name: "ok", err: nil, outcome: batchRequestOutcomeOK},
		{name: "timeout", err: errors.WithMessage(context.DeadlineExceeded, "wait sendLoop"), outcome: batchRequestOutcomeTimeout},
		{name: "canceled", err: errors.WithStack(context.Canceled), outcome: batchRequestOutcomeCanceled},
		{name: "batch conn closed", err: errors.New("batchConn closed"), outcome: batchRequestOutcomeClosed},
		{name: "batch client closed", err: errors.WithStack(errors.New("batch client closed")), outcome: batchRequestOutcomeClosed},
		{name: "failed", err: errors.New("boom"), outcome: batchRequestOutcomeFailed},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.outcome, batchRequestTerminalOutcome(tc.err))
		})
	}
}

func TestVisitBatchRequestObservations(t *testing.T) {
	type batchRequestObservation struct {
		stage    batchRequestStage
		outcome  batchRequestOutcome
		duration time.Duration
	}
	mustObservations := func(entry *batchCommandsEntry, terminal batchRequestOutcome, now time.Time) []batchRequestObservation {
		t.Helper()
		var observations []batchRequestObservation
		visitBatchRequestObservations(entry, terminal, now, func(stage batchRequestStage, outcome batchRequestOutcome, duration time.Duration) {
			observations = append(observations, batchRequestObservation{stage: stage, outcome: outcome, duration: duration})
		})
		return observations
	}
	newEntry := func(reqArriveAt time.Time, batched, sent, recv time.Duration) *batchCommandsEntry {
		entry := &batchCommandsEntry{reqArriveAt: reqArriveAt}
		if batched > 0 {
			entry.batchSelectedAfterReqArriveNS.Store(max(batched, time.Nanosecond).Nanoseconds())
		}
		if batched > 0 && (sent > 0 || recv > 0) {
			batchState := &batchCommandsRequestState{batchSize: 1, sendStartAt: reqArriveAt.Add(batched)}
			entry.batchState.Store(batchState)
			if sent > 0 {
				batchState.sentAfterSendStartNS.Store(max(sent-batched, time.Nanosecond).Nanoseconds())
			}
			if recv > 0 {
				batchState.firstRespAfterSendStartNS.Store(max(recv-batched, time.Nanosecond).Nanoseconds())
				entry.recvAfterReqArriveNS.Store(max(recv, time.Nanosecond).Nanoseconds())
			}
		} else if recv > 0 {
			entry.recvAfterReqArriveNS.Store(max(recv, time.Nanosecond).Nanoseconds())
		}
		return entry
	}

	start := time.Unix(0, 0)

	require.Equal(t, []batchRequestObservation{
		{stage: batchRequestStageBatchWait, outcome: batchRequestOutcomeTimeout, duration: 25 * time.Millisecond},
	}, mustObservations(newEntry(start, 0, 0, 0), batchRequestOutcomeTimeout, start.Add(25*time.Millisecond)))

	require.Equal(t, []batchRequestObservation{
		{stage: batchRequestStageBatchWait, outcome: batchRequestOutcomeOK, duration: 4 * time.Millisecond},
		{stage: batchRequestStageSendWait, outcome: batchRequestOutcomeCanceled, duration: 7 * time.Millisecond},
	}, mustObservations(newEntry(start, 4*time.Millisecond, 0, 0), batchRequestOutcomeCanceled, start.Add(11*time.Millisecond)))

	require.Equal(t, []batchRequestObservation{
		{stage: batchRequestStageBatchWait, outcome: batchRequestOutcomeOK, duration: 4 * time.Millisecond},
		{stage: batchRequestStageSendWait, outcome: batchRequestOutcomeOK, duration: 1 * time.Millisecond},
		{stage: batchRequestStageRecvWait, outcome: batchRequestOutcomeTimeout, duration: 5 * time.Millisecond},
	}, mustObservations(newEntry(start, 4*time.Millisecond, 5*time.Millisecond, 0), batchRequestOutcomeTimeout, start.Add(10*time.Millisecond)))

	require.Equal(t, []batchRequestObservation{
		{stage: batchRequestStageBatchWait, outcome: batchRequestOutcomeOK, duration: 4 * time.Millisecond},
		{stage: batchRequestStageSendWait, outcome: batchRequestOutcomeOK, duration: 1 * time.Millisecond},
		{stage: batchRequestStageRecvWait, outcome: batchRequestOutcomeOK, duration: 5 * time.Millisecond},
		{stage: batchRequestStageDone, outcome: batchRequestOutcomeOK, duration: 12 * time.Millisecond},
	}, mustObservations(newEntry(start, 4*time.Millisecond, 5*time.Millisecond, 10*time.Millisecond), batchRequestOutcomeOK, start.Add(12*time.Millisecond)))

	require.Equal(t, []batchRequestObservation{
		{stage: batchRequestStageBatchWait, outcome: batchRequestOutcomeOK, duration: 4 * time.Millisecond},
		{stage: batchRequestStageSendWait, outcome: batchRequestOutcomeOK, duration: 1 * time.Millisecond},
		{stage: batchRequestStageRecvWait, outcome: batchRequestOutcomeOK, duration: 5 * time.Millisecond},
	}, mustObservations(newEntry(start, 4*time.Millisecond, 5*time.Millisecond, 10*time.Millisecond), batchRequestOutcomeCanceled, start.Add(12*time.Millisecond)))

	require.Equal(t, []batchRequestObservation{
		{stage: batchRequestStageBatchWait, outcome: batchRequestOutcomeOK, duration: 4 * time.Millisecond},
		{stage: batchRequestStageSendWait, outcome: batchRequestOutcomeOK, duration: 1 * time.Nanosecond},
		{stage: batchRequestStageRecvWait, outcome: batchRequestOutcomeOK, duration: 4*time.Millisecond - 1*time.Nanosecond},
		{stage: batchRequestStageDone, outcome: batchRequestOutcomeOK, duration: 10 * time.Millisecond},
	}, mustObservations(newEntry(start, 4*time.Millisecond, 0, 8*time.Millisecond), batchRequestOutcomeOK, start.Add(10*time.Millisecond)))

	require.Equal(t, []batchRequestObservation{
		{stage: batchRequestStageBatchWait, outcome: batchRequestOutcomeOK, duration: 4 * time.Millisecond},
		{stage: batchRequestStageSendWait, outcome: batchRequestOutcomeOK, duration: 1*time.Millisecond - 1*time.Nanosecond},
		{stage: batchRequestStageRecvWait, outcome: batchRequestOutcomeOK, duration: 1 * time.Nanosecond},
		{stage: batchRequestStageDone, outcome: batchRequestOutcomeOK, duration: 10 * time.Millisecond},
	}, mustObservations(newEntry(start, 4*time.Millisecond, 7*time.Millisecond, 5*time.Millisecond), batchRequestOutcomeOK, start.Add(10*time.Millisecond)))
}

func TestFormatBatchRequestTimeoutReasonNormalizesObservedSentNS(t *testing.T) {
	start := time.Unix(0, 0)

	entry := &batchCommandsEntry{reqArriveAt: start}
	entry.batchSelectedAfterReqArriveNS.Store((4 * time.Millisecond).Nanoseconds())
	entry.batchState.Store(&batchCommandsRequestState{batchSize: 1, sendStartAt: start.Add(4 * time.Millisecond)})
	entry.batchState.Load().firstRespAfterSendStartNS.Store((4 * time.Millisecond).Nanoseconds())
	entry.recvAfterReqArriveNS.Store((8 * time.Millisecond).Nanoseconds())
	require.Equal(t,
		"wait recvLoop timeout, timeout:10ms, EntryProgress{batch:4ms, size:1, send:1ns, ack:4ms, recv:4ms}",
		formatBatchRequestTimeoutReason(entry, 10*time.Millisecond, start.Add(10*time.Millisecond)),
	)

	entry = &batchCommandsEntry{reqArriveAt: start}
	entry.batchSelectedAfterReqArriveNS.Store((4 * time.Millisecond).Nanoseconds())
	entry.batchState.Store(&batchCommandsRequestState{batchSize: 1, sendStartAt: start.Add(4 * time.Millisecond)})
	entry.batchState.Load().sentAfterSendStartNS.Store((3 * time.Millisecond).Nanoseconds())
	entry.batchState.Load().firstRespAfterSendStartNS.Store((1 * time.Millisecond).Nanoseconds())
	entry.recvAfterReqArriveNS.Store((5 * time.Millisecond).Nanoseconds())
	require.Equal(t,
		"wait recvLoop timeout, timeout:10ms, EntryProgress{batch:4ms, size:1, send:1ms, ack:1ns, recv:1ns}",
		formatBatchRequestTimeoutReason(entry, 10*time.Millisecond, start.Add(10*time.Millisecond)),
	)
}

func TestWriteBatchCommandsEntryProgress(t *testing.T) {
	start := time.Unix(0, 0)
	entry := &batchCommandsEntry{reqArriveAt: start}
	require.Equal(t, "EntryProgress{}", writeBatchCommandsEntryProgress(nil, entry, start.Add(10*time.Millisecond)).String())

	entry.batchSelectedAfterReqArriveNS.Store((4 * time.Millisecond).Nanoseconds())
	entry.batchState.Store(&batchCommandsRequestState{batchSize: 1, sendStartAt: start.Add(4 * time.Millisecond)})
	entry.batchState.Load().firstRespAfterSendStartNS.Store((4 * time.Millisecond).Nanoseconds())
	entry.recvAfterReqArriveNS.Store((8 * time.Millisecond).Nanoseconds())
	require.Equal(t,
		"EntryProgress{batch:4ms, size:1, send:1ns, ack:4ms, recv:4ms}",
		writeBatchCommandsEntryProgress(nil, entry, start.Add(10*time.Millisecond)).String(),
	)

	var builder strings.Builder
	builder.WriteString("prefix=")
	require.Equal(t,
		"prefix=EntryProgress{batch:4ms, size:1, send:1ns, ack:4ms, recv:4ms}",
		writeBatchCommandsEntryProgress(&builder, entry, start.Add(10*time.Millisecond)).String(),
	)

	entry = &batchCommandsEntry{reqArriveAt: start}
	entry.requestID.Store(4)
	entry.batchSelectedAfterReqArriveNS.Store((4 * time.Millisecond).Nanoseconds())
	entry.batchState.Store(&batchCommandsRequestState{batchSize: 1, sendStartAt: start.Add(4 * time.Millisecond), stream: &batchCommandsStream{}})
	entry.batchState.Load().stream.maxRespReqID.Store(5)
	require.Equal(t,
		"EntryProgress{batch:4ms, size:1, send:6ms, ack:yes}",
		writeBatchCommandsEntryProgress(nil, entry, start.Add(10*time.Millisecond)).String(),
	)
}

func TestInspectPendingBatchRequests(t *testing.T) {
	now := time.Unix(0, 0).Add(7 * time.Minute)
	stream1 := &batchCommandsStream{}
	stream1.maxRespReqID.Store(5)
	stream2 := &batchCommandsStream{}

	newEntry := func(id uint64, wait time.Duration, batchedAt time.Duration, forwardedHost string, stream *batchCommandsStream) *batchCommandsEntry {
		entry := &batchCommandsEntry{
			reqArriveAt:   now.Add(-wait),
			forwardedHost: forwardedHost,
		}
		entry.requestID.Store(id)
		entry.batchState.Store(&batchCommandsRequestState{batchSize: 1, stream: stream})
		if batchedAt > 0 {
			entry.batchSelectedAfterReqArriveNS.Store(max(batchedAt, time.Nanosecond).Nanoseconds())
			entry.batchState.Load().sendStartAt = entry.reqArriveAt.Add(batchedAt)
		}
		return entry
	}

	client := &batchCommandsClient{}
	client.batched.Store(uint64(1), newEntry(1, 7*time.Minute+30*time.Second, 30*time.Second, "", stream2))
	client.batched.Store(uint64(2), newEntry(2, 5*time.Minute, 3*time.Minute, "store-1", stream1))
	client.batched.Store(uint64(3), newEntry(3, 30*time.Second, 0, "", stream2))
	client.batched.Store(uint64(4), newEntry(4, 4*time.Minute, 2*time.Minute, "store-1", stream1))
	client.batched.Store(uint64(5), newEntry(5, 6*time.Minute, time.Minute, "store-2", stream2))

	stats := client.inspectPendingBatchRequests(now)
	require.NotNil(t, stats.oldestEntry)
	require.Equal(t, uint64(1), stats.oldestID)
	require.Equal(t, 7*time.Minute+30*time.Second, stats.oldestWait)
	require.Equal(t, 5, stats.slowCount)
	require.Equal(t, 3, stats.slowUnconfirmedCount)
	require.Equal(t, 4, stats.hangingCount)
	require.Equal(t, 2, stats.hangingUnconfirmedCount)
}

func TestTraceExecDetails(t *testing.T) {
	assert.Nil(t, buildSpanInfoFromResp(nil))
	assert.Nil(t, buildSpanInfoFromResp(&tikvrpc.Response{}))
	assert.Nil(t, buildSpanInfoFromResp(&tikvrpc.Response{Resp: &kvrpcpb.GetResponse{}}))
	assert.Nil(t, buildSpanInfoFromResp(&tikvrpc.Response{Resp: &kvrpcpb.GetResponse{ExecDetailsV2: &kvrpcpb.ExecDetailsV2{}}}))

	buildSpanInfo := func(details *kvrpcpb.ExecDetailsV2) *spanInfo {
		return buildSpanInfoFromResp(&tikvrpc.Response{Resp: &kvrpcpb.GetResponse{ExecDetailsV2: details}})
	}
	fmtMockTracer := func(tracer *mocktracer.MockTracer) string {
		buf := new(strings.Builder)
		for i, span := range tracer.FinishedSpans() {
			if i > 0 {
				buf.WriteString("\n")
			}
			buf.WriteString("[")
			buf.WriteString(span.StartTime.Format("05.000"))
			buf.WriteString(",")
			buf.WriteString(span.FinishTime.Format("05.000"))
			buf.WriteString("] ")
			buf.WriteString(span.OperationName)
			if span.Tag("async") != nil {
				buf.WriteString("'")
			}
		}
		return buf.String()
	}
	baseTime := time.Date(2022, 1, 1, 0, 0, 0, 0, time.UTC)
	assert.Equal(t, baseTime, (&spanInfo{}).addTo(nil, baseTime))

	for i, tt := range []struct {
		details  *kvrpcpb.ExecDetailsV2
		infoOut  string
		traceOut string
	}{
		{
			&kvrpcpb.ExecDetailsV2{
				TimeDetailV2: &kvrpcpb.TimeDetailV2{TotalRpcWallTimeNs: uint64(time.Second)},
			},
			"tikv.RPC[1s]{ tikv.Wait tikv.Process tikv.Suspend }",
			"[00.000,01.000] tikv.RPC",
		},
		{
			&kvrpcpb.ExecDetailsV2{
				TimeDetailV2: &kvrpcpb.TimeDetailV2{
					TotalRpcWallTimeNs:       uint64(time.Second),
					WaitWallTimeNs:           100000000,
					ProcessWallTimeNs:        500000000,
					ProcessSuspendWallTimeNs: 50000000,
				},
			},
			"tikv.RPC[1s]{ tikv.Wait[100ms] tikv.Process[500ms] tikv.Suspend[50ms] }",
			strings.Join([]string{
				"[00.000,00.100] tikv.Wait",
				"[00.100,00.600] tikv.Process",
				"[00.600,00.650] tikv.Suspend",
				"[00.000,01.000] tikv.RPC",
			}, "\n"),
		},
		{
			&kvrpcpb.ExecDetailsV2{
				TimeDetailV2: &kvrpcpb.TimeDetailV2{
					TotalRpcWallTimeNs:       uint64(time.Second),
					WaitWallTimeNs:           100000000,
					ProcessWallTimeNs:        500000000,
					ProcessSuspendWallTimeNs: 50000000,
				},
				ScanDetailV2: &kvrpcpb.ScanDetailV2{
					GetSnapshotNanos:      uint64(80 * time.Millisecond),
					RocksdbBlockReadNanos: uint64(200 * time.Millisecond),
				},
			},
			"tikv.RPC[1s]{ tikv.Wait[100ms]{ tikv.GetSnapshot[80ms] } tikv.Process[500ms]{ tikv.RocksDBBlockRead[200ms] } tikv.Suspend[50ms] }",
			strings.Join([]string{
				"[00.000,00.080] tikv.GetSnapshot",
				"[00.000,00.100] tikv.Wait",
				"[00.100,00.300] tikv.RocksDBBlockRead",
				"[00.100,00.600] tikv.Process",
				"[00.600,00.650] tikv.Suspend",
				"[00.000,01.000] tikv.RPC",
			}, "\n"),
		},
		{
			// WriteDetail hides RocksDBBlockRead
			&kvrpcpb.ExecDetailsV2{
				TimeDetailV2: &kvrpcpb.TimeDetailV2{
					TotalRpcWallTimeNs:       uint64(time.Second),
					WaitWallTimeNs:           100000000,
					ProcessWallTimeNs:        500000000,
					ProcessSuspendWallTimeNs: 50000000,
				},
				ScanDetailV2: &kvrpcpb.ScanDetailV2{
					GetSnapshotNanos:      uint64(80 * time.Millisecond),
					RocksdbBlockReadNanos: uint64(200 * time.Millisecond),
				},
				WriteDetail: &kvrpcpb.WriteDetail{},
			},
			"tikv.RPC[1s]{ tikv.Wait[100ms]{ tikv.GetSnapshot[80ms] } tikv.Process[500ms] tikv.Suspend[50ms] tikv.AsyncWrite{ tikv.StoreBatchWait tikv.ProposeSendWait tikv.PersistLog'{ tikv.RaftDBWriteWait tikv.RaftDBWriteWAL tikv.RaftDBWriteMemtable } tikv.CommitLog tikv.ApplyBatchWait tikv.ApplyLog{ tikv.ApplyMutexLock tikv.ApplyWriteLeaderWait tikv.ApplyWriteWAL tikv.ApplyWriteMemtable } } }",
			strings.Join([]string{
				"[00.000,00.080] tikv.GetSnapshot",
				"[00.000,00.100] tikv.Wait",
				"[00.100,00.600] tikv.Process",
				"[00.600,00.650] tikv.Suspend",
				"[00.000,01.000] tikv.RPC",
			}, "\n"),
		},
		{
			&kvrpcpb.ExecDetailsV2{
				TimeDetailV2: &kvrpcpb.TimeDetailV2{
					TotalRpcWallTimeNs: uint64(time.Second),
				},
				ScanDetailV2: &kvrpcpb.ScanDetailV2{
					GetSnapshotNanos: uint64(80 * time.Millisecond),
				},
				WriteDetail: &kvrpcpb.WriteDetail{
					StoreBatchWaitNanos:        uint64(10 * time.Millisecond),
					ProposeSendWaitNanos:       uint64(10 * time.Millisecond),
					PersistLogNanos:            uint64(100 * time.Millisecond),
					RaftDbWriteLeaderWaitNanos: uint64(20 * time.Millisecond),
					RaftDbSyncLogNanos:         uint64(30 * time.Millisecond),
					RaftDbWriteMemtableNanos:   uint64(30 * time.Millisecond),
					CommitLogNanos:             uint64(200 * time.Millisecond),
					ApplyBatchWaitNanos:        uint64(20 * time.Millisecond),
					ApplyLogNanos:              uint64(300 * time.Millisecond),
					ApplyMutexLockNanos:        uint64(10 * time.Millisecond),
					ApplyWriteLeaderWaitNanos:  uint64(10 * time.Millisecond),
					ApplyWriteWalNanos:         uint64(80 * time.Millisecond),
					ApplyWriteMemtableNanos:    uint64(50 * time.Millisecond),
				},
			},
			"tikv.RPC[1s]{ tikv.Wait{ tikv.GetSnapshot[80ms] } tikv.Process tikv.Suspend tikv.AsyncWrite{ tikv.StoreBatchWait[10ms] tikv.ProposeSendWait[10ms] tikv.PersistLog'[100ms]{ tikv.RaftDBWriteWait[20ms] tikv.RaftDBWriteWAL[30ms] tikv.RaftDBWriteMemtable[30ms] } tikv.CommitLog[200ms] tikv.ApplyBatchWait[20ms] tikv.ApplyLog[300ms]{ tikv.ApplyMutexLock[10ms] tikv.ApplyWriteLeaderWait[10ms] tikv.ApplyWriteWAL[80ms] tikv.ApplyWriteMemtable[50ms] } } }",
			strings.Join([]string{
				"[00.000,00.080] tikv.GetSnapshot",
				"[00.000,00.080] tikv.Wait",
				"[00.080,00.090] tikv.StoreBatchWait",
				"[00.090,00.100] tikv.ProposeSendWait",
				"[00.100,00.120] tikv.RaftDBWriteWait",
				"[00.120,00.150] tikv.RaftDBWriteWAL",
				"[00.150,00.180] tikv.RaftDBWriteMemtable",
				"[00.100,00.200] tikv.PersistLog'",
				"[00.100,00.300] tikv.CommitLog",
				"[00.300,00.320] tikv.ApplyBatchWait",
				"[00.320,00.330] tikv.ApplyMutexLock",
				"[00.330,00.340] tikv.ApplyWriteLeaderWait",
				"[00.340,00.420] tikv.ApplyWriteWAL",
				"[00.420,00.470] tikv.ApplyWriteMemtable",
				"[00.320,00.620] tikv.ApplyLog",
				"[00.080,00.620] tikv.AsyncWrite",
				"[00.000,01.000] tikv.RPC",
			}, "\n"),
		},
	} {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			info := buildSpanInfo(tt.details)
			assert.Equal(t, tt.infoOut, info.String())
			tracer := mocktracer.New()
			info.addTo(tracer.StartSpan("root"), baseTime)
			assert.Equal(t, tt.traceOut, fmtMockTracer(tracer))
		})
	}
}

func TestBatchClientRecoverAfterServerRestart(t *testing.T) {
	server, port := mockserver.StartMockTikvService()
	require.True(t, port > 0)
	require.True(t, server.IsRunning())
	addr := server.Addr()
	client := NewRPCClient()
	defer func() {
		err := client.Close()
		require.NoError(t, err)
		server.Stop()
	}()

	conn, err := client.getConnPool(addr, true)
	assert.Nil(t, err)
	// send some request, it should be success.
	for i := 0; i < 100; i++ {
		req := &tikvpb.BatchCommandsRequest_Request{Cmd: &tikvpb.BatchCommandsRequest_Request_Coprocessor{Coprocessor: &coprocessor.Request{}}}
		_, err = sendBatchRequest(context.Background(), addr, "", conn.batchConn, nil, req, time.Second*20, 0)
		require.NoError(t, err)
	}

	logutil.BgLogger().Info("stop mock tikv server")
	server.Stop()
	require.False(t, server.IsRunning())

	// send some request, it should be failed since server is down.
	for i := 0; i < 10; i++ {
		req := &tikvpb.BatchCommandsRequest_Request{Cmd: &tikvpb.BatchCommandsRequest_Request_Coprocessor{Coprocessor: &coprocessor.Request{}}}
		_, err = sendBatchRequest(context.Background(), addr, "", conn.batchConn, nil, req, time.Millisecond*100, 0)
		require.Error(t, err)
		time.Sleep(time.Millisecond * time.Duration(rand.Intn(300)))
		grpcConn := conn.Get()
		require.NotNil(t, grpcConn)
		logutil.BgLogger().Info("conn state",
			zap.String("state", grpcConn.GetState().String()),
			zap.Int("idx", i),
			zap.Int("goroutine-count", runtime.NumGoroutine()))
	}

	logutil.BgLogger().Info("restart mock tikv server")
	server.Start(addr)
	require.True(t, server.IsRunning())
	require.Equal(t, addr, server.Addr())

	// Wait batch client to auto reconnect.
	start := time.Now()
	for {
		grpcConn := conn.Get()
		require.NotNil(t, grpcConn)
		var cli *batchCommandsClient
		for i := range conn.batchCommandsClients {
			if conn.batchConn.batchCommandsClients[i].tryLockForSend() {
				cli = conn.batchCommandsClients[i]
				break
			}
		}
		// Wait for the connection to be ready,
		if cli != nil {
			cli.unlockForSend()
			break
		}
		if time.Since(start) > time.Second*10 {
			// It shouldn't take too long for batch_client to reconnect.
			require.Fail(t, "wait batch client reconnect timeout")
		}
		logutil.BgLogger().Info("goroutine count", zap.Int("count", runtime.NumGoroutine()))
		time.Sleep(time.Millisecond * 100)
	}

	// send some request, it should be success again.
	for i := 0; i < 100; i++ {
		req := &tikvpb.BatchCommandsRequest_Request{Cmd: &tikvpb.BatchCommandsRequest_Request_Coprocessor{Coprocessor: &coprocessor.Request{}}}
		_, err = sendBatchRequest(context.Background(), addr, "", conn.batchConn, nil, req, time.Second*20, 0)
		require.NoError(t, err)
	}
}

func TestLimitConcurrency(t *testing.T) {
	re := require.New(t)
	batch := newBatchConn(1, 128, nil)
	{
		batch.reqBuilder.push(&batchCommandsEntry{req: &tikvpb.BatchCommandsRequest_Request{}})
		reqs, _ := batch.reqBuilder.buildWithLimit(1, func(_ uint64, _ *batchCommandsEntry) {})
		re.Len(reqs.req.RequestIds, 1)
		re.Equal(0, batch.reqBuilder.len())
		batch.reqBuilder.reset()
	}

	// highest priority task will be sent immediately, not limited by concurrency
	{
		batch.reqBuilder.push(&batchCommandsEntry{req: &tikvpb.BatchCommandsRequest_Request{}, pri: highTaskPriority})
		batch.reqBuilder.push(&batchCommandsEntry{req: &tikvpb.BatchCommandsRequest_Request{}, pri: highTaskPriority - 1})
		reqs, _ := batch.reqBuilder.buildWithLimit(0, func(_ uint64, _ *batchCommandsEntry) {})
		re.Len(reqs.req.RequestIds, 1)
		batch.reqBuilder.reset()
		re.Equal(1, batch.reqBuilder.len())
	}

	// medium priority tasks are limited by concurrency
	{
		batch.reqBuilder.push(&batchCommandsEntry{req: &tikvpb.BatchCommandsRequest_Request{}})
		batch.reqBuilder.push(&batchCommandsEntry{req: &tikvpb.BatchCommandsRequest_Request{}})
		reqs, _ := batch.reqBuilder.buildWithLimit(2, func(_ uint64, _ *batchCommandsEntry) {})
		re.Len(reqs.req.RequestIds, 2)
		re.Equal(1, batch.reqBuilder.len())
		batch.reqBuilder.reset()
	}

	// the expired tasks should be removed from the queue.
	{
		batch.reqBuilder.push(&batchCommandsEntry{req: &tikvpb.BatchCommandsRequest_Request{}, canceled: 1})
		batch.reqBuilder.push(&batchCommandsEntry{req: &tikvpb.BatchCommandsRequest_Request{}, canceled: 1})
		batch.reqBuilder.reset()
		re.Equal(1, batch.reqBuilder.len())
	}

}

func TestPrioritySentLimit(t *testing.T) {
	re := require.New(t)
	restoreFn := config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVClient.MaxConcurrencyRequestLimit = 2
		conf.TiKVClient.GrpcConnectionCount = 1
	})
	defer restoreFn()

	server, port := mockserver.StartMockTikvService()
	re.Greater(port, 0)
	rpcClient := NewRPCClient()
	defer rpcClient.Close()
	addr := server.Addr()
	wait := sync.WaitGroup{}
	bench := 10
	wait.Add(bench * 2)
	ctx, cancelFn := context.WithTimeout(context.Background(), time.Second*10)
	defer cancelFn()
	sendFn := func(pri uint64, dur *atomic.Int64, qps *atomic.Int64) {
		for i := 0; i < bench; i++ {
			go func() {
				for {
					req := tikvrpc.NewRequest(tikvrpc.CmdEmpty, &tikvpb.BatchCommandsEmptyRequest{})
					req.ResourceControlContext = &kvrpcpb.ResourceControlContext{OverridePriority: pri}
					now := time.Now()
					rpcClient.SendRequest(context.Background(), addr, req, 100*time.Millisecond)
					dur.Add(time.Since(now).Microseconds())
					qps.Add(1)
					select {
					case <-ctx.Done():
						wait.Done()
						return
					default:
					}
				}
			}()
		}
	}

	highDur, mediumDur := atomic.Int64{}, atomic.Int64{}
	highQps, mediumQps := atomic.Int64{}, atomic.Int64{}
	go sendFn(16, &highDur, &highQps)
	go sendFn(8, &mediumDur, &mediumQps)
	wait.Wait()
	re.Less(highDur.Load()/highQps.Load()*2, mediumDur.Load()/mediumQps.Load())
	server.Stop()
}

type testClientEventListener struct {
	healthFeedbackCh chan *kvrpcpb.HealthFeedback
}

func newTestClientEventListener() *testClientEventListener {
	return &testClientEventListener{
		healthFeedbackCh: make(chan *kvrpcpb.HealthFeedback, 100),
	}
}

func (l *testClientEventListener) OnHealthFeedback(feedback *kvrpcpb.HealthFeedback) {
	l.healthFeedbackCh <- feedback
}

func TestBatchClientReceiveHealthFeedback(t *testing.T) {
	server, port := mockserver.StartMockTikvService()
	require.True(t, port > 0)
	require.True(t, server.IsRunning())
	defer server.Stop()
	addr := server.Addr()

	client := NewRPCClient()
	defer client.Close()

	conn, err := client.getConnPool(addr, true)
	assert.NoError(t, err)
	tikvClient := tikvpb.NewTikvClient(conn.Get())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream, err := tikvClient.BatchCommands(ctx)
	assert.NoError(t, err)

	for reqID := uint64(1); reqID <= 3; reqID++ {
		assert.NoError(t, stream.Send(&tikvpb.BatchCommandsRequest{
			Requests: []*tikvpb.BatchCommandsRequest_Request{{
				Cmd: &tikvpb.BatchCommandsRequest_Request_Get{Get: &kvrpcpb.GetRequest{
					Context: &kvrpcpb.Context{},
					Key:     []byte("k"),
					Version: 1,
				}},
			}},
			RequestIds: []uint64{reqID},
		}))
		resp, err := stream.Recv()
		assert.NoError(t, err)
		assert.Equal(t, []uint64{reqID}, resp.GetRequestIds())
		assert.Len(t, resp.GetResponses(), 1)
		assert.Equal(t, uint64(1), resp.GetHealthFeedback().GetStoreId())
		assert.Equal(t, reqID, resp.GetHealthFeedback().GetFeedbackSeqNo())
		assert.Equal(t, int32(1), resp.GetHealthFeedback().GetSlowScore())
	}
	cancel()

	eventListener := newTestClientEventListener()
	client.SetEventListener(eventListener)
	ctx = context.Background()
	resp, err := client.SendRequest(ctx, addr, tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{}), time.Second)
	assert.NoError(t, err)
	assert.NotNil(t, resp.Resp)

	select {
	case feedback := <-eventListener.healthFeedbackCh:
		assert.Equal(t, uint64(1), feedback.GetStoreId())
		assert.Equal(t, int32(1), feedback.GetSlowScore())
	default:
		assert.Fail(t, "health feedback not received")
	}
}

func TestRandomRestartStoreAndForwarding(t *testing.T) {
	store1, port1 := mockserver.StartMockTikvService()
	require.True(t, port1 > 0)
	require.True(t, store1.IsRunning())
	client1 := NewRPCClient()
	store2, port2 := mockserver.StartMockTikvService()
	require.True(t, port2 > 0)
	require.True(t, store2.IsRunning())
	defer func() {
		store1.Stop()
		store2.Stop()
		err := client1.Close()
		require.NoError(t, err)
	}()

	wg := sync.WaitGroup{}
	done := int64(0)
	concurrency := 500
	addr1 := store1.Addr()
	addr2 := store2.Addr()
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			// intermittent stop and start store1 or store2.
			var store *mockserver.MockServer
			if rand.Intn(10) < 9 {
				store = store1
			} else {
				store = store2
			}
			time.Sleep(time.Millisecond * time.Duration(rand.Intn(200)))
			addr := store.Addr()
			store.Stop()
			require.False(t, store.IsRunning())
			time.Sleep(time.Millisecond * time.Duration(rand.Intn(200)))
			store.Start(addr)
			if atomic.LoadInt64(&done) >= int64(concurrency) {
				return
			}
		}
	}()

	conn, err := client1.getConnPool(addr1, true)
	assert.Nil(t, err)
	for j := 0; j < concurrency; j++ {
		wg.Add(1)
		go func() {
			defer func() {
				atomic.AddInt64(&done, 1)
				wg.Done()
			}()
			for i := 0; i < 5000; i++ {
				req := &tikvpb.BatchCommandsRequest_Request{Cmd: &tikvpb.BatchCommandsRequest_Request_Coprocessor{Coprocessor: &coprocessor.Request{}}}
				forwardedHost := ""
				if i%2 != 0 {
					forwardedHost = addr2
				}
				_, err := sendBatchRequest(context.Background(), addr1, forwardedHost, conn.batchConn, nil, req, time.Millisecond*50, 0)
				if err == nil ||
					err.Error() == "EOF" ||
					err.Error() == "rpc error: code = Unavailable desc = error reading from server: EOF" ||
					strings.Contains(err.Error(), "context deadline exceeded") ||
					strings.Contains(err.Error(), "connect: connection refused") ||
					strings.Contains(err.Error(), "no available connections") ||
					strings.Contains(err.Error(), "rpc error: code = Unavailable desc = error reading from server") {
					continue
				}
				require.Fail(t, err.Error(), "unexpected error")
			}
		}()
	}
	wg.Wait()

	for _, cli := range conn.batchCommandsClients {
		require.Equal(t, int64(9223372036854775807), cli.maxConcurrencyRequestLimit.Load())
		require.True(t, cli.available() > 0, fmt.Sprintf("sent: %d", cli.sent.Load()))
		require.True(t, cli.sent.Load() >= 0, fmt.Sprintf("sent: %d", cli.sent.Load()))
	}
}

func TestFastFailRequest(t *testing.T) {
	client := NewRPCClient()
	defer func() {
		err := client.Close()
		require.NoError(t, err)
	}()
	start := time.Now()
	unknownAddr := "127.0.0.1:52027"
	req := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{Key: []byte("key")})
	_, err := client.sendRequest(context.Background(), unknownAddr, req, time.Second*20)
	require.Equal(t, "context deadline exceeded", errors.Cause(err).Error())
	require.True(t, time.Since(start) < time.Second*6) // fast fail when dial target failed.
}

func TestErrConn(t *testing.T) {
	e := errors.New("conn error")
	err1 := &ErrConn{Err: e, Addr: "127.0.0.1", Ver: 10}
	err2 := &ErrConn{Err: e, Addr: "127.0.0.1", Ver: 10}

	e3 := errors.New("conn error 3")
	err3 := &ErrConn{Err: e3}

	err4 := errors.New("not ErrConn")

	assert.True(t, errors.Is(err1, err1))
	assert.True(t, errors.Is(fmt.Errorf("%w", err1), err1))
	assert.False(t, errors.Is(fmt.Errorf("%w", err2), err1)) // err2 != err1
	assert.False(t, errors.Is(fmt.Errorf("%w", err4), err1))

	var errConn *ErrConn
	assert.True(t, errors.As(err1, &errConn))
	assert.Equal(t, "127.0.0.1", errConn.Addr)
	assert.EqualValues(t, 10, errConn.Ver)
	assert.EqualError(t, errConn.Err, "conn error")

	assert.True(t, errors.As(err3, &errConn))
	assert.EqualError(t, e3, "conn error 3")

	assert.False(t, errors.As(err4, &errConn))

	errMsg := errors.New("unknown")
	assert.True(t, errors.As(err1, &errMsg))
	assert.EqualError(t, err1, errMsg.Error())
}

func TestFastFailWhenNoAvailableConn(t *testing.T) {
	server, port := mockserver.StartMockTikvService()
	require.True(t, port > 0)
	require.True(t, server.IsRunning())
	addr := server.Addr()
	client := NewRPCClient()
	defer func() {
		err := client.Close()
		require.NoError(t, err)
		server.Stop()
	}()

	req := &tikvpb.BatchCommandsRequest_Request{Cmd: &tikvpb.BatchCommandsRequest_Request_Coprocessor{Coprocessor: &coprocessor.Request{}}}
	conn, err := client.getConnPool(addr, true)
	assert.Nil(t, err)
	_, err = sendBatchRequest(context.Background(), addr, "", conn.batchConn, nil, req, time.Second, 0)
	require.NoError(t, err)

	for _, c := range conn.batchCommandsClients {
		// mock all client a in recreate.
		c.lockForRecreate()
	}

	req = &tikvpb.BatchCommandsRequest_Request{Cmd: &tikvpb.BatchCommandsRequest_Request_Coprocessor{Coprocessor: &coprocessor.Request{}}}
	start := time.Now()
	timeout := time.Second
	_, err = sendBatchRequest(context.Background(), addr, "", conn.batchConn, nil, req, timeout, 0)
	require.Error(t, err)
	require.Equal(t, "no available connections", err.Error())
	require.Less(t, time.Since(start), timeout)
}

func TestConcurrentCloseConnPanic(t *testing.T) {
	client := NewRPCClient()
	addr := "127.0.0.1:6379"
	_, err := client.getConnPool(addr, true)
	assert.Nil(t, err)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		err := client.Close()
		assert.Nil(t, err)
	}()
	go func() {
		defer wg.Done()
		err := client.CloseAddr(addr)
		assert.Nil(t, err)
	}()
	wg.Wait()
}

func TestBatchPolicy(t *testing.T) {
	t.Run(config.BatchPolicyBasic, func(t *testing.T) {
		trigger, ok := newTurboBatchTriggerFromPolicy(config.BatchPolicyBasic)
		require.True(t, ok)
		require.False(t, trigger.turboWaitTime() > 0)
	})
	t.Run(config.BatchPolicyPositive, func(t *testing.T) {
		trigger, ok := newTurboBatchTriggerFromPolicy(config.BatchPolicyPositive)
		require.True(t, ok)
		require.Equal(t, trigger.turboWaitTime(), 100*time.Microsecond)
		require.True(t, trigger.needFetchMore(time.Hour))
		require.True(t, trigger.needFetchMore(time.Millisecond))
		require.Equal(t, 8, trigger.preferredBatchWaitSize(1, 8))
		require.Equal(t, 8, trigger.preferredBatchWaitSize(1.2, 8))
		require.Equal(t, 8, trigger.preferredBatchWaitSize(1.8, 8))
	})
	t.Run(config.BatchPolicyStandard, func(t *testing.T) {
		trigger, ok := newTurboBatchTriggerFromPolicy(config.BatchPolicyStandard)
		require.True(t, ok)
		require.Equal(t, 1, trigger.preferredBatchWaitSize(1, 8))
		require.Equal(t, 1, trigger.preferredBatchWaitSize(1.2, 8))
		require.Equal(t, 2, trigger.preferredBatchWaitSize(1.8, 8))
		require.Equal(t, trigger.turboWaitTime(), 100*time.Microsecond)
		require.False(t, trigger.needFetchMore(100*time.Microsecond))
		require.False(t, trigger.needFetchMore(80*time.Microsecond))
		require.True(t, trigger.needFetchMore(10*time.Microsecond))
		require.True(t, trigger.needFetchMore(80*time.Microsecond))
		require.False(t, trigger.needFetchMore(90*time.Microsecond))

		for i := 0; i < 50; i++ {
			trigger.needFetchMore(time.Hour)
		}
		require.Less(t, trigger.estArrivalInterval, trigger.maxArrivalInterval)
		for i := 0; i < 8; i++ {
			require.False(t, trigger.needFetchMore(10*time.Microsecond))
		}
		require.True(t, trigger.needFetchMore(10*time.Microsecond))
	})
	t.Run(config.BatchPolicyCustom, func(t *testing.T) {
		trigger, ok := newTurboBatchTriggerFromPolicy(config.BatchPolicyCustom + " {} ")
		require.True(t, ok)
		require.Equal(t, trigger.opts, presetBatchPolicies[config.BatchPolicyBasic])

		trigger, ok = newTurboBatchTriggerFromPolicy(`{"t":0.0001}`)
		require.True(t, ok)
		require.Equal(t, trigger.opts, presetBatchPolicies[config.BatchPolicyPositive])

		trigger, ok = newTurboBatchTriggerFromPolicy(`{"v":1,"t":0.0001,"n":5,"w":0.2,"p":0.8,"q":0.8}`)
		require.True(t, ok)
		require.Equal(t, trigger.opts, presetBatchPolicies[config.BatchPolicyStandard])

		trigger, ok = newTurboBatchTriggerFromPolicy(`{"v":2,"t":0.001,"w":0.2,"p":0.5}`)
		require.True(t, ok)
		require.Equal(t, 2, trigger.preferredBatchWaitSize(1, 8))
		require.Equal(t, 2, trigger.preferredBatchWaitSize(1.2, 8))
		require.Equal(t, trigger.turboWaitTime(), time.Millisecond)
		require.False(t, trigger.needFetchMore(time.Millisecond-time.Microsecond))
		require.False(t, trigger.needFetchMore(time.Millisecond-time.Microsecond))
		require.False(t, trigger.needFetchMore(time.Millisecond-time.Microsecond))
		require.True(t, trigger.needFetchMore(time.Millisecond-time.Microsecond))
		require.False(t, trigger.needFetchMore(time.Millisecond))
	})
	t.Run("invalid", func(t *testing.T) {
		for _, val := range []string{
			"", "invalid", "custom", "custom {x:1}",
		} {
			trigger, ok := newTurboBatchTriggerFromPolicy(val)
			require.False(t, ok)
			require.Equal(t, trigger.opts, presetBatchPolicies[config.DefBatchPolicy])
		}
	})
}

func TestStoreBatchCoprocessorResponseBytes(t *testing.T) {
	server, port := mockserver.StartMockTikvService()
	require.Positive(t, port)
	defer server.Stop()
	client := NewRPCClient()
	defer client.Close()

	details := func(n uint64) *kvrpcpb.ExecDetailsV2 {
		return &kvrpcpb.ExecDetailsV2{RuV2: &kvrpcpb.RUV2{CoprocessorResponseBytes: n}}
	}
	for _, tc := range []struct {
		name     string
		response *coprocessor.Response
		want     uint64
	}{
		{"per task", &coprocessor.Response{ExecDetailsV2: details(3), BatchResponses: []*coprocessor.StoreBatchTaskResponse{
			{ExecDetailsV2: details(5)}, {ExecDetailsV2: details(7)}, {}, {ExecDetailsV2: &kvrpcpb.ExecDetailsV2{}},
		}}, 15},
		{"child only", &coprocessor.Response{BatchResponses: []*coprocessor.StoreBatchTaskResponse{{ExecDetailsV2: details(7)}}}, 7},
		{"merged", &coprocessor.Response{ExecDetailsV2: details(15), BatchResponses: []*coprocessor.StoreBatchTaskResponse{{DataMergedIntoResponse: true}}}, 15},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handle := func(req *tikvpb.BatchCommandsRequest) (*tikvpb.BatchCommandsResponse, error) {
				return &tikvpb.BatchCommandsResponse{
					RequestIds: req.GetRequestIds(),
					Responses: []*tikvpb.BatchCommandsResponse_Response{{
						Cmd: &tikvpb.BatchCommandsResponse_Response_Coprocessor{Coprocessor: tc.response},
					}},
				}, nil
			}
			server.OnBatchCommandsRequest.Store(&handle)
			for _, mode := range []string{"sync", "async"} {
				t.Run(mode, func(t *testing.T) {
					ru := util.NewRUDetails()
					ctx := context.WithValue(context.Background(), util.RUDetailsCtxKey, ru)
					req := tikvrpc.NewRequest(tikvrpc.CmdCop, &coprocessor.Request{})
					if mode == "sync" {
						_, err := client.SendRequest(ctx, server.Addr(), req, 5*time.Second)
						require.NoError(t, err)
					} else {
						loop := async.NewRunLoop()
						client.SendRequestAsync(ctx, server.Addr(), req, async.NewCallback(loop, func(_ *tikvrpc.Response, err error) {
							require.NoError(t, err)
						}))
						loop.Exec(ctx)
					}
					require.Equal(t, tc.want, ru.DrainRUV2().GetCoprocessorResponseBytes())
				})
			}
		})
	}
}

func TestRecycleIdleConnArrayMetric(t *testing.T) {
	defer config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVClient.MaxBatchSize = 8
	})()

	client := NewRPCClient()
	defer client.Close()

	idleAddr, busyAddr := "127.0.0.1:6379", "127.0.0.1:6380"
	idlePool, err := client.getConnPool(idleAddr, true)
	require.NoError(t, err)
	require.NotNil(t, idlePool.batchConn)
	_, err = client.getConnPool(busyAddr, true)
	require.NoError(t, err)

	before := counterValue(t, metrics.TiKVBatchClientRecycledConnCounter)

	// Nothing is idle yet, so nothing is recycled.
	client.recycleIdleConnArray()
	require.Equal(t, before, counterValue(t, metrics.TiKVBatchClientRecycledConnCounter))

	atomic.StoreUint32(&idlePool.batchConn.idle, 1)
	client.recycleIdleConnArray()
	require.Equal(t, before+1, counterValue(t, metrics.TiKVBatchClientRecycledConnCounter))

	client.RLock()
	_, idleExists := client.connPools[idleAddr]
	_, busyExists := client.connPools[busyAddr]
	client.RUnlock()
	require.False(t, idleExists)
	require.True(t, busyExists)
}

func counterValue(t *testing.T, c prometheus.Counter) float64 {
	var m dto.Metric
	require.NoError(t, c.Write(&m))
	return m.GetCounter().GetValue()
}

func TestCloseAddrVerReportsRemovedPool(t *testing.T) {
	defer config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVClient.MaxBatchSize = 0
	})()
	client := NewRPCClient()
	defer client.Close()
	addr := "127.0.0.1:6379"
	pool, err := client.getConnPool(addr, false)
	require.NoError(t, err)

	require.False(t, client.closeAddrVer(addr, pool.ver-1))
	client.RLock()
	current := client.connPools[addr]
	client.RUnlock()
	require.Same(t, pool, current)

	var removed int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if client.closeAddrVer(addr, pool.ver) {
				atomic.AddInt32(&removed, 1)
			}
		}()
	}
	close(start)
	wg.Wait()
	require.EqualValues(t, 1, removed)
	require.False(t, client.closeAddrVer(addr, pool.ver))

	replacement, err := client.getConnPool(addr, false)
	require.NoError(t, err)
	require.Greater(t, replacement.ver, pool.ver)
	require.False(t, client.closeAddrVer(addr, pool.ver))
	require.NoError(t, client.Close())
	require.False(t, client.closeAddrVer(addr, math.MaxUint64))
}
