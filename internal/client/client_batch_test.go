// Copyright 2026 TiKV Authors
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
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/tikvpb"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/config"
	"github.com/tikv/client-go/v2/internal/apicodec"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/util/async"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func TestEncodedBatchCmd_SizeAndMarshalTo(t *testing.T) {
	data := []byte{0x01, 0x02, 0x03, 0x04, 0x05}
	cmd := &encodedBatchCmd{data: &data}

	// Verify Size returns correct length
	require.Equal(t, 5, cmd.Size())

	// Verify MarshalTo copies data correctly
	buf := make([]byte, 5)
	n, err := cmd.MarshalTo(buf)
	require.NoError(t, err)
	require.Equal(t, 5, n)
	require.Equal(t, data, buf)
}

func TestEncodeRequestCmd_Basic(t *testing.T) {
	cmd := &tikvpb.BatchCommandsRequest_Request_Get{
		Get: &kvrpcpb.GetRequest{
			Key: []byte("test-key"),
		},
	}
	batch1 := &tikvpb.BatchCommandsRequest{Requests: []*tikvpb.BatchCommandsRequest_Request{{Cmd: cmd}}}
	batch2 := &tikvpb.BatchCommandsRequest{Requests: []*tikvpb.BatchCommandsRequest_Request{{Cmd: cmd}}}

	err := encodeRequestCmd(batch1.Requests[0])
	require.NoError(t, err)

	// Verify req.Cmd is now a encodedBatchCmd
	_, ok := batch1.Requests[0].Cmd.(*encodedBatchCmd)
	require.True(t, ok, "req.Cmd should be converted to *encodedBatchCmd")

	// Verify two batches have the same size after encoding
	require.Equal(t, batch1.Size(), batch2.Size())

	// Verify marshaled data matches
	data1 := make([]byte, batch1.Size())
	n1, err := batch1.MarshalTo(data1)
	require.NoError(t, err)
	require.Equal(t, batch1.Size(), n1)

	data2 := make([]byte, batch2.Size())
	n2, err := batch2.MarshalTo(data2)
	require.NoError(t, err)
	require.Equal(t, batch2.Size(), n2)

	require.Equal(t, data1, data2)
}

func TestEncodeRequestCmd_PoolReuse(t *testing.T) {
	// Encode cmd of an Empty request
	req1 := &tikvpb.BatchCommandsRequest_Request{
		Cmd: &tikvpb.BatchCommandsRequest_Request_Empty{
			Empty: &tikvpb.BatchCommandsEmptyRequest{},
		},
	}
	err := encodeRequestCmd(req1)
	require.NoError(t, err)

	// Simulate send/reuse cycle
	batchReq := &tikvpb.BatchCommandsRequest{Requests: []*tikvpb.BatchCommandsRequest_Request{req1}}
	reuseRequestData(batchReq)

	// Encode cmd of a Get request
	req2 := &tikvpb.BatchCommandsRequest_Request{
		Cmd: &tikvpb.BatchCommandsRequest_Request_Get{
			Get: &kvrpcpb.GetRequest{
				Key: []byte("test-key"),
			},
		},
	}
	err = encodeRequestCmd(req2)
	require.NoError(t, err)
}

func TestEncodeRequestCmd_AfterPoolReturn(t *testing.T) {
	req := &tikvpb.BatchCommandsRequest_Request{
		Cmd: &tikvpb.BatchCommandsRequest_Request_Empty{
			Empty: &tikvpb.BatchCommandsEmptyRequest{},
		},
	}

	// First encode - should succeed
	err := encodeRequestCmd(req)
	require.NoError(t, err)

	// Simulate send: marshal and return to pool
	batch := &tikvpb.BatchCommandsRequest{Requests: []*tikvpb.BatchCommandsRequest_Request{req}}
	_, err = batch.Marshal()
	require.NoError(t, err)
	reuseRequestData(batch)

	// Second encode on same request - should fail
	err = encodeRequestCmd(req)
	require.Error(t, err)
	require.Contains(t, err.Error(), "already been encoded and sent")
}

func TestReuseRequestData_Basic(t *testing.T) {

	// Normal request
	normalReq := &tikvpb.BatchCommandsRequest_Request{
		Cmd: &tikvpb.BatchCommandsRequest_Request_Empty{
			Empty: &tikvpb.BatchCommandsEmptyRequest{},
		},
	}

	// Encoded request
	encodedReq := &tikvpb.BatchCommandsRequest_Request{
		Cmd: &tikvpb.BatchCommandsRequest_Request_Empty{
			Empty: &tikvpb.BatchCommandsEmptyRequest{},
		},
	}
	err := encodeRequestCmd(encodedReq)
	require.NoError(t, err)

	// Batch with mixed requests
	batch := &tikvpb.BatchCommandsRequest{
		Requests: []*tikvpb.BatchCommandsRequest_Request{normalReq, encodedReq},
	}

	// reuseRequestData should only affect the encoded request
	count := reuseRequestData(batch)
	require.Equal(t, 1, count)
	_, ok := normalReq.Cmd.(*encodedBatchCmd)
	require.False(t, ok, "Normal request should not be converted")
	_, ok = encodedReq.Cmd.(*encodedBatchCmd)
	require.True(t, ok, "Encoded request should remain encoded")
	_, err = encodedReq.Marshal()
	require.Error(t, err, "Marshaling released data should fail")
}

func TestReuseRequestData_DoubleReturn(t *testing.T) {
	req := &tikvpb.BatchCommandsRequest_Request{
		Cmd: &tikvpb.BatchCommandsRequest_Request_Empty{
			Empty: &tikvpb.BatchCommandsEmptyRequest{},
		},
	}

	// Encode the request
	err := encodeRequestCmd(req)
	require.NoError(t, err)

	// First reuse - should succeed and return 1
	batch := &tikvpb.BatchCommandsRequest{Requests: []*tikvpb.BatchCommandsRequest_Request{req}}
	count := reuseRequestData(batch)
	require.Equal(t, 1, count)

	// Verify data is now nil
	encodedCmd := req.Cmd.(*encodedBatchCmd)
	require.Nil(t, encodedCmd.data)

	// Second reuse - should return 0 (nil data is not returned to pool)
	count = reuseRequestData(batch)
	require.Equal(t, 0, count)
}

func TestEncodedMsgDataPool_ConcurrentSafety(t *testing.T) {
	var wg sync.WaitGroup
	errors := make([]error, 50)
	successCount := int32(0)

	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				req := &tikvpb.BatchCommandsRequest_Request{
					Cmd: &tikvpb.BatchCommandsRequest_Request_Empty{
						Empty: &tikvpb.BatchCommandsEmptyRequest{},
					},
				}
				err := encodeRequestCmd(req)
				if err != nil {
					errors[idx] = err
					return
				}

				atomic.AddInt32(&successCount, 1)
				batch := &tikvpb.BatchCommandsRequest{Requests: []*tikvpb.BatchCommandsRequest_Request{req}}
				_, err = batch.Marshal()
				if err != nil {
					errors[idx] = err
					return
				}
				reuseRequestData(batch)
			}
		}(i)
	}

	wg.Wait()
	for _, err := range errors {
		require.NoError(t, err)
	}
	require.Equal(t, int32(5000), successCount)
}

// Let the test drive each stream independently, including sending replies
// after the server has received EOF from the client.
type reconnectServer struct {
	tikvpb.UnimplementedTikvServer
	streams chan *reconnectStream
}

type reconnectStream struct {
	tikvpb.Tikv_BatchCommandsServer
	finish chan error
}

func (s *reconnectServer) BatchCommands(ss tikvpb.Tikv_BatchCommandsServer) error {
	stream := &reconnectStream{ss, make(chan error, 1)}
	select {
	case s.streams <- stream:
	case <-ss.Context().Done():
		return ss.Context().Err()
	}
	select {
	case err := <-stream.finish:
		return err
	case <-ss.Context().Done():
		return ss.Context().Err()
	}
}

// Bound Recv even if the request went to the wrong stream.
func (s *reconnectStream) read(t *testing.T) (*tikvpb.BatchCommandsRequest, error) {
	t.Helper()
	var req *tikvpb.BatchCommandsRequest
	var err error
	done := make(chan struct{})
	go func() {
		req, err = s.Recv()
		close(done)
	}()
	awaitBatch(t, done)
	return req, err
}

func (s *reconnectStream) recv(t *testing.T) uint64 {
	t.Helper()
	req, err := s.read(t)
	require.NoError(t, err)
	require.Len(t, req.RequestIds, 1)
	return req.RequestIds[0]
}

func (s *reconnectStream) expectEOF(t *testing.T) {
	t.Helper()
	_, err := s.read(t)
	require.ErrorIs(t, err, io.EOF)
}

func (s *reconnectStream) reply(t *testing.T, id uint64, reconnect bool) {
	t.Helper()
	require.NoError(t, s.Send(&tikvpb.BatchCommandsResponse{
		RequestIds: []uint64{id},
		Responses: []*tikvpb.BatchCommandsResponse_Response{{
			Cmd: &tikvpb.BatchCommandsResponse_Response_Empty{Empty: &tikvpb.BatchCommandsEmptyResponse{}},
		}},
		GracefulReconnect: reconnect,
	}))
}

type reconnectTest struct {
	client  *RPCClient
	pool    *connPool
	streams <-chan *reconnectStream
}

func newReconnectTest(t *testing.T, connections uint, opts ...grpc.DialOption) *reconnectTest {
	t.Helper()
	return newReconnectTestWithServer(t, connections, grpc.NewServer(), opts...)
}

func newReconnectTestWithServer(t *testing.T, connections uint, srv *grpc.Server, opts ...grpc.DialOption) *reconnectTest {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	streams := make(chan *reconnectStream, 8)
	tikvpb.RegisterTikvServer(srv, &reconnectServer{streams: streams})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	opts = append(opts, grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
		return lis.DialContext(ctx)
	}))
	codec, err := apicodec.NewCodecV2(apicodec.ModeTxn, &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 42},
	})
	require.NoError(t, err)
	client := NewRPCClient(WithCodec(codec), WithGRPCDialOptions(opts...))
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	pool, err := client.getConnPool("batch-test", true, func(cfg *config.TiKVClient) {
		cfg.GrpcConnectionCount = connections
	})
	require.NoError(t, err)
	return &reconnectTest{client, pool, streams}
}

func (r *reconnectTest) send(host string) <-chan error {
	done := make(chan error, 1)
	go func() {
		req := tikvrpc.NewRequest(tikvrpc.CmdEmpty, &tikvpb.BatchCommandsEmptyRequest{})
		req.ForwardedHost = host
		_, err := r.client.SendRequest(context.Background(), r.pool.target, req, batchStreamDrainTimeout+time.Second)
		done <- err
	}()
	return done
}

func (r *reconnectTest) sendAsync(t *testing.T) <-chan error {
	done := make(chan error, 1)
	loop := async.NewRunLoop()
	req := tikvrpc.NewRequest(tikvrpc.CmdEmpty, &tikvpb.BatchCommandsEmptyRequest{})
	r.client.SendRequestAsync(context.Background(), r.pool.target, req,
		async.NewCallback(loop, func(_ *tikvrpc.Response, err error) { done <- err }))
	go func() { _, _ = loop.Exec(t.Context()) }()
	return done
}

// A nil stream means the request is expected to open a new stream.
func (r *reconnectTest) roundTrip(t *testing.T, stream *reconnectStream, host string, reconnect bool) *reconnectStream {
	t.Helper()
	done := r.send(host)
	if stream == nil {
		stream = awaitBatch(t, r.streams)
	}
	stream.reply(t, stream.recv(t), reconnect)
	require.NoError(t, awaitBatch(t, done))
	return stream
}

func (r *reconnectTest) checkIdle(t *testing.T, epoch uint64) {
	t.Helper()
	synctest.Wait()
	require.False(t, r.pool.gracefulInFlight.Load())
	require.Empty(t, r.streams)
	for _, c := range r.pool.batchCommandsClients {
		require.False(t, c.reCreating)
		require.Equal(t, epoch, atomic.LoadUint64(&c.epoch))
		require.Zero(t, c.sent.Load())
		c.batched.Range(func(key, _ any) bool {
			t.Errorf("request %v still pending", key)
			return true
		})
	}
}

func awaitBatch[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for BatchCommands event")
		var zero T
		return zero
	}
}

func TestBatchReconnectEpochMismatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newReconnectTest(t, 1)
		const host = "127.0.0.1:6666"
		directDone := r.send("")
		direct := awaitBatch(t, r.streams)
		direct.recv(t)
		forwardedDone := r.send(host)
		forwarded := awaitBatch(t, r.streams)
		forwarded.recv(t)

		// The forwarded stream advances the shared epoch while the direct request is pending.
		forwarded.finish <- status.Error(codes.Unavailable, "forwarded stream failed")
		require.ErrorContains(t, awaitBatch(t, forwardedDone), "forwarded stream failed")
		nextForwarded := awaitBatch(t, r.streams)
		synctest.Wait()
		require.Empty(t, directDone)

		direct.finish <- status.Error(codes.Unavailable, "direct stream failed")
		require.ErrorContains(t, awaitBatch(t, directDone), "direct stream failed")
		nextDirect := awaitBatch(t, r.streams)
		r.checkIdle(t, 1)

		r.roundTrip(t, nextDirect, "", false)
		r.roundTrip(t, nextForwarded, host, false)
	})
}

func TestBatchGracefulReconnect(t *testing.T) {
	for _, host := range []string{"", "127.0.0.1:6666"} {
		t.Run("forwardedHost="+host, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newReconnectTest(t, 1)
				first := r.send(host)
				old := awaitBatch(t, r.streams)
				id := old.recv(t)
				r.roundTrip(t, old, host, true)

				next := awaitBatch(t, r.streams)
				old.expectEOF(t)
				for _, stream := range []*reconnectStream{old, next} {
					md, _ := metadata.FromIncomingContext(stream.Context())
					require.Equal(t, []string{"0"}, md.Get(batchConnIdxMetadataKey))
					require.Equal(t, []string{"42"}, md.Get(keyspaceIdMetadataKey))
					if host == "" {
						require.Empty(t, md.Get(forwardMetadataKey))
					} else {
						require.Equal(t, []string{host}, md.Get(forwardMetadataKey))
					}
				}

				r.roundTrip(t, next, host, false)
				require.Empty(t, first)
				old.reply(t, id, false)
				old.finish <- nil
				require.NoError(t, awaitBatch(t, first))
				r.checkIdle(t, 0)
			})
		})
	}
}

func TestBatchGracefulReconnectLegacyServer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newReconnectTest(t, 1)
		// A false proto3 bool is omitted on the wire, as on older TiKV versions.
		stream := r.roundTrip(t, nil, "", false)
		r.roundTrip(t, stream, "", false)
		r.checkIdle(t, 0)
	})
}

func TestBatchGracefulReconnectFailPendingRequests(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newReconnectTest(t, 1)
		oldSync := r.send("")
		old := awaitBatch(t, r.streams)
		old.recv(t)
		oldAsync := r.sendAsync(t)
		old.recv(t)
		r.roundTrip(t, old, "", true)
		old.expectEOF(t)

		// Both generations share a forwarded host. Keep requests on both
		// streams pending until the old receive loop exits.
		next := awaitBatch(t, r.streams)
		newSync := r.send("")
		syncID := next.recv(t)
		newAsync := r.sendAsync(t)
		asyncID := next.recv(t)
		old.finish <- status.Error(codes.Unavailable, "old stream failed")
		require.ErrorContains(t, awaitBatch(t, oldSync), "old stream failed")
		require.ErrorContains(t, awaitBatch(t, oldAsync), "old stream failed")
		synctest.Wait()
		require.Empty(t, newSync)
		require.Empty(t, newAsync)
		require.Equal(t, int64(2), r.pool.batchCommandsClients[0].sent.Load())

		next.reply(t, asyncID, false)
		next.reply(t, syncID, false)
		require.NoError(t, awaitBatch(t, newAsync))
		require.NoError(t, awaitBatch(t, newSync))
		r.checkIdle(t, 0)
	})
}

func TestBatchGracefulReconnectCloseClient(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newReconnectTest(t, 1)
		oldPending := r.sendAsync(t)
		old := awaitBatch(t, r.streams)
		old.recv(t)
		r.roundTrip(t, old, "", true)
		old.expectEOF(t)
		next := awaitBatch(t, r.streams)
		newPending := r.sendAsync(t)
		next.recv(t)

		require.NoError(t, r.client.Close())
		require.ErrorContains(t, awaitBatch(t, oldPending), "batch client closed")
		require.ErrorContains(t, awaitBatch(t, newPending), "batch client closed")
		r.checkIdle(t, 0)
	})
}

func TestBatchGracefulReconnectWaitsForSend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newReconnectTest(t, 1)
		trigger := r.send("")
		old := awaitBatch(t, r.streams)
		id := old.recv(t)
		var next *reconnectStream
		r.pool.batchCommandsClients[0].withLock(func() {
			old.reply(t, id, true)
			next = awaitBatch(t, r.streams)
		})
		require.NoError(t, awaitBatch(t, trigger))
		old.expectEOF(t)
		old.finish <- nil
		synctest.Sleep(batchStreamSwitchTimeout)
		r.roundTrip(t, next, "", false)
		r.checkIdle(t, 0)
	})
}

func TestBatchGracefulReconnectStreamQuota(t *testing.T) {
	// Use real time because waiting on a sync.Mutex stops the synctest clock.
	srv := grpc.NewServer(grpc.MaxConcurrentStreams(2))
	forwardOpening := make(chan struct{})
	var opens atomic.Int32
	r := newReconnectTestWithServer(t, 2, srv, grpc.WithStreamInterceptor(func(ctx context.Context, desc *grpc.StreamDesc,
		cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		switch opens.Add(1) {
		case 3:
			// Hold the last slot until the sender takes the lock to open a forwarded stream.
			stream, err := streamer(ctx, desc, cc, method, opts...)
			select {
			case <-forwardOpening:
			case <-t.Context().Done():
			}
			return stream, err
		case 4:
			close(forwardOpening)
		}
		return streamer(ctx, desc, cc, method, opts...)
	}))
	trigger := r.send("")
	old := awaitBatch(t, r.streams)
	id := old.recv(t)
	other := r.roundTrip(t, nil, "", false)
	old.reply(t, id, true)
	require.NoError(t, awaitBatch(t, trigger))
	candidate := awaitBatch(t, r.streams)

	forwardedDone := r.send("127.0.0.1:6666")
	awaitBatch(t, forwardOpening)
	otherDone := r.send("")
	awaitBatch(t, candidate.Context().Done())
	forwarded := awaitBatch(t, r.streams)
	forwarded.reply(t, forwarded.recv(t), false)
	other.reply(t, other.recv(t), false)
	require.NoError(t, awaitBatch(t, forwardedDone))
	require.NoError(t, awaitBatch(t, otherDone))
	r.roundTrip(t, old, "", false)
}

func TestBatchGracefulReconnectTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Keep gRPC's ping enforcement from closing the idle connection first.
		r := newReconnectTest(t, 1, grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: time.Hour}))
		pending := r.send("")
		old := awaitBatch(t, r.streams)
		old.recv(t)
		r.roundTrip(t, old, "", true)
		old.expectEOF(t)
		next := awaitBatch(t, r.streams)

		// Leave the server's send side open past the drain deadline.
		synctest.Wait()
		synctest.Sleep(2*time.Minute - time.Nanosecond)
		require.NoError(t, old.Context().Err())
		require.Empty(t, pending)
		require.True(t, r.pool.gracefulInFlight.Load())
		synctest.Sleep(time.Nanosecond)
		require.ErrorIs(t, old.Context().Err(), context.Canceled)
		require.ErrorIs(t, awaitBatch(t, pending), errBatchStreamDrainTimeout)

		r.roundTrip(t, next, "", false)
		r.checkIdle(t, 0)
	})
}

func TestBatchGracefulReconnectRemoteCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newReconnectTest(t, 1)
		pending := r.send("")
		old := awaitBatch(t, r.streams)
		old.recv(t)
		r.roundTrip(t, old, "", true)
		old.expectEOF(t)
		next := awaitBatch(t, r.streams)

		old.finish <- status.Error(codes.Canceled, "server canceled")
		err := awaitBatch(t, pending)
		require.Equal(t, codes.Canceled, status.Code(err))
		require.ErrorContains(t, err, "server canceled")
		r.roundTrip(t, next, "", false)
		r.checkIdle(t, 0)
	})
}

func TestBatchGracefulReconnectInFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newReconnectTest(t, 2)
		const host = "127.0.0.1:6666"
		// Round robin sends alternate between the two connections.
		trigger := r.send("")
		old := awaitBatch(t, r.streams)
		id := old.recv(t)
		otherDone := r.send("")
		other := awaitBatch(t, r.streams)
		otherID := other.recv(t)
		repeatDone := r.send("")
		repeatID := old.recv(t)
		forwardedDone := r.send(host)
		forwarded := awaitBatch(t, r.streams)
		forwardedID := forwarded.recv(t)

		old.reply(t, id, true)
		require.NoError(t, awaitBatch(t, trigger))
		old.expectEOF(t)
		next := awaitBatch(t, r.streams)
		// Hints on the draining stream, the replacement, and other streams
		// in the pool are all skipped while the old stream is draining.
		old.reply(t, repeatID, true)
		other.reply(t, otherID, true)
		forwarded.reply(t, forwardedID, true)
		r.roundTrip(t, next, "", true)
		for _, done := range []<-chan error{otherDone, repeatDone, forwardedDone} {
			require.NoError(t, awaitBatch(t, done))
		}
		synctest.Wait()
		require.True(t, r.pool.gracefulInFlight.Load())
		require.Empty(t, r.streams)
		old.finish <- nil
		r.checkIdle(t, 0)

		// Skipped hints were not queued. A fresh hint can now trigger a switch.
		r.roundTrip(t, forwarded, host, true)
		forwarded.expectEOF(t)
		awaitBatch(t, r.streams)
		forwarded.finish <- nil
		r.checkIdle(t, 0)
	})
}

func TestBatchGracefulReconnectOpenFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var opens atomic.Int32
		r := newReconnectTest(t, 1, grpc.WithStreamInterceptor(func(ctx context.Context, desc *grpc.StreamDesc,
			cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
			if opens.Add(1) == 2 {
				return nil, status.Error(codes.Unavailable, "failed to open replacement")
			}
			return streamer(ctx, desc, cc, method, opts...)
		}))
		old := r.roundTrip(t, nil, "", true)
		r.checkIdle(t, 0)
		require.Equal(t, int32(2), opens.Load())

		r.roundTrip(t, old, "", true)
		old.expectEOF(t)
		awaitBatch(t, r.streams)
		old.finish <- nil
		r.checkIdle(t, 0)
	})
}

func TestBatchGracefulReconnectWithRecvError(t *testing.T) {
	for _, scenario := range []string{"recreating", "recreated", "client_closed"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				// Pause each replacement after the RPC reaches the server, before
				// the caller can install it. The original stream opens normally.
				graceful, resumeGraceful := context.WithCancel(t.Context())
				defer resumeGraceful()
				hard, resumeHard := context.WithCancel(t.Context())
				defer resumeHard()
				var opens atomic.Int32
				r := newReconnectTest(t, 1, grpc.WithStreamInterceptor(func(ctx context.Context, desc *grpc.StreamDesc,
					cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
					stream, err := streamer(ctx, desc, cc, method, opts...)
					switch opens.Add(1) {
					case 2:
						<-graceful.Done()
					case 3:
						<-hard.Done()
					}
					return stream, err
				}))
				old := r.roundTrip(t, nil, "", true)
				candidate := awaitBatch(t, r.streams)

				// Opening the replacement must not block sends on the old stream.
				r.roundTrip(t, old, "", false)
				synctest.Wait()
				client := r.pool.batchCommandsClients[0]
				original := client.client
				if scenario == "client_closed" {
					require.NoError(t, r.client.Close())
					resumeGraceful()
					r.checkIdle(t, 0)
					require.Same(t, original, client.client)
					require.ErrorIs(t, candidate.Context().Err(), context.Canceled)
					return
				}

				old.finish <- status.Error(codes.Unavailable, "recv failed")
				recreated := awaitBatch(t, r.streams)
				if scenario == "recreated" {
					resumeHard()
				}
				synctest.Wait()
				require.Equal(t, scenario == "recreating", client.reCreating)
				resumeGraceful()
				synctest.Wait()
				require.ErrorIs(t, candidate.Context().Err(), context.Canceled)
				require.Same(t, original, client.client)
				require.False(t, r.pool.gracefulInFlight.Load())
				if scenario == "recreating" {
					resumeHard()
					synctest.Wait()
				}
				r.roundTrip(t, recreated, "", false)
				r.checkIdle(t, 1)
			})
		})
	}
}
