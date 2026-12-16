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
	"bytes"
	"testing"

	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/tikvpb"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/mem"
)

func TestLegacyCodecV2RoundTrip(t *testing.T) {
	codecs := []struct {
		name  string
		codec *legacyCodec
	}{
		{name: "nop_pool", codec: &legacyCodec{}},
		{name: "default_pool", codec: &legacyCodec{pool: mem.DefaultBufferPool()}},
	}

	msgs := []struct {
		name string
		req  *tikvpb.BatchCommandsRequest
	}{
		{
			name: "empty",
			req:  &tikvpb.BatchCommandsRequest{},
		},
		{
			name: "small",
			req: &tikvpb.BatchCommandsRequest{
				RequestIds: []uint64{1, 2},
				Requests: []*tikvpb.BatchCommandsRequest_Request{
					{
						Cmd: &tikvpb.BatchCommandsRequest_Request_Get{
							Get: &kvrpcpb.GetRequest{
								Key:     []byte("k1"),
								Version: 42,
							},
						},
					},
				},
			},
		},
		{
			name: "large",
			req: &tikvpb.BatchCommandsRequest{
				RequestIds: []uint64{100},
				Requests: []*tikvpb.BatchCommandsRequest_Request{
					{
						Cmd: &tikvpb.BatchCommandsRequest_Request_Get{
							Get: &kvrpcpb.GetRequest{
								Key:     bytes.Repeat([]byte("large-key-"), 300),
								Version: 123456,
							},
						},
					},
				},
			},
		},
	}

	for _, c := range codecs {
		t.Run(c.name, func(t *testing.T) {
			require.Equal(t, "proto", c.codec.Name())
			for _, tc := range msgs {
				t.Run(tc.name, func(t *testing.T) {
					bufSlice, err := c.codec.Marshal(tc.req)
					require.NoError(t, err)
					var got tikvpb.BatchCommandsRequest
					err = c.codec.Unmarshal(bufSlice, &got)
					bufSlice.Free()
					require.NoError(t, err)
					require.Equal(t, tc.req.RequestIds, got.RequestIds)
					require.Len(t, got.Requests, len(tc.req.Requests))
					if len(tc.req.Requests) > 0 {
						require.Equal(t, tc.req.Requests[0].GetGet().Key, got.Requests[0].GetGet().Key)
						require.Equal(t, tc.req.Requests[0].GetGet().Version, got.Requests[0].GetGet().Version)
					}
				})
			}

			resp := &tikvpb.BatchCommandsResponse{
				RequestIds: []uint64{7},
				Responses: []*tikvpb.BatchCommandsResponse_Response{
					{
						Cmd: &tikvpb.BatchCommandsResponse_Response_Get{
							Get: &kvrpcpb.GetResponse{
								Value: bytes.Repeat([]byte("val"), 1024),
							},
						},
					},
				},
			}
			bufSlice, err := c.codec.Marshal(resp)
			require.NoError(t, err)
			var gotResp tikvpb.BatchCommandsResponse
			err = c.codec.Unmarshal(bufSlice, &gotResp)
			bufSlice.Free()
			require.NoError(t, err)
			require.Equal(t, resp.RequestIds, gotResp.RequestIds)
			require.Equal(t, resp.Responses[0].GetGet().Value, gotResp.Responses[0].GetGet().Value)
		})
	}
}
