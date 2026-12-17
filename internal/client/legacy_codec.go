// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package client

import (
	"fmt"

	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/mem"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/protoadapt"
)

// legacyCodec copies the legacy proto Codec unmarshaling semantics used in grpc-go < 1.66,
// while implementing encoding.CodecV2 so outbound marshaling can pool large buffers.
// tipb/kvproto rely on receiving an owned []byte in `Unmarshal` (due to sharedBytes),
// so Unmarshal materializes data.BufferSlice into a dedicated []byte.
type legacyCodec struct {
	pool mem.BufferPool
}

var _ encoding.CodecV2 = (*legacyCodec)(nil)

type gogoSizedMarshaler interface {
	Size() int
	MarshalToSizedBuffer([]byte) (int, error)
}

func (c *legacyCodec) Marshal(v any) (mem.BufferSlice, error) {
	if m, ok := v.(gogoSizedMarshaler); ok {
		size := m.Size()
		if size == 0 {
			return nil, nil
		}
		if c.pool != nil && !mem.IsBelowBufferPoolingThreshold(size) {
			buf := c.pool.Get(size)
			b := (*buf)[:size]
			n, err := m.MarshalToSizedBuffer(b)
			if err != nil {
				c.pool.Put(buf)
				return nil, err
			}
			if n == size {
				*buf = b
				return mem.BufferSlice{mem.NewBuffer(buf, c.pool)}, nil
			}
			out := make([]byte, n)
			copy(out, b[size-n:])
			c.pool.Put(buf)
			return mem.BufferSlice{mem.SliceBuffer(out)}, nil
		}
		b := make([]byte, size)
		n, err := m.MarshalToSizedBuffer(b)
		if err != nil {
			return nil, err
		}
		if n != size {
			b = b[size-n:]
		}
		return mem.BufferSlice{mem.SliceBuffer(b)}, nil
	}

	vv := messageV2Of(v)
	if vv == nil {
		return nil, fmt.Errorf("failed to marshal, message is %T, want proto.Message", v)
	}

	data, err := proto.Marshal(vv)
	if err != nil {
		return nil, err
	}
	return mem.BufferSlice{mem.SliceBuffer(data)}, nil
}

func (c *legacyCodec) Unmarshal(data mem.BufferSlice, v any) error {
	raw := data.Materialize()
	if u, ok := v.(interface{ Unmarshal([]byte) error }); ok {
		return u.Unmarshal(raw)
	}
	vv := messageV2Of(v)
	if vv == nil {
		return fmt.Errorf("failed to unmarshal, message is %T, want proto.Message", v)
	}

	return proto.Unmarshal(raw, vv)
}

func messageV2Of(v any) proto.Message {
	switch v := v.(type) {
	case protoadapt.MessageV1:
		return protoadapt.MessageV2Of(v)
	case protoadapt.MessageV2:
		return v
	}

	return nil
}

func (c *legacyCodec) Name() string {
	return "proto"
}
