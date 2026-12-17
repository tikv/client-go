package apicodec

import (
	"slices"
	"sync"
	"testing"

	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikvrpc"
)

func TestParseKeyspaceID(t *testing.T) {
	id, err := ParseKeyspaceID([]byte{'x', 1, 2, 3, 1, 2, 3})
	assert.Nil(t, err)
	assert.Equal(t, KeyspaceID(0x010203), id)

	id, err = ParseKeyspaceID([]byte{'r', 1, 2, 3, 1, 2, 3, 4})
	assert.Nil(t, err)
	assert.Equal(t, KeyspaceID(0x010203), id)

	id, err = ParseKeyspaceID([]byte{'t', 0, 0})
	assert.NotNil(t, err)
	assert.Equal(t, NullspaceID, id)

	id, err = ParseKeyspaceID([]byte{'t', 0, 0, 1, 1, 2, 3})
	assert.NotNil(t, err)
	assert.Equal(t, NullspaceID, id)
}

func TestDecodeKey(t *testing.T) {
	pfx, key, err := DecodeKey([]byte{'r', 1, 2, 3, 1, 2, 3, 4}, kvrpcpb.APIVersion_V2)
	assert.Nil(t, err)
	assert.Equal(t, []byte{'r', 1, 2, 3}, pfx)
	assert.Equal(t, []byte{1, 2, 3, 4}, key)

	pfx, key, err = DecodeKey([]byte{'x', 1, 2, 3, 1, 2, 3, 4}, kvrpcpb.APIVersion_V2)
	assert.Nil(t, err)
	assert.Equal(t, []byte{'x', 1, 2, 3}, pfx)
	assert.Equal(t, []byte{1, 2, 3, 4}, key)

	pfx, key, err = DecodeKey([]byte{'t', 1, 2, 3, 1, 2, 3, 4}, kvrpcpb.APIVersion_V1)
	assert.Nil(t, err)
	assert.Empty(t, pfx)
	assert.Equal(t, []byte{'t', 1, 2, 3, 1, 2, 3, 4}, key)

	pfx, key, err = DecodeKey([]byte{'t', 1, 2, 3, 1, 2, 3, 4}, kvrpcpb.APIVersion_V2)
	assert.NotNil(t, err)
	assert.Empty(t, pfx)
	assert.Empty(t, key)
}

func TestEncodeUnknownRequest(t *testing.T) {
	req := &tikvrpc.Request{
		Type: tikvrpc.CmdStoreSafeTS,
		Req:  &kvrpcpb.StoreSafeTSRequest{},
	}
	c := NewCodecV1(ModeTxn)
	_, err := c.EncodeRequest(req)
	assert.Nil(t, err)
}

func TestCodecListUtilityFunctions(t *testing.T) {
	keyCmp := func(lhs, rhs []byte) int {
		return slices.Compare(lhs, rhs)
	}
	assert.True(t, slices.IsSortedFunc(CodecV2Prefixes(), keyCmp))
	assert.True(t, slices.IsSortedFunc(CodecV1ExcludePrefixes(), keyCmp))
}

func TestEncodeAttachDecodePoolRaceSafe(t *testing.T) {
	cV1 := NewCodecV1(ModeTxn)
	cV2, err := NewCodecV2(ModeTxn, &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 42},
	})
	require.NoError(t, err)

	for _, tc := range []struct {
		name  string
		codec Codec
	}{
		{name: "v1", codec: cV1},
		{name: "v2", codec: cV2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const goroutines = 8
			const iters = 200
			var wg sync.WaitGroup
			wg.Add(goroutines)
			for g := 0; g < goroutines; g++ {
				go func(baseID uint64) {
					defer wg.Done()
					for i := 0; i < iters; i++ {
						orig := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{Key: []byte("k")})
						orig.Context = kvrpcpb.Context{RegionId: baseID + uint64(i)}
						encoded, err := tc.codec.EncodeRequest(orig)
						require.NoError(t, err)
						require.True(t, tikvrpc.AttachContext(encoded, encoded.Context))
						resp := &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{Value: []byte("v")}}
						_, err = tc.codec.DecodeResponse(encoded, resp)
						require.NoError(t, err)
						// Mimics sendReqState reading orig size after DecodeResponse returned encoded to reqPool.
						_ = orig.GetSize()
					}
				}(uint64(g*1000 + 1))
			}
			wg.Wait()
		})
	}
}
