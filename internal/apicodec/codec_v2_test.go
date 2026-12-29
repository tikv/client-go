package apicodec

import (
	"math"
	"testing"

	"github.com/pingcap/kvproto/pkg/coprocessor"
	"github.com/pingcap/kvproto/pkg/errorpb"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/mpp"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/util/codec"
)

var (
	testKeyspaceID = uint32(4242)
	// Keys below are ordered as following:
	// beforePrefix, keyspacePrefix, insideLeft, insideRight, keyspaceEndKey, afterEndKey
	// where valid keyspace range is [keyspacePrefix, keyspaceEndKey)
	prevKeyspacePrefix = []byte{'r', 0, 16, 145}
	keyspacePrefix     = []byte{'r', 0, 16, 146}
	keyspaceEndKey     = []byte{'r', 0, 16, 147}
	beforePrefix       = []byte{'r', 0, 0, 1}
	afterEndKey        = []byte{'r', 1, 0, 0}
	insideLeft         = []byte{'r', 0, 16, 146, 100}
	insideRight        = []byte{'r', 0, 16, 146, 200}
)

type testCodecV2Suite struct {
	suite.Suite
	codec *codecV2
}

func TestCodecV2(t *testing.T) {
	suite.Run(t, new(testCodecV2Suite))
}

func (suite *testCodecV2Suite) SetupSuite() {
	testKeyspaceMeta := keyspacepb.KeyspaceMeta{
		Id: testKeyspaceID,
	}
	codec, err := NewCodecV2(ModeRaw, &testKeyspaceMeta)
	suite.NoError(err)
	suite.Equal(keyspacePrefix, codec.GetKeyspace())
	suite.codec = codec.(*codecV2)
}

func (suite *testCodecV2Suite) TestEncodeRequest() {
	re := suite.Require()
	req := &tikvrpc.Request{
		Type: tikvrpc.CmdRawGet,
		Req: &kvrpcpb.RawGetRequest{
			Key: []byte("key"),
		},
	}
	req.ApiVersion = kvrpcpb.APIVersion_V2

	r, err := suite.codec.EncodeRequest(req)
	re.NoError(err)
	re.Equal(append(keyspacePrefix, []byte("key")...), r.RawGet().Key)

	r, err = suite.codec.EncodeRequest(req)
	re.NoError(err)
	re.Equal(append(keyspacePrefix, []byte("key")...), r.RawGet().Key)
}

func (suite *testCodecV2Suite) TestEncodePessimisticLockUpgrade() {
	re := suite.Require()
	req := &tikvrpc.Request{
		Type: tikvrpc.CmdPessimisticLock,
		Req: &kvrpcpb.PessimisticLockRequest{
			IsSharedLockUpgrade: true,
			PrimaryLock:         []byte("primary"),
			Mutations:           []*kvrpcpb.Mutation{{Op: kvrpcpb.Op_PessimisticLock, Key: []byte("secondary")}},
		},
	}
	encoded, err := suite.codec.EncodeRequest(req)
	re.NoError(err)
	lock := encoded.PessimisticLock()
	re.True(lock.IsSharedLockUpgrade)
	re.Equal(append(keyspacePrefix, []byte("primary")...), lock.PrimaryLock)
	re.Equal([]*kvrpcpb.Mutation{{Op: kvrpcpb.Op_PessimisticLock, Key: append(keyspacePrefix, []byte("secondary")...)}}, lock.Mutations)
}

func (suite *testCodecV2Suite) TestEncodeV2KeyRanges() {
	re := suite.Require()
	keyRanges := []*kvrpcpb.KeyRange{
		{
			StartKey: []byte{},
			EndKey:   []byte{},
		},
		{
			StartKey: []byte{},
			EndKey:   []byte{'z'},
		},
		{
			StartKey: []byte{'a'},
			EndKey:   []byte{},
		},
		{
			StartKey: []byte{'a'},
			EndKey:   []byte{'z'},
		},
	}
	expect := []*kvrpcpb.KeyRange{
		{
			StartKey: keyspacePrefix,
			EndKey:   keyspaceEndKey,
		},
		{
			StartKey: keyspacePrefix,
			EndKey:   append(keyspacePrefix, 'z'),
		},
		{
			StartKey: append(keyspacePrefix, 'a'),
			EndKey:   keyspaceEndKey,
		},
		{
			StartKey: append(keyspacePrefix, 'a'),
			EndKey:   append(keyspacePrefix, 'z'),
		},
	}

	encodedKeyRanges := suite.codec.encodeKeyRanges(keyRanges)
	re.Equal(expect, encodedKeyRanges)
}

func (suite *testCodecV2Suite) TestNewCodecV2() {
	re := suite.Require()
	testCases := []struct {
		mode           Mode
		keyspaceID     uint32
		shouldErr      bool
		expectedPrefix []byte
		expectedEnd    []byte
	}{
		{
			mode: ModeRaw,
			// A too large keyspaceID should result in error.
			keyspaceID: math.MaxUint32,
			shouldErr:  true,
		},
		{
			// Bad mode should result in error.
			mode:       Mode(99),
			keyspaceID: DefaultKeyspaceID,
			shouldErr:  true,
		},
		{
			mode:           ModeRaw,
			keyspaceID:     1<<24 - 2,
			expectedPrefix: []byte{'r', 255, 255, 254},
			expectedEnd:    []byte{'r', 255, 255, 255},
		},
		{
			// EndKey should be able to carry over increment from lower byte.
			mode:           ModeTxn,
			keyspaceID:     1<<8 - 1,
			expectedPrefix: []byte{'x', 0, 0, 255},
			expectedEnd:    []byte{'x', 0, 1, 0},
		},
		{
			// EndKey should be able to carry over increment from lower byte.
			mode:           ModeTxn,
			keyspaceID:     1<<16 - 1,
			expectedPrefix: []byte{'x', 0, 255, 255},
			expectedEnd:    []byte{'x', 1, 0, 0},
		},
		{
			// If prefix is the last keyspace, then end should change the mode byte.
			mode:           ModeRaw,
			keyspaceID:     1<<24 - 1,
			expectedPrefix: []byte{'r', 255, 255, 255},
			expectedEnd:    []byte{'s', 0, 0, 0},
		},
	}
	for _, testCase := range testCases {

		keyspaceMeta := &keyspacepb.KeyspaceMeta{Id: testCase.keyspaceID}
		if testCase.shouldErr {
			_, err := NewCodecV2(testCase.mode, keyspaceMeta)
			re.Error(err)
			continue
		}
		codec, err := NewCodecV2(testCase.mode, keyspaceMeta)
		re.NoError(err)

		v2Codec, ok := codec.(*codecV2)
		re.True(ok)
		re.Equal(keyspaceMeta, v2Codec.keyspaceMeta)
		re.Equal(testCase.expectedPrefix, v2Codec.prefix)
		re.Equal(testCase.expectedEnd, v2Codec.endKey)
	}
}

func (suite *testCodecV2Suite) TestDecodeEpochNotMatch() {
	re := suite.Require()
	codec := suite.codec
	regionErr := &errorpb.Error{
		EpochNotMatch: &errorpb.EpochNotMatch{
			CurrentRegions: []*metapb.Region{
				{
					// Region 1:
					// keyspace range:	------[------)------
					// region range:	------[------)------
					// after decode:	------[------)------
					Id:       1,
					StartKey: codec.memCodec.encodeKey(keyspacePrefix),
					EndKey:   codec.memCodec.encodeKey(keyspaceEndKey),
				},
				{
					// Region 2:
					// keyspace range:	------[------)------
					// region range:	---[-------------)--
					// after decode:	------[------)------
					Id:       2,
					StartKey: codec.memCodec.encodeKey(beforePrefix),
					EndKey:   codec.memCodec.encodeKey(afterEndKey),
				},
				{
					// Region 3:
					// keyspace range:	------[------)------
					// region range:	---[----)-----------
					// after decode:	------[-)-----------
					Id:       3,
					StartKey: codec.memCodec.encodeKey(beforePrefix),
					EndKey:   codec.memCodec.encodeKey(insideLeft),
				},
				{
					// Region 4:
					// keyspace range:	------[------)------
					// region range:	--------[--)--------
					// after decode:	      --[--)--
					Id:       4,
					StartKey: codec.memCodec.encodeKey(insideLeft),
					EndKey:   codec.memCodec.encodeKey(insideRight),
				},
				{
					// Region 5:
					// keyspace range:	------[------)------
					// region range:	---[--)-------------
					// after decode:	StartKey out of bound, should be removed.
					Id:       5,
					StartKey: codec.memCodec.encodeKey(beforePrefix),
					EndKey:   codec.memCodec.encodeKey(keyspacePrefix),
				},
				{
					// Region 6:
					// keyspace range:	------[------)------
					// region range:	-------------[--)---
					// after decode:	EndKey out of bound, should be removed.
					Id:       6,
					StartKey: codec.memCodec.encodeKey(keyspaceEndKey),
					EndKey:   codec.memCodec.encodeKey(afterEndKey),
				},
			},
		},
	}

	expected := &errorpb.Error{
		EpochNotMatch: &errorpb.EpochNotMatch{
			CurrentRegions: []*metapb.Region{
				{
					Id:       1,
					StartKey: []byte{},
					EndKey:   []byte{},
				},
				{
					Id:       2,
					StartKey: []byte{},
					EndKey:   []byte{},
				},
				{
					Id:       3,
					StartKey: []byte{},
					EndKey:   insideLeft[len(keyspacePrefix):],
				},
				{
					Id:       4,
					StartKey: insideLeft[len(keyspacePrefix):],
					EndKey:   insideRight[len(keyspacePrefix):],
				},
				// Region 5 should be removed.
				// Region 6 should be removed.
			},
		},
	}

	result, err := codec.decodeRegionError(regionErr)
	re.NoError(err)
	for i := range result.EpochNotMatch.CurrentRegions {
		re.Equal(expected.EpochNotMatch.CurrentRegions[i], result.EpochNotMatch.CurrentRegions[i], "index: %d", i)
	}
}

func (suite *testCodecV2Suite) TestGetKeyspaceID() {
	suite.Equal(KeyspaceID(testKeyspaceID), suite.codec.GetKeyspaceID())
}

func (suite *testCodecV2Suite) TestEncodeMPPRequest() {
	req, err := suite.codec.EncodeRequest(&tikvrpc.Request{
		Type: tikvrpc.CmdMPPTask,
		Req: &mpp.DispatchTaskRequest{
			Meta: &mpp.TaskMeta{},
			Regions: []*coprocessor.RegionInfo{
				{
					Ranges: []*coprocessor.KeyRange{{Start: []byte("a"), End: []byte("b")}},
				},
			},
		},
	})
	suite.Nil(err)
	task, ok := req.Req.(*mpp.DispatchTaskRequest)
	suite.True(ok)
	suite.Equal(task.Meta.KeyspaceId, testKeyspaceID)
	suite.Equal(task.Meta.ApiVersion, kvrpcpb.APIVersion_V2)
	suite.Equal(task.Regions[0].Ranges[0].Start, suite.codec.EncodeKey([]byte("a")))
	suite.Equal(task.Regions[0].Ranges[0].End, suite.codec.EncodeKey([]byte("b")))
}

func (suite *testCodecV2Suite) TestDecodeBucketKeys() {
	encodeWithPrefix := func(prefix, key []byte) []byte {
		return codec.EncodeBytes(nil, append(prefix, key...))
	}

	bucketKeys := [][]byte{
		encodeWithPrefix(prevKeyspacePrefix, []byte("a")),
		encodeWithPrefix(prevKeyspacePrefix, []byte("b")),
		encodeWithPrefix(prevKeyspacePrefix, []byte("c")),
		suite.codec.EncodeRegionKey([]byte("a")),
		suite.codec.EncodeRegionKey([]byte("b")),
		suite.codec.EncodeRegionKey([]byte("c")),
		encodeWithPrefix(keyspaceEndKey, []byte("")),
		encodeWithPrefix(keyspaceEndKey, []byte("a")),
		encodeWithPrefix(keyspaceEndKey, []byte("b")),
		encodeWithPrefix(keyspaceEndKey, []byte("c")),
	}
	keys, err := suite.codec.DecodeBucketKeys(bucketKeys)
	suite.Nil(err)
	suite.Equal([][]byte{
		{},
		[]byte("a"),
		[]byte("b"),
		[]byte("c"),
		{},
	}, keys)

	bucketKeys = [][]byte{
		encodeWithPrefix(prevKeyspacePrefix, []byte("a")),
		encodeWithPrefix(prevKeyspacePrefix, []byte("b")),
		encodeWithPrefix(prevKeyspacePrefix, []byte("c")),
		suite.codec.EncodeRegionKey([]byte("")),
		suite.codec.EncodeRegionKey([]byte("a")),
		suite.codec.EncodeRegionKey([]byte("b")),
		suite.codec.EncodeRegionKey([]byte("c")),
		{},
	}
	keys, err = suite.codec.DecodeBucketKeys(bucketKeys)
	suite.Nil(err)
	suite.Equal([][]byte{
		{},
		[]byte("a"),
		[]byte("b"),
		[]byte("c"),
		{},
	}, keys)

	bucketKeys = [][]byte{
		{},
		encodeWithPrefix(prevKeyspacePrefix, []byte("a")),
		encodeWithPrefix(prevKeyspacePrefix, []byte("b")),
		encodeWithPrefix(prevKeyspacePrefix, []byte("c")),
		suite.codec.EncodeRegionKey([]byte("")),
		suite.codec.EncodeRegionKey([]byte("a")),
		suite.codec.EncodeRegionKey([]byte("b")),
		suite.codec.EncodeRegionKey([]byte("c")),
		{},
	}
	keys, err = suite.codec.DecodeBucketKeys(bucketKeys)
	suite.Nil(err)
	suite.Equal([][]byte{
		{},
		[]byte("a"),
		[]byte("b"),
		[]byte("c"),
		{},
	}, keys)
}

func (suite *testCodecV2Suite) TestDecodeResponseStoreBatchAndSplitRegion() {
	makeRegionError := func(key, start, end []byte) *errorpb.Error {
		encodedStart, encodedEnd := suite.codec.EncodeRegionRange(start, end)
		return &errorpb.Error{
			KeyNotInRegion: &errorpb.KeyNotInRegion{
				Key:      suite.codec.EncodeKey(key),
				StartKey: encodedStart,
				EndKey:   encodedEnd,
			},
		}
	}

	tests := []struct {
		name     string
		req      *tikvrpc.Request
		resp     *tikvrpc.Response
		validate func(*require.Assertions, *tikvrpc.Response)
	}{
		{
			name: "CmdCopStoreBatchLock",
			req: &tikvrpc.Request{
				Type: tikvrpc.CmdCop,
				Req:  &coprocessor.Request{},
			},
			resp: &tikvrpc.Response{
				Resp: &coprocessor.Response{
					BatchResponses: []*coprocessor.StoreBatchTaskResponse{
						{
							Locked: &kvrpcpb.LockInfo{
								Key:         suite.codec.EncodeKey([]byte("batch-lock-key")),
								PrimaryLock: suite.codec.EncodeKey([]byte("batch-primary")),
								Secondaries: [][]byte{suite.codec.EncodeKey([]byte("batch-secondary"))},
							},
						},
					},
				},
			},
			validate: func(re *require.Assertions, decoded *tikvrpc.Response) {
				resp := decoded.Resp.(*coprocessor.Response)
				re.Len(resp.BatchResponses, 1)
				lock := resp.BatchResponses[0].Locked
				re.Equal([]byte("batch-lock-key"), lock.Key)
				re.Equal([]byte("batch-primary"), lock.PrimaryLock)
				re.Equal([][]byte{[]byte("batch-secondary")}, lock.Secondaries)

				// A decoded lock must round-trip through request encoding, e.g. when
				// the lock's primary is fed back into a CheckTxnStatus request.
				checkTxnStatusReq, err := suite.codec.EncodeRequest(&tikvrpc.Request{
					Type: tikvrpc.CmdCheckTxnStatus,
					Req: &kvrpcpb.CheckTxnStatusRequest{
						PrimaryKey: lock.PrimaryLock,
					},
				})
				re.NoError(err)
				re.Equal(append(keyspacePrefix, []byte("batch-primary")...), checkTxnStatusReq.CheckTxnStatus().PrimaryKey)
			},
		},
		{
			name: "CmdCopStoreBatchRegionError",
			req: &tikvrpc.Request{
				Type: tikvrpc.CmdCop,
				Req:  &coprocessor.Request{},
			},
			resp: &tikvrpc.Response{
				Resp: &coprocessor.Response{
					BatchResponses: []*coprocessor.StoreBatchTaskResponse{
						{
							RegionError: makeRegionError(
								[]byte("batch-region-key"),
								[]byte("batch-range-start"),
								[]byte("batch-range-end"),
							),
						},
					},
				},
			},
			validate: func(re *require.Assertions, decoded *tikvrpc.Response) {
				resp := decoded.Resp.(*coprocessor.Response)
				re.Len(resp.BatchResponses, 1)
				regionErr := resp.BatchResponses[0].RegionError.KeyNotInRegion
				re.Equal([]byte("batch-region-key"), regionErr.Key)
				re.Equal([]byte("batch-range-start"), regionErr.StartKey)
				re.Equal([]byte("batch-range-end"), regionErr.EndKey)
			},
		},
		{
			name: "CmdCopStoreBatchBucketVersionNotMatch",
			req: &tikvrpc.Request{
				Type: tikvrpc.CmdCop,
				Req:  &coprocessor.Request{},
			},
			resp: &tikvrpc.Response{
				Resp: &coprocessor.Response{
					BatchResponses: []*coprocessor.StoreBatchTaskResponse{
						{
							RegionError: &errorpb.Error{
								BucketVersionNotMatch: &errorpb.BucketVersionNotMatch{
									Version: 2,
									Keys: [][]byte{
										suite.codec.EncodeRegionKey([]byte("bucket-a")),
										suite.codec.EncodeRegionKey([]byte("bucket-b")),
									},
								},
							},
						},
					},
				},
			},
			validate: func(re *require.Assertions, decoded *tikvrpc.Response) {
				resp := decoded.Resp.(*coprocessor.Response)
				re.Len(resp.BatchResponses, 1)
				bucketErr := resp.BatchResponses[0].RegionError.BucketVersionNotMatch
				re.Equal(uint64(2), bucketErr.Version)
				re.Equal([][]byte{[]byte("bucket-a"), []byte("bucket-b")}, bucketErr.Keys)
			},
		},
		{
			name: "CmdSplitRegionKeyError",
			req: &tikvrpc.Request{
				Type: tikvrpc.CmdSplitRegion,
				Req:  &kvrpcpb.SplitRegionRequest{},
			},
			resp: &tikvrpc.Response{
				Resp: &kvrpcpb.SplitRegionResponse{
					RegionError: makeRegionError([]byte("region-key"), []byte("range-start"), []byte("range-end")),
					Regions: []*metapb.Region{
						{
							StartKey: suite.codec.EncodeRegionKey([]byte("split-start")),
							EndKey:   suite.codec.EncodeRegionKey([]byte("split-end")),
						},
					},
					Errors: []*kvrpcpb.KeyError{
						{
							Locked: &kvrpcpb.LockInfo{
								Key:         suite.codec.EncodeKey([]byte("split-lock-key")),
								PrimaryLock: suite.codec.EncodeKey([]byte("split-primary")),
								Secondaries: [][]byte{suite.codec.EncodeKey([]byte("split-secondary"))},
							},
						},
					},
				},
			},
			validate: func(re *require.Assertions, decoded *tikvrpc.Response) {
				resp := decoded.Resp.(*kvrpcpb.SplitRegionResponse)
				re.Equal([]byte("region-key"), resp.RegionError.KeyNotInRegion.Key)
				re.Len(resp.Regions, 1)
				re.Equal([]byte("split-start"), resp.Regions[0].StartKey)
				re.Equal([]byte("split-end"), resp.Regions[0].EndKey)
				re.Len(resp.Errors, 1)
				lock := resp.Errors[0].Locked
				re.Equal([]byte("split-lock-key"), lock.Key)
				re.Equal([]byte("split-primary"), lock.PrimaryLock)
				re.Equal([][]byte{[]byte("split-secondary")}, lock.Secondaries)
			},
		},
	}

	for _, test := range tests {
		suite.Run(test.name, func() {
			re := suite.Require()
			decoded, err := suite.codec.DecodeResponse(test.req, test.resp)
			re.NoError(err)
			test.validate(re, decoded)
		})
	}
}

func (suite *testCodecV2Suite) TestDecodeResponseMalformedBucketKeys() {
	re := suite.Require()
	req := &tikvrpc.Request{
		Type: tikvrpc.CmdCop,
		Req:  &coprocessor.Request{},
	}
	resp := &tikvrpc.Response{
		Resp: &coprocessor.Response{
			BatchResponses: []*coprocessor.StoreBatchTaskResponse{
				{
					RegionError: &errorpb.Error{
						BucketVersionNotMatch: &errorpb.BucketVersionNotMatch{
							Keys: [][]byte{
								suite.codec.EncodeRegionKey([]byte("bucket-a")),
								{0x01}, // Invalid mem-comparable encoding.
							},
						},
					},
				},
			},
		},
	}

	decoded, err := suite.codec.DecodeResponse(req, resp)
	re.Error(err)
	re.True(IsDecodeError(err))
	re.Nil(decoded)
}

func (suite *testCodecV2Suite) TestDecodeSharedLockErrors() {
	cases := []struct {
		name     string
		err      *kvrpcpb.KeyError
		validate func(*require.Assertions, *kvrpcpb.KeyError)
	}{
		{
			name: "LockedSharedLockInfos",
			err: &kvrpcpb.KeyError{
				Locked: &kvrpcpb.LockInfo{
					// CSE's SharedLocks::into_lock_info leaves the wrapper's
					// primary and lock version empty: it represents multiple transactions.
					Key:      append(keyspacePrefix, []byte("shared-key")...),
					LockType: kvrpcpb.Op_SharedLock,
					SharedLockInfos: []*kvrpcpb.LockInfo{
						{
							Key:         append(keyspacePrefix, []byte("shared-key")...),
							PrimaryLock: append(keyspacePrefix, []byte("primary-1")...),
							LockVersion: 101,
							LockTtl:     3000,
							Secondaries: [][]byte{
								append(keyspacePrefix, []byte("inner-secondary")...),
							},
							LockType: kvrpcpb.Op_Lock,
						},
						{
							Key:             append(keyspacePrefix, []byte("shared-key")...),
							PrimaryLock:     append(keyspacePrefix, []byte("primary-2")...),
							LockVersion:     202,
							LockTtl:         5000,
							LockType:        kvrpcpb.Op_PessimisticLock,
							LockForUpdateTs: 203,
						},
					},
				},
			},
			validate: func(re *require.Assertions, decoded *kvrpcpb.KeyError) {
				re.Equal(&kvrpcpb.LockInfo{
					Key:      []byte("shared-key"),
					LockType: kvrpcpb.Op_SharedLock,
					SharedLockInfos: []*kvrpcpb.LockInfo{
						{
							Key:         []byte("shared-key"),
							PrimaryLock: []byte("primary-1"),
							LockVersion: 101,
							LockTtl:     3000,
							Secondaries: [][]byte{[]byte("inner-secondary")},
							LockType:    kvrpcpb.Op_Lock,
						},
						{
							Key:             []byte("shared-key"),
							PrimaryLock:     []byte("primary-2"),
							LockVersion:     202,
							LockTtl:         5000,
							LockType:        kvrpcpb.Op_PessimisticLock,
							LockForUpdateTs: 203,
						},
					},
				}, decoded.Locked)
			},
		},
		{
			name: "SharedLockLost",
			err: &kvrpcpb.KeyError{
				SharedLockLost: &kvrpcpb.SharedLockLost{
					Key:     append(keyspacePrefix, []byte("key1")...),
					StartTs: 11,
				},
			},
			validate: func(re *require.Assertions, decoded *kvrpcpb.KeyError) {
				re.Equal([]byte("key1"), decoded.SharedLockLost.Key)
				re.Equal(uint64(11), decoded.SharedLockLost.StartTs)
			},
		},
		{
			name: "LockUpgradeConflict",
			err: &kvrpcpb.KeyError{
				LockUpgradeConflict: &kvrpcpb.LockUpgradeConflict{
					Key:          append(keyspacePrefix, []byte("key1")...),
					StartTs:      11,
					OwnerStartTs: 22,
					Reason:       kvrpcpb.LockUpgradeConflict_DuplicateInFlight,
				},
			},
			validate: func(re *require.Assertions, decoded *kvrpcpb.KeyError) {
				re.Equal([]byte("key1"), decoded.LockUpgradeConflict.Key)
				re.Equal(uint64(11), decoded.LockUpgradeConflict.StartTs)
				re.Equal(uint64(22), decoded.LockUpgradeConflict.OwnerStartTs)
				re.Equal(kvrpcpb.LockUpgradeConflict_DuplicateInFlight, decoded.LockUpgradeConflict.Reason)
			},
		},
	}
	for _, tc := range cases {
		suite.Run(tc.name, func() {
			decoded, err := suite.codec.decodeKeyError(tc.err)
			suite.Require().NoError(err)
			tc.validate(suite.Require(), decoded)
		})
	}
}
