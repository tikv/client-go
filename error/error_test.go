package error

import (
	stderrs "errors"
	"testing"

	"github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestExtractKeyErrLockUpgradeConflict(t *testing.T) {
	keyErr := &kvrpcpb.KeyError{
		LockUpgradeConflict: &kvrpcpb.LockUpgradeConflict{
			Key:          []byte("key"),
			StartTs:      101,
			OwnerStartTs: 202,
			Reason:       kvrpcpb.LockUpgradeConflict_SecondUpgrader,
		},
	}

	err := ExtractKeyErr(keyErr)
	require.Error(t, err)
	require.False(t, IsErrWriteConflict(err))

	var retryable *ErrRetryable
	require.False(t, stderrs.As(err, &retryable))

	var conflict *ErrLockUpgradeConflict
	require.ErrorAs(t, err, &conflict)
	require.Equal(t, []byte("key"), conflict.Key)
	require.Equal(t, uint64(101), conflict.StartTs)
	require.Equal(t, uint64(202), conflict.OwnerStartTs)
	require.Equal(t, kvrpcpb.LockUpgradeConflict_SecondUpgrader, conflict.Reason)
}

func TestExtractKeyErrSharedLockLost(t *testing.T) {
	keyErr := &kvrpcpb.KeyError{
		SharedLockLost: &kvrpcpb.SharedLockLost{
			Key:     []byte("key"),
			StartTs: 101,
		},
		Conflict: &kvrpcpb.WriteConflict{
			StartTs: 101,
			Reason:  kvrpcpb.WriteConflict_PessimisticRetry,
		},
	}

	err := ExtractKeyErr(keyErr)
	require.Error(t, err)
	require.False(t, IsErrWriteConflict(err))
	require.False(t, IsErrorUndetermined(err))

	var retryable *ErrRetryable
	require.False(t, stderrs.As(err, &retryable))
	var deadlock *ErrDeadlock
	require.False(t, stderrs.As(err, &deadlock))

	var lost *ErrSharedLockLost
	require.ErrorAs(t, err, &lost)
	require.Equal(t, []byte("key"), lost.Key)
	require.Equal(t, uint64(101), lost.StartTs)
}

func TestExtractKeyErrSharedLockInfosRedaction(t *testing.T) {
	origRedact := errors.RedactLogEnabled.Load()
	t.Cleanup(func() { errors.RedactLogEnabled.Store(origRedact) })

	secrets := []string{
		"wrapper-primary",
		"wrapper-key",
		"member1-primary",
		"member1-key",
		"member1-sec",
		"member2-primary",
		"member2-key",
		"member2-sec",
	}

	newSharedLockedKeyErr := func() *kvrpcpb.KeyError {
		return &kvrpcpb.KeyError{
			Locked: &kvrpcpb.LockInfo{
				PrimaryLock: []byte("wrapper-primary"),
				Key:         []byte("wrapper-key"),
				LockType:    kvrpcpb.Op_SharedLock,
				SharedLockInfos: []*kvrpcpb.LockInfo{
					{
						PrimaryLock: []byte("member1-primary"),
						LockVersion: 101,
						Key:         []byte("member1-key"),
						Secondaries: [][]byte{[]byte("member1-sec")},
					},
					{
						PrimaryLock: []byte("member2-primary"),
						LockVersion: 202,
						Key:         []byte("member2-key"),
						Secondaries: [][]byte{[]byte("member2-sec")},
					},
				},
			},
		}
	}

	errors.RedactLogEnabled.Store(errors.RedactLogDisable)
	unredactedErr := ExtractKeyErr(newSharedLockedKeyErr())
	require.Error(t, unredactedErr)
	for _, secret := range secrets {
		require.Contains(t, unredactedErr.Error(), secret)
	}

	for _, mode := range []string{errors.RedactLogEnable, errors.RedactLogMarker} {
		errors.RedactLogEnabled.Store(mode)
		redactedErr := ExtractKeyErr(newSharedLockedKeyErr())
		require.Error(t, redactedErr)
		for _, secret := range secrets {
			require.NotContains(t, redactedErr.Error(), secret, "mode=%q leaked key %q via ExtractKeyErr", mode, secret)
		}
	}
}

func TestExtractDebugInfoStrFromKeyErr(t *testing.T) {
	origRedact := errors.RedactLogEnabled.Load()
	defer errors.RedactLogEnabled.Store(origRedact)

	errors.RedactLogEnabled.Store(errors.RedactLogDisable)
	// empty debug info
	assert.Equal(t, "", ExtractDebugInfoStrFromKeyErr(&kvrpcpb.KeyError{
		TxnLockNotFound: &kvrpcpb.TxnLockNotFound{Key: []byte("byte")},
	}))
	// non-empty debug info
	debugInfo := &kvrpcpb.DebugInfo{
		MvccInfo: []*kvrpcpb.MvccDebugInfo{
			{
				Key: []byte("byte"),
				Mvcc: &kvrpcpb.MvccInfo{
					Lock: &kvrpcpb.MvccLock{
						Type:    kvrpcpb.Op_Del,
						StartTs: 128,
						Primary: []byte("k1"),
						Secondaries: [][]byte{
							[]byte("k1"),
							[]byte("k2"),
						},
						ShortValue: []byte("v1"),
					},
					Writes: []*kvrpcpb.MvccWrite{
						{
							Type:       kvrpcpb.Op_Insert,
							StartTs:    64,
							CommitTs:   86,
							ShortValue: []byte{0x1, 0x2, 0x3, 0x4, 0x5, 0x6},
						},
					},
					Values: []*kvrpcpb.MvccValue{
						{
							StartTs: 64,
							Value:   []byte{0x11, 0x12},
						},
					},
				},
			},
		},
	}

	expectedStr := `{"mvcc_info":[{"key":"Ynl0ZQ==","mvcc":{"lock":{"type":1,"start_ts":128,"primary":"azE=","short_value":"djE=","secondaries":["azE=","azI="]},"writes":[{"type":4,"start_ts":64,"commit_ts":86,"short_value":"AQIDBAUG"}],"values":[{"start_ts":64,"value":"ERI="}]}}]}`
	assert.Equal(t, expectedStr, ExtractDebugInfoStrFromKeyErr(&kvrpcpb.KeyError{
		TxnLockNotFound: &kvrpcpb.TxnLockNotFound{Key: []byte("byte")},
		DebugInfo:       debugInfo,
	}))

	// redact log enabled
	errors.RedactLogEnabled.Store(errors.RedactLogEnable)
	expectedStr = `{"mvcc_info":[{"key":"Pw==","mvcc":{"lock":{"type":1,"start_ts":128,"primary":"Pw==","short_value":"Pw==","secondaries":["Pw==","Pw=="]},"writes":[{"type":4,"start_ts":64,"commit_ts":86,"short_value":"Pw=="}],"values":[{"start_ts":64,"value":"Pw=="}]}}]}`
	assert.Equal(t, expectedStr, ExtractDebugInfoStrFromKeyErr(&kvrpcpb.KeyError{
		TxnLockNotFound: &kvrpcpb.TxnLockNotFound{Key: []byte("byte")},
		DebugInfo:       debugInfo,
	}))
}
