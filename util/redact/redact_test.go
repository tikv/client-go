package redact

import (
	"fmt"
	"testing"

	"github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/deadlock"
	"github.com/pingcap/kvproto/pkg/errorpb"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/stretchr/testify/require"
)

func TestRedactKeyErrSharedLockLostAndLockUpgradeConflict(t *testing.T) {
	originalMode := errors.RedactLogEnabled.Load()
	t.Cleanup(func() { errors.RedactLogEnabled.Store(originalMode) })

	newKeyErr := func() *kvrpcpb.KeyError {
		return &kvrpcpb.KeyError{
			SharedLockLost: &kvrpcpb.SharedLockLost{Key: []byte("lost-key")},
			LockUpgradeConflict: &kvrpcpb.LockUpgradeConflict{
				Key: []byte("conflict-key"),
			},
		}
	}

	errors.RedactLogEnabled.Store(errors.RedactLogDisable)
	unredacted := newKeyErr()
	RedactKeyErrIfNecessary(unredacted)
	require.Equal(t, []byte("lost-key"), unredacted.SharedLockLost.Key)
	require.Equal(t, []byte("conflict-key"), unredacted.LockUpgradeConflict.Key)

	errors.RedactLogEnabled.Store(errors.RedactLogEnable)
	redacted := newKeyErr()
	RedactKeyErrIfNecessary(redacted)
	require.Equal(t, []byte("?"), redacted.SharedLockLost.Key)
	require.Equal(t, []byte("?"), redacted.LockUpgradeConflict.Key)
}

func TestRedactKeyErrSharedLockInfos(t *testing.T) {
	secrets := []string{
		"wrapper-primary",
		"wrapper-key",
		"wrapper-sec",
		"member1-primary",
		"member1-key",
		"member1-sec-a",
		"member1-sec-b",
		"member2-primary",
		"member2-key",
		"member2-sec",
		"nested-primary",
		"nested-key",
		"nested-sec",
		"mismatch-wrapper-primary",
		"mismatch-wrapper-key",
		"mismatch-member-primary",
		"mismatch-member-key",
		"mismatch-member-sec",
		"lock-not-found-key",
	}

	newSharedKeyErr := func() *kvrpcpb.KeyError {
		return &kvrpcpb.KeyError{
			Locked: &kvrpcpb.LockInfo{
				PrimaryLock: []byte("wrapper-primary"),
				Key:         []byte("wrapper-key"),
				LockType:    kvrpcpb.Op_SharedLock,
				Secondaries: [][]byte{[]byte("wrapper-sec")},
				SharedLockInfos: []*kvrpcpb.LockInfo{
					{
						PrimaryLock: []byte("member1-primary"),
						LockVersion: 101,
						Key:         []byte("member1-key"),
						LockType:    kvrpcpb.Op_SharedPessimisticLock,
						Secondaries: [][]byte{[]byte("member1-sec-a"), []byte("member1-sec-b")},
					},
					nil,
					{
						PrimaryLock: []byte("member2-primary"),
						LockVersion: 202,
						Key:         []byte("member2-key"),
						LockType:    kvrpcpb.Op_SharedLock,
						Secondaries: [][]byte{[]byte("member2-sec")},
						SharedLockInfos: []*kvrpcpb.LockInfo{
							{
								PrimaryLock: []byte("nested-primary"),
								LockVersion: 303,
								Key:         []byte("nested-key"),
								Secondaries: [][]byte{[]byte("nested-sec")},
							},
						},
					},
				},
			},
			PrimaryMismatch: &kvrpcpb.PrimaryMismatch{
				LockInfo: &kvrpcpb.LockInfo{
					PrimaryLock: []byte("mismatch-wrapper-primary"),
					Key:         []byte("mismatch-wrapper-key"),
					LockType:    kvrpcpb.Op_SharedLock,
					SharedLockInfos: []*kvrpcpb.LockInfo{
						{
							PrimaryLock: []byte("mismatch-member-primary"),
							LockVersion: 404,
							Key:         []byte("mismatch-member-key"),
							Secondaries: [][]byte{[]byte("mismatch-member-sec")},
						},
					},
				},
			},
			TxnLockNotFound: &kvrpcpb.TxnLockNotFound{
				Key: []byte("lock-not-found-key"),
			},
		}
	}

	for _, mode := range []string{errors.RedactLogDisable, ""} {
		withRedactMode(t, mode)
		unredacted := newSharedKeyErr()
		RedactKeyErrIfNecessary(unredacted)
		s := unredacted.String()
		for _, secret := range secrets {
			require.Contains(t, s, secret, "mode=%q should preserve key %q", mode, secret)
		}
	}

	for _, mode := range []string{errors.RedactLogEnable, errors.RedactLogMarker} {
		withRedactMode(t, mode)
		redacted := newSharedKeyErr()
		RedactKeyErrIfNecessary(redacted)

		require.Equal(t, []byte("?"), redacted.Locked.PrimaryLock)
		require.Equal(t, []byte("?"), redacted.Locked.Key)
		require.Equal(t, [][]byte{[]byte("?")}, redacted.Locked.Secondaries)

		m1 := redacted.Locked.SharedLockInfos[0]
		require.Equal(t, []byte("?"), m1.PrimaryLock)
		require.Equal(t, []byte("?"), m1.Key)
		require.Equal(t, [][]byte{[]byte("?"), []byte("?")}, m1.Secondaries)
		require.Equal(t, uint64(101), m1.LockVersion)

		require.Nil(t, redacted.Locked.SharedLockInfos[1])

		m2 := redacted.Locked.SharedLockInfos[2]
		require.Equal(t, []byte("?"), m2.PrimaryLock)
		require.Equal(t, []byte("?"), m2.Key)
		require.Equal(t, [][]byte{[]byte("?")}, m2.Secondaries)
		require.Equal(t, uint64(202), m2.LockVersion)

		nested := m2.SharedLockInfos[0]
		require.Equal(t, []byte("?"), nested.PrimaryLock)
		require.Equal(t, []byte("?"), nested.Key)
		require.Equal(t, [][]byte{[]byte("?")}, nested.Secondaries)
		require.Equal(t, uint64(303), nested.LockVersion)

		mm := redacted.PrimaryMismatch.LockInfo.SharedLockInfos[0]
		require.Equal(t, []byte("?"), mm.PrimaryLock)
		require.Equal(t, []byte("?"), mm.Key)
		require.Equal(t, [][]byte{[]byte("?")}, mm.Secondaries)
		require.Equal(t, uint64(404), mm.LockVersion)

		require.Equal(t, []byte("?"), redacted.TxnLockNotFound.Key)

		s := redacted.String()
		for _, secret := range secrets {
			require.NotContains(t, s, secret, "mode=%q leaked key %q in KeyError.String()", mode, secret)
		}
	}
}

func TestRedactKeyErrNilSafety(t *testing.T) {
	withRedactMode(t, errors.RedactLogEnable)

	require.NotPanics(t, func() {
		RedactKeyErrIfNecessary(nil)
		RedactKeyErrIfNecessary(&kvrpcpb.KeyError{})
		RedactKeyErrIfNecessary(&kvrpcpb.KeyError{
			Locked: &kvrpcpb.LockInfo{
				SharedLockInfos: []*kvrpcpb.LockInfo{nil},
			},
		})
		RedactKeyErrIfNecessary(&kvrpcpb.KeyError{
			PrimaryMismatch: &kvrpcpb.PrimaryMismatch{},
		})
		RedactKeyErrIfNecessary(&kvrpcpb.KeyError{
			Deadlock: &kvrpcpb.Deadlock{
				WaitChain: []*deadlock.WaitForEntry{nil},
			},
		})
	})
}

const (
	secretStart = "secret-start-key"
	secretEnd   = "secret-end-key"
)

func withRedactMode(t *testing.T, mode string) {
	old := errors.RedactLogEnabled.Load()
	errors.RedactLogEnabled.Store(mode)
	t.Cleanup(func() { errors.RedactLogEnabled.Store(old) })
}

func sampleRegion(id uint64) *metapb.Region {
	return &metapb.Region{
		Id:          id,
		StartKey:    []byte(secretStart),
		EndKey:      []byte(secretEnd),
		RegionEpoch: &metapb.RegionEpoch{ConfVer: 3, Version: 7},
		Peers:       []*metapb.Peer{{Id: 11, StoreId: 1}},
	}
}

func requireNoSecret(t *testing.T, s string) {
	require.NotContains(t, s, secretStart)
	require.NotContains(t, s, secretEnd)
	require.NotContains(t, s, "secret-key")
}

func TestRedactRegionMeta(t *testing.T) {
	region := sampleRegion(1)

	withRedactMode(t, errors.RedactLogDisable)
	require.Same(t, region, RegionMeta(region))
	require.Nil(t, RegionMeta(nil))

	for _, mode := range []string{errors.RedactLogEnable, errors.RedactLogMarker} {
		withRedactMode(t, mode)
		redacted := RegionMeta(region)
		require.NotSame(t, region, redacted)
		require.Equal(t, []byte("?"), redacted.StartKey)
		require.Equal(t, []byte("?"), redacted.EndKey)
		require.Equal(t, region.Id, redacted.Id)
		require.Equal(t, region.RegionEpoch, redacted.RegionEpoch)
		require.Equal(t, region.Peers, redacted.Peers)
		requireNoSecret(t, redacted.String())
		// The original region must be untouched.
		require.Equal(t, []byte(secretStart), region.StartKey)
		require.Equal(t, []byte(secretEnd), region.EndKey)
		// Empty keys mark unbounded ranges and are kept as is.
		require.Empty(t, RegionMeta(&metapb.Region{Id: 2}).StartKey)
		require.Nil(t, RegionMeta(nil))
	}
}

func TestRedactRegionMetas(t *testing.T) {
	regions := []*metapb.Region{sampleRegion(1), sampleRegion(2)}

	withRedactMode(t, errors.RedactLogDisable)
	require.Contains(t, fmt.Sprintf("%+v", RegionMetas(regions)), secretStart)

	withRedactMode(t, errors.RedactLogEnable)
	redacted := RegionMetas(regions)
	require.Len(t, redacted, 2)
	requireNoSecret(t, fmt.Sprintf("%+v", redacted))
	require.Equal(t, []byte(secretStart), regions[0].StartKey)
	require.Empty(t, RegionMetas(nil))
}

func TestRedactEpochNotMatch(t *testing.T) {
	e := &errorpb.EpochNotMatch{CurrentRegions: []*metapb.Region{sampleRegion(1), sampleRegion(2)}}

	withRedactMode(t, errors.RedactLogDisable)
	require.Same(t, e, EpochNotMatch(e))
	require.Contains(t, EpochNotMatch(e).String(), secretStart)

	withRedactMode(t, errors.RedactLogEnable)
	redacted := EpochNotMatch(e)
	require.Len(t, redacted.CurrentRegions, 2)
	requireNoSecret(t, redacted.String())
	require.Contains(t, redacted.String(), "id:1")
	require.Equal(t, []byte(secretStart), e.CurrentRegions[0].StartKey)
	require.Nil(t, EpochNotMatch(nil))
}

func TestRedactRegionError(t *testing.T) {
	e := &errorpb.Error{
		Message: "region error",
		KeyNotInRegion: &errorpb.KeyNotInRegion{
			Key: []byte("secret-key"), RegionId: 1, StartKey: []byte(secretStart), EndKey: []byte(secretEnd),
		},
		EpochNotMatch:         &errorpb.EpochNotMatch{CurrentRegions: []*metapb.Region{sampleRegion(1)}},
		BucketVersionNotMatch: &errorpb.BucketVersionNotMatch{Version: 5, Keys: [][]byte{[]byte(secretStart), {}}},
		NotLeader:             &errorpb.NotLeader{RegionId: 1},
	}

	withRedactMode(t, errors.RedactLogDisable)
	require.Same(t, e, RegionError(e))

	withRedactMode(t, errors.RedactLogEnable)
	redacted := RegionError(e)
	requireNoSecret(t, redacted.String())
	require.Equal(t, uint64(1), redacted.KeyNotInRegion.RegionId)
	require.Equal(t, uint64(5), redacted.BucketVersionNotMatch.Version)
	require.Equal(t, [][]byte{[]byte("?"), {}}, redacted.BucketVersionNotMatch.Keys)
	require.Same(t, e.NotLeader, redacted.NotLeader)
	require.Equal(t, "region error", redacted.Message)
	// The original error must be untouched.
	require.Equal(t, []byte("secret-key"), e.KeyNotInRegion.Key)
	require.Equal(t, []byte(secretStart), e.EpochNotMatch.CurrentRegions[0].StartKey)
	require.Equal(t, []byte(secretStart), e.BucketVersionNotMatch.Keys[0])
	require.Nil(t, RegionError(nil))
}

func TestRedactStringer(t *testing.T) {
	req := &kvrpcpb.GetRequest{Key: []byte("secret-key")}

	withRedactMode(t, errors.RedactLogDisable)
	require.Same(t, req, Stringer(req))

	withRedactMode(t, errors.RedactLogEnable)
	require.Equal(t, "?", Stringer(req).String())
}
