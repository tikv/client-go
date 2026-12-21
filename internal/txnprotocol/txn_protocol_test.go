package txnprotocol

import (
	"context"
	"testing"

	"github.com/pingcap/kvproto/pkg/errorpb"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/util/intest"
)

func TestDeclarationContextPreservesExplicitLegacyVersion(t *testing.T) {
	declaration := Declaration{}
	ctx := WithDeclaration(context.Background(), declaration)
	got, ok := DeclarationFrom(ctx)
	require.True(t, ok)
	require.Equal(t, declaration, got)

	_, ok = DeclarationFrom(context.Background())
	require.False(t, ok)
}

func useDefaultVersion(t *testing.T, version kvrpcpb.TxnProtocolVersion) {
	t.Helper()
	previous := tikvrpc.GetDefaultTxnProtocolVersion()
	require.NoError(t, tikvrpc.SetDefaultTxnProtocolVersion(version))
	t.Cleanup(func() { require.NoError(t, tikvrpc.SetDefaultTxnProtocolVersion(previous)) })
}

func TestRequiredTxnProtocolVersionFollowsPayload(t *testing.T) {
	req := tikvrpc.NewRequest(tikvrpc.CmdPrewrite, &kvrpcpb.PrewriteRequest{
		Mutations: []*kvrpcpb.Mutation{{Op: kvrpcpb.Op_Put}},
	})
	required, protected := requiredTxnProtocolVersion(req)
	require.True(t, protected)
	require.Zero(t, required)

	req.Prewrite().Mutations = append(req.Prewrite().Mutations, &kvrpcpb.Mutation{Op: kvrpcpb.Op_SharedLock})
	required, protected = requiredTxnProtocolVersion(req)
	require.True(t, protected)
	require.Equal(t, uint32(kvrpcpb.TxnProtocolVersion_TXN_VER_SUPPORT_SHARED_LOCK), required)
}

func TestPrepareSelectsAndFailsClosed(t *testing.T) {
	useDefaultVersion(t, kvrpcpb.TxnProtocolVersion_TXN_VER_SUPPORT_SHARED_LOCK)

	ordinary := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{})
	selection, err := Prepare(RequestRequirement(ordinary), 1, StoreRange{Present: true, Min: 0, Max: 1}, true)
	require.NoError(t, err)
	require.Equal(t, uint32(1), selection.Selected)
	require.False(t, selection.NeedStoreReload())

	shared := tikvrpc.NewRequest(tikvrpc.CmdPrewrite, &kvrpcpb.PrewriteRequest{
		Mutations: []*kvrpcpb.Mutation{{Op: kvrpcpb.Op_SharedLock}},
	})
	selection, err = Prepare(RequestRequirement(shared), 7, StoreRange{Present: true, Min: 0, Max: 1}, true)
	require.Error(t, err)
	require.True(t, selection.NeedStoreReload())
	var incompatible interface {
		GetReason() errorpb.IncompatibleRequestReason
	}
	require.ErrorAs(t, err, &incompatible)
	require.Equal(t, errorpb.IncompatibleRequestReason_IncompatibleRequestReasonUnknown, incompatible.GetReason())
}

func TestVersionForTransportValidatesCurrentPayload(t *testing.T) {
	useDefaultVersion(t, kvrpcpb.TxnProtocolVersion_TXN_VER_SUPPORT_SHARED_LOCK)
	req := tikvrpc.NewRequest(tikvrpc.CmdPrewrite, &kvrpcpb.PrewriteRequest{
		Mutations: []*kvrpcpb.Mutation{{Op: kvrpcpb.Op_Put}},
	})

	ctx := WithDeclaration(context.Background(), Declaration{Version: 1})
	version, err := VersionForTransport(ctx, req)
	require.NoError(t, err)
	require.Equal(t, uint32(1), version)

	req.Prewrite().Mutations = append(req.Prewrite().Mutations, &kvrpcpb.Mutation{Op: kvrpcpb.Op_SharedLock})
	_, err = VersionForTransport(ctx, req)
	require.Error(t, err)

	_, err = VersionForTransport(context.Background(), req)
	require.Error(t, err)
}

func TestValidatedDeclarationForTransport(t *testing.T) {
	req := tikvrpc.NewRequest(tikvrpc.CmdPrewrite, &kvrpcpb.PrewriteRequest{
		Mutations: []*kvrpcpb.Mutation{{Op: kvrpcpb.Op_Put}},
	})
	for _, version := range []uint32{0, 1, 2, ^uint32(0)} {
		declaration := Declaration{Version: version, Validated: true, Requirement: RequestRequirement(req)}
		ctx := WithDeclaration(context.Background(), declaration)
		got, ok := DeclarationFrom(ctx)
		require.True(t, ok)
		require.Equal(t, version, got.Version)
		require.True(t, got.Validated)

		selected, err := VersionForTransport(ctx, req)
		require.NoError(t, err)
		require.Equal(t, version, selected)
	}

	// An interceptor can change the requirement even when the selected
	// version still supports both payloads.
	ctx := WithDeclaration(context.Background(), Declaration{
		Version: sharedLockVersion, Validated: true, Requirement: RequestRequirement(req),
	})
	req.Prewrite().Mutations[0].Op = kvrpcpb.Op_SharedLock
	if intest.InTest {
		require.Panics(t, func() { _, _ = VersionForTransport(ctx, req) })
	} else {
		// A nil payload would return the legacy version if rescanned.
		selected, err := VersionForTransport(ctx, nil)
		require.NoError(t, err)
		require.Equal(t, sharedLockVersion, selected)
	}
}

func TestCachedRangeCheckOptOut(t *testing.T) {
	useDefaultVersion(t, kvrpcpb.TxnProtocolVersion_TXN_VER_SUPPORT_SHARED_LOCK)
	require.True(t, tikvrpc.IsTxnProtocolCheckEnabled())
	tikvrpc.SetTxnProtocolCheckEnabled(false)
	t.Cleanup(func() { tikvrpc.SetTxnProtocolCheckEnabled(true) })

	ordinary := Requirement{Protected: true}
	shared := Requirement{Protected: true, Version: sharedLockVersion}
	limited := StoreRange{Present: true, Max: 1}
	for _, tc := range []struct {
		name        string
		requirement Requirement
		storeRange  StoreRange
		selected    uint32
		bypassed    bool
	}{
		{"unknown ordinary", ordinary, StoreRange{}, 0, false},
		{"ordinary capped", ordinary, limited, 1, false},
		{"minimum above ceiling", ordinary, StoreRange{Present: true, Min: 3, Max: 4}, 2, true},
		{"unknown shared", shared, StoreRange{}, 2, true},
		{"explicit legacy", shared, StoreRange{Present: true}, 2, true},
		{"maximum below required", shared, limited, 2, true},
		{"compatible shared", shared, StoreRange{Present: true, Max: 2}, 2, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			selection, err := Prepare(tc.requirement, 1, tc.storeRange, true)
			require.NoError(t, err)
			require.Equal(t, tc.selected, selection.Selected)
			require.Equal(t, tc.bypassed, selection.Bypassed)
			require.False(t, selection.NeedStoreReload())
		})
	}

	// A missing execution Store and an authoritative rejection stay strict.
	_, err := Prepare(shared, 0, StoreRange{}, true)
	require.Error(t, err)
	_, err = Prepare(shared, 1, limited, false)
	require.Error(t, err)

	tikvrpc.SetTxnProtocolCheckEnabled(true)
	selection, err := Prepare(shared, 1, limited, true)
	require.Error(t, err)
	require.True(t, selection.NeedStoreReload())

	tikvrpc.SetTxnProtocolCheckEnabled(false)
	useDefaultVersion(t, kvrpcpb.TxnProtocolVersion_TXN_VER_SUPPORT_INCOMPATIBLE_ERROR_HANDLING)
	selection, err = Prepare(shared, 1, limited, true)
	require.Error(t, err)
	require.False(t, selection.NeedStoreReload())
}
