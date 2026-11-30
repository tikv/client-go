package tikv_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/tidb/pkg/keyspace"
	"github.com/stretchr/testify/suite"
	"github.com/tikv/client-go/v2/config"
	"github.com/tikv/client-go/v2/tikv"
	pd "github.com/tikv/pd/client"
	pdgc "github.com/tikv/pd/client/clients/gc"
	"github.com/tikv/pd/client/constants"
	"github.com/tikv/pd/client/pkg/caller"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type hookedGCStatesClient struct {
	inner           pdgc.GCStatesClient
	getGCStatesHook func(inner pdgc.GCStatesClient, ctx context.Context, opts ...pdgc.GCStatesAPIOption) (pdgc.GCState, error)
}

func (c *hookedGCStatesClient) SetGCBarrier(ctx context.Context, barrierID string, barrierTS uint64, ttl time.Duration) (*pdgc.GCBarrierInfo, error) {
	return c.inner.SetGCBarrier(ctx, barrierID, barrierTS, ttl)
}

func (c *hookedGCStatesClient) DeleteGCBarrier(ctx context.Context, barrierID string) (*pdgc.GCBarrierInfo, error) {
	return c.inner.DeleteGCBarrier(ctx, barrierID)
}

func (c *hookedGCStatesClient) GetGCState(ctx context.Context, opts ...pdgc.GCStatesAPIOption) (pdgc.GCState, error) {
	if c.getGCStatesHook != nil {
		return c.getGCStatesHook(c.inner, ctx, opts...)
	}
	return c.inner.GetGCState(ctx, opts...)
}

func (c *hookedGCStatesClient) SetGlobalGCBarrier(ctx context.Context, barrierID string, barrierTS uint64, ttl time.Duration) (*pdgc.GlobalGCBarrierInfo, error) {
	panic("unimplemented")
}

func (c *hookedGCStatesClient) DeleteGlobalGCBarrier(ctx context.Context, barrierID string) (*pdgc.GlobalGCBarrierInfo, error) {
	panic("unimplemented")
}

func (c *hookedGCStatesClient) GetAllKeyspacesGCStates(ctx context.Context, opts ...pdgc.GCStatesAPIOption) (pdgc.ClusterGCStates, error) {
	panic("unimplemented")
}

func hookGCStatesClientForStore(store *tikv.StoreProbe, getGCStatesHook func(inner pdgc.GCStatesClient, ctx context.Context, opts ...pdgc.GCStatesAPIOption) (pdgc.GCState, error)) {
	store.ReplaceGCStatesClient(&hookedGCStatesClient{
		inner:           store.GetGCStatesClient(),
		getGCStatesHook: getGCStatesHook,
	})
}

var _ = pdgc.GCStatesClient(&hookedGCStatesClient{})

func TestGCWithTiKVSuite(t *testing.T) {
	suite.Run(t, new(testGCWithTiKVSuite))
}

type testGCWithTiKVSuite struct {
	suite.Suite
	globalPDCli pd.Client
	addrs       []string

	pdClis    []*tikv.CodecPDClient
	stores    []*tikv.StoreProbe
	keyspaces []*keyspacepb.KeyspaceMeta
}

func (s *testGCWithTiKVSuite) SetupTest() {
	if !*withTiKV {
		s.T().Skip("Cannot run without real tikv cluster")
	}
	s.pdClis = nil
	s.stores = nil
	s.keyspaces = nil
	s.addrs = strings.Split(*pdAddrs, ",")
	var err error
	s.globalPDCli, err = pd.NewClient(caller.TestComponent, s.addrs, pd.SecurityOption{})
	s.Require().NoError(err)
}

func (s *testGCWithTiKVSuite) TearDownTest() {
	re := s.Require()
	for _, store := range s.stores {
		re.NoError(store.Close())
	}
	if s.globalPDCli != nil {
		s.globalPDCli.Close()
	}
	for _, pdCli := range s.pdClis {
		pdCli.Close()
	}
	for _, keyspaceMeta := range s.keyspaces {
		if keyspaceMeta == nil {
			s.dropKeyspace(keyspaceMeta)
		}
	}
}

func (s *testGCWithTiKVSuite) createClient(keyspaceMeta *keyspacepb.KeyspaceMeta) (*tikv.CodecPDClient, *tikv.StoreProbe) {
	re := s.Require()
	var pdCli *tikv.CodecPDClient
	if keyspaceMeta == nil {
		inner, err := pd.NewClient(caller.TestComponent, s.addrs, pd.SecurityOption{})
		re.NoError(err)
		pdCli = tikv.NewCodecPDClient(tikv.ModeTxn, inner)
	} else {
		inner, err := pd.NewClientWithKeyspace(context.Background(), caller.TestComponent, keyspaceMeta.GetId(), s.addrs, pd.SecurityOption{})
		re.NoError(err)
		pdCli, err = tikv.NewCodecPDClientWithKeyspace(tikv.ModeTxn, inner, keyspaceMeta.GetName())
		re.NoError(err)
	}
	tlsConfig, err := (&config.Security{}).ToTLSConfig()
	re.NoError(err)
	var spkv tikv.SafePointKV
	if keyspaceMeta == nil {
		spkv, err = tikv.NewEtcdSafePointKV(s.addrs, tlsConfig)
		re.NoError(err)
	} else {
		spkv, err = tikv.NewEtcdSafePointKV(s.addrs, tlsConfig, tikv.WithPrefix(keyspace.MakeKeyspaceEtcdNamespace(pdCli.GetCodec())))
		re.NoError(err)
	}
	store, err := tikv.NewKVStore("test-store", pdCli, spkv, tikv.NewRPCClient(tikv.WithCodec(pdCli.GetCodec())))
	return pdCli, &tikv.StoreProbe{KVStore: store}
}

func (s *testGCWithTiKVSuite) createKeyspace(name string, keyspaceLevelGC bool) *keyspacepb.KeyspaceMeta {
	re := s.Require()

	gcManagementType := "unified"
	if keyspaceLevelGC {
		gcManagementType = "keyspace_level"
	}
	req := struct {
		Name   string            `json:"name"`
		Config map[string]string `json:"config"`
	}{
		Name:   name,
		Config: map[string]string{"gc_management_type": gcManagementType},
	}
	reqJson, err := json.Marshal(req)
	re.NoError(err)
	resp, err := http.Post(fmt.Sprintf("%s/pd/api/v2/keyspaces", s.addrs[0]), "application/json", bytes.NewBuffer(reqJson))
	re.NoError(err)
	defer resp.Body.Close()
	respBody := new(strings.Builder)
	_, err = io.Copy(respBody, resp.Body)
	re.NoError(err)
	re.Equal(http.StatusOK, resp.StatusCode, "Failed to create keyspace %s, response: %s", name, respBody.String())

	meta, err := s.globalPDCli.LoadKeyspace(context.Background(), name)
	re.NoError(err)
	// Avoid goroutine leak in the test.
	http.DefaultClient.CloseIdleConnections()
	return meta
}

type storeKeyspaceType int

const (
	storeNullKeyspace storeKeyspaceType = iota
	storeKeyspaceLevelGCKeyspace
	storeUnifiedGCKeyspace
)

func (s *testGCWithTiKVSuite) dropKeyspace(keyspaceMeta *keyspacepb.KeyspaceMeta) {
	re := s.Require()
	// Nil might be used to represent the null keyspace.
	if keyspaceMeta != nil {
		_, err := s.globalPDCli.UpdateKeyspaceState(context.Background(), keyspaceMeta.GetId(), keyspacepb.KeyspaceState_ARCHIVED)
		re.NoError(err)
	}
}

func genKeyspaceName() string {
	return strings.ReplaceAll(uuid.New().String(), "-", "")[:20]
}

func (s *testGCWithTiKVSuite) prepareClients(storeKeyspaceTypes ...storeKeyspaceType) {
	for _, t := range storeKeyspaceTypes {
		var keyspaceMeta *keyspacepb.KeyspaceMeta
		switch t {
		case storeNullKeyspace:
			// represents by nil keyspace meta
		case storeKeyspaceLevelGCKeyspace:
			keyspaceMeta = s.createKeyspace(genKeyspaceName(), true)
		case storeUnifiedGCKeyspace:
			keyspaceMeta = s.createKeyspace(genKeyspaceName(), false)
		}
		pdCli, store := s.createClient(keyspaceMeta)
		s.keyspaces = append(s.keyspaces, keyspaceMeta)
		s.pdClis = append(s.pdClis, pdCli)
		s.stores = append(s.stores, store)
	}
}

func (s *testGCWithTiKVSuite) prepareTxnSafePointFallbackClients(storeKeyspaceTypes ...storeKeyspaceType) []int {
	s.T().Helper()
	re := s.Require()
	const disableUpdater = "tikvclient/noBuiltInTxnSafePointUpdater"
	re.NoError(failpoint.Enable(disableUpdater, "return"))
	s.T().Cleanup(func() {
		re.NoError(failpoint.Disable(disableUpdater))
	})
	s.prepareClients(storeKeyspaceTypes...)

	calls := make([]int, len(s.stores))
	for i, store := range s.stores {
		hookGCStatesClientForStore(store, func(pdgc.GCStatesClient, context.Context, ...pdgc.GCStatesAPIOption) (pdgc.GCState, error) {
			calls[i]++
			return pdgc.GCState{}, status.Error(codes.Unimplemented, "simulated unimplemented error")
		})
	}
	return calls
}

func (s *testGCWithTiKVSuite) requireTxnSafePoints(ctx context.Context, expected ...uint64) {
	s.T().Helper()
	re := s.Require()
	re.Len(expected, len(s.stores))
	for i, store := range s.stores {
		safePoint, err := store.LoadTxnSafePoint(ctx)
		re.NoError(err, "store %d", i)
		re.Equal(expected[i], safePoint, "store %d", i)
	}
}

func (s *testGCWithTiKVSuite) TestLoadTxnSafePointFallbackClassic() {
	if config.NextGen {
		s.T().Skip("requires a Classic cluster")
	}
	re := s.Require()
	ctx := context.Background()
	calls := s.prepareTxnSafePointFallbackClients(storeNullKeyspace, storeUnifiedGCKeyspace)

	// Use the null keyspace's current txn safe point as the baseline because other tests may have advanced it.
	state, err := s.pdClis[0].GetGCStatesClient(constants.NullKeyspaceID).GetGCState(ctx)
	re.NoError(err)
	target := state.TxnSafePoint + 1

	// The new value is visible to both the null keyspace and keyspaces using unified GC.
	res, err := s.pdClis[0].GetGCInternalController(constants.NullKeyspaceID).AdvanceTxnSafePoint(ctx, target)
	re.NoError(err)
	re.Equal(target, res.NewTxnSafePoint)

	// Read twice to verify that each store tries GetGCState once and uses etcd for subsequent reads.
	for range 2 {
		s.requireTxnSafePoints(ctx, target, target)
	}
	re.Equal([]int{1, 1}, calls, "GetGCState calls per store")
}

func (s *testGCWithTiKVSuite) TestLoadTxnSafePointFallbackNextGen() {
	if !config.NextGen {
		s.T().Skip("requires a NextGen cluster")
	}
	re := s.Require()
	ctx := context.Background()
	calls := s.prepareTxnSafePointFallbackClients(storeKeyspaceLevelGCKeyspace, storeKeyspaceLevelGCKeyspace)

	firstID, secondID := s.keyspaces[0].GetId(), s.keyspaces[1].GetId()
	firstState, err := s.pdClis[0].GetGCStatesClient(firstID).GetGCState(ctx)
	re.NoError(err)
	secondState, err := s.pdClis[1].GetGCStatesClient(secondID).GetGCState(ctx)
	re.NoError(err)
	// Use distinct targets above both current txn safe points to check which keyspace each store reads.
	base := max(firstState.TxnSafePoint, secondState.TxnSafePoint)

	// Advance one keyspace at a time. Each new value is visible only to that keyspace.
	res, err := s.pdClis[0].GetGCInternalController(firstID).AdvanceTxnSafePoint(ctx, base+1)
	re.NoError(err)
	re.Equal(base+1, res.NewTxnSafePoint)
	s.requireTxnSafePoints(ctx, base+1, secondState.TxnSafePoint)

	res, err = s.pdClis[1].GetGCInternalController(secondID).AdvanceTxnSafePoint(ctx, base+2)
	re.NoError(err)
	re.Equal(base+2, res.NewTxnSafePoint)
	s.requireTxnSafePoints(ctx, base+1, base+2)
	// Each store tries GetGCState once across the two reads.
	re.Equal([]int{1, 1}, calls, "GetGCState calls per store")
}

func (s *testGCWithTiKVSuite) TestCompatibleTxnSafePointLoaderValueParsing() {
	re := s.Require()

	re.NoError(failpoint.Enable("tikvclient/noBuiltInTxnSafePointUpdater", "return"))
	defer func() {
		re.NoError(failpoint.Disable("tikvclient/noBuiltInTxnSafePointUpdater"))
	}()

	s.prepareClients(storeNullKeyspace)
	store := s.stores[0]
	hook := func(inner pdgc.GCStatesClient, ctx context.Context, opts ...pdgc.GCStatesAPIOption) (pdgc.GCState, error) {
		return pdgc.GCState{}, status.Errorf(codes.Unimplemented, "simulated unimplemented error")
	}
	hookGCStatesClientForStore(store, hook)
	// Load txn safe point once to enter fallback state.
	ctx := context.Background()
	_, err := store.LoadTxnSafePoint(ctx)
	re.NoError(err)

	fpname := "tikvclient/compatibleTxnSafePointLoaderEtcdGetResult"
	re.NoError(failpoint.Enable(fpname, `return("empty")`))
	defer func() {
		re.NoError(failpoint.Disable(fpname))
	}()
	txnSafePoint, err := store.LoadTxnSafePoint(ctx)
	re.NoError(err)
	re.Equal(uint64(0), txnSafePoint)

	re.NoError(failpoint.Enable(fpname, `return("value:")`))
	txnSafePoint, err = store.LoadTxnSafePoint(ctx)
	re.NoError(err)
	re.Equal(uint64(0), txnSafePoint)

	re.NoError(failpoint.Enable(fpname, `return("value:1")`))
	txnSafePoint, err = store.LoadTxnSafePoint(ctx)
	re.NoError(err)
	re.Equal(uint64(1), txnSafePoint)

	re.NoError(failpoint.Enable(fpname, `return("value:abcde")`))
	txnSafePoint, err = store.LoadTxnSafePoint(ctx)
	re.Error(err)

	re.NoError(failpoint.Enable(fpname, `return("value:459579321342754819")`))
	txnSafePoint, err = store.LoadTxnSafePoint(ctx)
	re.NoError(err)
	re.Equal(uint64(459579321342754819), txnSafePoint)

	re.NoError(failpoint.Enable(fpname, `return("value:459579321342754819abcdefg")`))
	txnSafePoint, err = store.LoadTxnSafePoint(ctx)
	re.Error(err)

	re.NoError(failpoint.Enable(fpname, `return("value:18446744073709551615")`))
	txnSafePoint, err = store.LoadTxnSafePoint(ctx)
	re.NoError(err)
	re.Equal(uint64(18446744073709551615), txnSafePoint)

	// Out of range of uint64
	re.NoError(failpoint.Enable(fpname, `return("value:18446744073709551616")`))
	txnSafePoint, err = store.LoadTxnSafePoint(ctx)
	re.Error(err)
}
