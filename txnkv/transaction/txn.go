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
// https://github.com/pingcap/tidb/tree/cc5e161ac06827589c4966674597c137cc9e809c/store/tikv/txn.go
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

package transaction

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"runtime/trace"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/VividCortex/ewma"
	"github.com/dgryski/go-farm"
	"github.com/docker/go-units"
	"github.com/opentracing/opentracing-go"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pkg/errors"
	"github.com/tikv/client-go/v2/config"
	"github.com/tikv/client-go/v2/config/retry"
	tikverr "github.com/tikv/client-go/v2/error"
	"github.com/tikv/client-go/v2/internal/locate"
	"github.com/tikv/client-go/v2/internal/logutil"
	"github.com/tikv/client-go/v2/internal/unionstore"
	tikv "github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/metrics"
	"github.com/tikv/client-go/v2/oracle"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/tikvrpc/interceptor"
	"github.com/tikv/client-go/v2/txnkv/txnsnapshot"
	"github.com/tikv/client-go/v2/txnkv/txnutil"
	"github.com/tikv/client-go/v2/util"
	"github.com/tikv/client-go/v2/util/intest"
	"github.com/tikv/client-go/v2/util/redact"
	atomicutil "go.uber.org/atomic"
	"go.uber.org/zap"
)

// MaxTxnTimeUse is the max time a Txn may use (in ms) from its begin to commit.
// We use it to abort the transaction to guarantee GC worker will not influence it.
const MaxTxnTimeUse = 24 * 60 * 60 * 1000
const defaultEWMAAge = 10

type tempLockBufferEntry struct {
	HasReturnValue    bool
	HasCheckExistence bool
	Value             tikv.ReturnedValue

	ActualLockForUpdateTS uint64
}

// trySkipLockingOnRetry checks if the key can be skipped in an aggressive locking context, and performs necessary
// changes to the entry. Returns whether the key can be skipped.
func (e *tempLockBufferEntry) trySkipLockingOnRetry(returnValue bool, checkExistence bool) bool {
	if e.Value.LockedWithConflictTS != 0 {
		// Clear its LockedWithConflictTS field as if it's locked in normal way.
		e.Value.LockedWithConflictTS = 0
	} else {
		// If we require more information than those we already got during last attempt, we need to lock it again.
		if !e.HasReturnValue && returnValue {
			return false
		}
		if !returnValue && !e.HasCheckExistence && checkExistence {
			return false
		}
	}
	if !returnValue {
		e.HasReturnValue = false
		e.Value.Value = nil
	}
	if !checkExistence {
		e.HasCheckExistence = false
		e.Value.Exists = true
	}
	return true
}

type PipelinedTxnOptions struct {
	Enable                 bool
	FlushConcurrency       int
	ResolveLockConcurrency int
	// [0,1), 0 = no sleep, 1 = no write
	WriteThrottleRatio float64
}

// TxnOptions indicates the option when beginning a transaction.
// TxnOptions are set by the TxnOption values passed to Begin
type TxnOptions struct {
	TxnScope     string
	StartTS      *uint64
	PipelinedTxn PipelinedTxnOptions
}

// PrewriteEncounterLockPolicy specifies the policy when prewrite encounters locks.
type PrewriteEncounterLockPolicy int

const (
	// TryResolvePolicy is the default one: try to resolve those locks with smaller startTS.
	TryResolvePolicy PrewriteEncounterLockPolicy = iota
	// NoResolvePolicy means do not resolve, but return write conflict errors directly.
	// This can be used to let the upper layer choose to retry in pessimistic mode.
	NoResolvePolicy
)

func (p PrewriteEncounterLockPolicy) String() string {
	switch p {
	case TryResolvePolicy:
		return "TryResolvePolicy"
	case NoResolvePolicy:
		return "NoResolvePolicy"
	default:
		return "Unknown"
	}
}

// KVTxn contains methods to interact with a TiKV transaction.
type KVTxn struct {
	snapshot  *txnsnapshot.KVSnapshot
	us        *unionstore.KVUnionStore
	store     kvstore // for connection to region.
	startTS   uint64
	startTime time.Time // Monotonic timestamp for recording txn time consuming.
	commitTS  uint64
	mu        sync.Mutex // For thread-safe LockKeys function.
	setCnt    int64
	vars      *tikv.Variables
	committer *twoPhaseCommitter
	lockedCnt int
	// Uses the shared-primary protocol after a successful opt-in locking read,
	// including when all shared locks are subsequently upgraded to exclusive.
	usesSharedLockPrimary bool

	rowVersions *RowVersions
	memHook     func(uint64)

	valid bool

	// schemaVer is the infoSchema fetched at startTS.
	schemaVer SchemaVer
	// commitCallback is called after current transaction gets committed
	commitCallback func(info string, err error)

	// backgroundGoroutineLifecycleHooks tracks the lifecycle of background goroutines of a
	// transaction. The `.Pre` will be executed before the start of each background goroutine,
	// and the `.Post` will be called after the background goroutine exits.
	backgroundGoroutineLifecycleHooks LifecycleHooks

	binlog                  BinlogExecutor
	schemaLeaseChecker      SchemaLeaseChecker
	syncLog                 bool
	priority                txnutil.Priority
	isPessimistic           bool
	enableAsyncCommit       bool
	enable1PC               bool
	causalConsistency       bool
	scope                   string
	kvFilter                KVFilter
	resourceGroupTag        []byte
	resourceGroupTagger     tikvrpc.ResourceGroupTagger // use this when resourceGroupTag is nil
	diskFullOpt             kvrpcpb.DiskFullOpt
	txnSource               uint64
	commitTSUpperBoundCheck func(uint64) bool
	// interceptor is used to decorate the RPC request logic related to the txn.
	interceptor    interceptor.RPCInterceptor
	assertionLevel kvrpcpb.AssertionLevel
	*util.RequestSource
	// resourceGroupName is the name of tenant resource group.
	resourceGroupName  string
	resourceContext    tikvrpc.ResourceControlContextProvider
	commitAdmission    func(CommitCost) error
	estimateCommitCost bool

	aggressiveLockingContext *aggressiveLockingContext
	aggressiveLockingDirty   atomic.Bool
	// LockKeys can end a stage before its caller calls Done or Cancel.
	aggressiveLockingDisabled bool
	// pendingRollbacks tracks in-flight and failed asynchronous pessimistic rollbacks
	// so overlapping lock acquisitions and commits serialize against them.
	pendingRollbacks      sync.Map // *pessimisticRollbackResult -> set of keys in that rollback
	pendingRollbacksCount atomic.Int32

	forUpdateTSChecks map[string]uint64

	isPipelined                     bool
	pipelinedCancel                 context.CancelFunc
	pipelinedFlushConcurrency       int
	pipelinedResolveLockConcurrency int
	writeThrottleRatio              float64
	// flushBatchDurationEWMA is read before each flush, and written after each flush => no race
	flushBatchDurationEWMA ewma.MovingAverage

	prewriteEncounterLockPolicy PrewriteEncounterLockPolicy

	// Used when this transaction is a replication transaction from upstream cluster.
	// LWW (last write wins policy) is used to resolve conflicts between upstream and downstream.
	// The commit TS of this transaction (downstream) must be greater than original CommitTS (upstream).
	// GetTimestampWithRetry may sleep and retry to guarantee this constraint.
	commitWaitUntilTSO uint64
	// commitWaitUntilTSOTimeout is the maximum clock drift allowed in active-active replication.
	commitWaitUntilTSOTimeout time.Duration
	// commitLagWaitInfo collects the wait stats when when waiting for the lagging PD TSO to reach `commitWaitUntilTSO`
	commitLagWaitStats struct {
		waitDuration   time.Duration
		firstAttemptTS uint64
		backoffCnt     int
	}

	// disableTxnFile indicates this transaction should NOT use file-based txn.
	disableTxnFile bool

	// sharedLockAbortMu protects sharedLockAbortErr and must remain independent from mu:
	// writers may already hold KVTxn.mu, while Commit reads without holding KVTxn.mu.
	sharedLockAbortMu sync.Mutex
	// sharedLockAbortErr stores the first shared-lock-specific abort error. It blocks
	// subsequent lock and commit operations while direct Rollback remains available
	// until Commit (which closes the transaction and cleans up held locks and TTL).
	sharedLockAbortErr error
}

// NewTiKVTxn creates a new KVTxn.
func NewTiKVTxn(store kvstore, snapshot *txnsnapshot.KVSnapshot, startTS uint64, options *TxnOptions) (*KVTxn, error) {
	cfg := config.GetGlobalConfig()
	newTiKVTxn := &KVTxn{
		snapshot:                  snapshot,
		store:                     store,
		startTS:                   startTS,
		startTime:                 time.Now(),
		valid:                     true,
		vars:                      tikv.DefaultVars,
		scope:                     options.TxnScope,
		enableAsyncCommit:         cfg.EnableAsyncCommit,
		enable1PC:                 cfg.Enable1PC,
		diskFullOpt:               kvrpcpb.DiskFullOpt_NotAllowedOnFull,
		RequestSource:             snapshot.RequestSource,
		flushBatchDurationEWMA:    ewma.NewMovingAverage(defaultEWMAAge),
		commitWaitUntilTSOTimeout: time.Second,
	}
	if !options.PipelinedTxn.Enable {
		newTiKVTxn.us = unionstore.NewUnionStore(unionstore.NewMemDB(), snapshot)
		return newTiKVTxn, nil
	}
	if options.PipelinedTxn.FlushConcurrency == 0 {
		return nil, errors.New("pipelined txn flush concurrency should be greater than 0")
	}
	newTiKVTxn.pipelinedFlushConcurrency = options.PipelinedTxn.FlushConcurrency
	if options.PipelinedTxn.ResolveLockConcurrency == 0 {
		return nil, errors.New("pipelined txn resolve lock concurrency should be greater than 0")
	}
	newTiKVTxn.pipelinedResolveLockConcurrency = options.PipelinedTxn.ResolveLockConcurrency
	if options.PipelinedTxn.WriteThrottleRatio < 0 || options.PipelinedTxn.WriteThrottleRatio >= 1 {
		return nil, errors.New(fmt.Sprintf("invalid write throttle ratio: %v", options.PipelinedTxn.WriteThrottleRatio))
	}
	newTiKVTxn.writeThrottleRatio = options.PipelinedTxn.WriteThrottleRatio
	if err := newTiKVTxn.InitPipelinedMemDB(); err != nil {
		return nil, err
	}
	return newTiKVTxn, nil
}

// SetSuccess is used to probe if kv variables are set or not. It is ONLY used in test cases.
var SetSuccess = *atomicutil.NewBool(false)

// SetVars sets variables to the transaction.
func (txn *KVTxn) SetVars(vars *tikv.Variables) {
	txn.vars = vars
	txn.snapshot.SetVars(vars)
	if val, err := util.EvalFailpoint("probeSetVars"); err == nil {
		if val.(bool) {
			SetSuccess.Store(true)
		}
	}
}

// GetVars gets variables from the transaction.
func (txn *KVTxn) GetVars() *tikv.Variables {
	return txn.vars
}

// Get implements transaction interface.
func (txn *KVTxn) Get(ctx context.Context, k []byte, options ...tikv.GetOption) (tikv.ValueEntry, error) {
	ret, err := txn.us.Get(ctx, k, options...)
	if tikverr.IsErrNotFound(err) {
		return tikv.ValueEntry{}, err
	}
	if err != nil {
		return tikv.ValueEntry{}, err
	}

	return ret, nil
}

// BatchGet gets kv from the memory buffer of statement and transaction, and the kv storage.
// Do not use len(value) == 0 or value == nil to represent non-exist.
// If a key doesn't exist, there shouldn't be any corresponding entry in the result map.
func (txn *KVTxn) BatchGet(ctx context.Context, keys [][]byte, options ...tikv.BatchGetOption) (map[string]tikv.ValueEntry, error) {
	return NewBufferBatchGetter(txn.GetMemBuffer(), txn.GetSnapshot()).BatchGet(ctx, keys, options...)
}

// Set sets the value for key k as v into kv store.
// v must NOT be nil or empty, otherwise it returns ErrCannotSetNilValue.
func (txn *KVTxn) Set(k []byte, v []byte) error {
	txn.setCnt++
	return txn.GetMemBuffer().Set(k, v)
}

// String implements fmt.Stringer interface.
func (txn *KVTxn) String() string {
	res := fmt.Sprintf("%d", txn.StartTS())
	if txn.IsInAggressiveLockingMode() {
		res += fmt.Sprintf(" (aggressiveLocking: prev %d keys, current %d keys)", len(txn.aggressiveLockingContext.lastRetryUnnecessaryLocks), len(txn.aggressiveLockingContext.currentLockedKeys))
	}
	return res
}

// Iter creates an Iterator positioned on the first entry that k <= entry's key.
// If such entry is not found, it returns an invalid Iterator with no error.
// It yields only keys that < upperBound. If upperBound is nil, it means the upperBound is unbounded.
// The Iterator must be Closed after use.
func (txn *KVTxn) Iter(k []byte, upperBound []byte) (unionstore.Iterator, error) {
	return txn.us.Iter(k, upperBound)
}

// IterReverse creates a reversed Iterator positioned on the first entry which key is less than k.
func (txn *KVTxn) IterReverse(k, lowerBound []byte) (unionstore.Iterator, error) {
	return txn.us.IterReverse(k, lowerBound)
}

// Delete removes the entry for key k from kv store.
func (txn *KVTxn) Delete(k []byte) error {
	return txn.GetMemBuffer().Delete(k)
}

// SetSchemaLeaseChecker sets a hook to check schema version.
func (txn *KVTxn) SetSchemaLeaseChecker(checker SchemaLeaseChecker) {
	txn.schemaLeaseChecker = checker
}

// EnableForceSyncLog indicates tikv to always sync log for the transaction.
func (txn *KVTxn) EnableForceSyncLog() {
	txn.syncLog = true
}

// SetCommitWaitUntilTSO sets the minimum commit timestamp constraint for the transaction.
func (txn *KVTxn) SetCommitWaitUntilTSO(commitWaitUntilTSO uint64) {
	if commitWaitUntilTSO > txn.commitWaitUntilTSO {
		txn.commitWaitUntilTSO = commitWaitUntilTSO
	}
}

// GetCommitWaitUntilTSO returns the value set by `SetCommitWaitUntilTSO`.
// If it returns zero, it means no wait
func (txn *KVTxn) GetCommitWaitUntilTSO() uint64 {
	return txn.commitWaitUntilTSO
}

// SetCommitWaitUntilTSOTimeout sets the maximum clock drift allowed in active-active replication.
func (txn *KVTxn) SetCommitWaitUntilTSOTimeout(val time.Duration) {
	txn.commitWaitUntilTSOTimeout = val
}

// GetCommitWaitUntilTSOTimeout returns the maximum time allowed for PD TSO to
// catch up to the commit-wait target timestamp.
// If it returns zero, commit fails immediately once TSO lag is detected.
func (txn *KVTxn) GetCommitWaitUntilTSOTimeout() time.Duration {
	return txn.commitWaitUntilTSOTimeout
}

// SetPessimistic indicates if the transaction should use pessimictic lock.
func (txn *KVTxn) SetPessimistic(b bool) {
	if txn.IsPipelined() {
		panic("can not set a txn with pipelined memdb to pessimistic mode")
	}
	txn.isPessimistic = b
}

// SetSchemaVer updates schema version to validate transaction.
func (txn *KVTxn) SetSchemaVer(schemaVer SchemaVer) {
	txn.schemaVer = schemaVer
}

// SetPriority sets the priority for both write and read.
func (txn *KVTxn) SetPriority(pri txnutil.Priority) {
	txn.priority = pri
	txn.GetSnapshot().SetPriority(pri)
}

// SetResourceGroupTag sets the resource tag for both write and read.
func (txn *KVTxn) SetResourceGroupTag(tag []byte) {
	txn.resourceGroupTag = tag
	txn.GetSnapshot().SetResourceGroupTag(tag)
	if txn.committer != nil && txn.IsPipelined() {
		txn.committer.resourceGroupTag = tag
	}
}

// SetResourceGroupTagger sets the resource tagger for both write and read.
// Before sending the request, if resourceGroupTag is not nil, use
// resourceGroupTag directly, otherwise use resourceGroupTagger.
func (txn *KVTxn) SetResourceGroupTagger(tagger tikvrpc.ResourceGroupTagger) {
	txn.resourceGroupTagger = tagger
	txn.GetSnapshot().SetResourceGroupTagger(tagger)
	if txn.committer != nil && txn.IsPipelined() {
		txn.committer.resourceGroupTagger = tagger
	}
}

// SetResourceGroupName set resource group name for both read and write.
func (txn *KVTxn) SetResourceGroupName(name string) {
	txn.resourceGroupName = name
	txn.GetSnapshot().SetResourceGroupName(name)
	if txn.committer != nil && txn.IsPipelined() {
		txn.committer.resourceGroupName = name
	}
}

// SetRPCInterceptor sets interceptor.RPCInterceptor for the transaction and its related snapshot.
// interceptor.RPCInterceptor will be executed before each RPC request is initiated.
// Note that SetRPCInterceptor will replace the previously set interceptor.
func (txn *KVTxn) SetRPCInterceptor(it interceptor.RPCInterceptor) {
	txn.interceptor = it
	txn.GetSnapshot().SetRPCInterceptor(it)
}

// AddRPCInterceptor adds an interceptor, the order of addition is the order of execution.
func (txn *KVTxn) AddRPCInterceptor(it interceptor.RPCInterceptor) {
	if txn.interceptor == nil {
		txn.SetRPCInterceptor(it)
		return
	}
	txn.interceptor = interceptor.ChainRPCInterceptors(txn.interceptor, it)
	txn.GetSnapshot().AddRPCInterceptor(it)
}

// SetCommitCallback sets up a function that will be called when the transaction
// is finished.
func (txn *KVTxn) SetCommitCallback(f func(string, error)) {
	txn.commitCallback = f
}

// SetBackgroundGoroutineLifecycleHooks sets up the hooks to track the lifecycle of the background goroutines of a transaction.
func (txn *KVTxn) SetBackgroundGoroutineLifecycleHooks(hooks LifecycleHooks) {
	txn.backgroundGoroutineLifecycleHooks = hooks
}

// spawn starts a goroutine to run the given function.
func (txn *KVTxn) spawn(f func()) {
	if txn.backgroundGoroutineLifecycleHooks.Pre != nil {
		txn.backgroundGoroutineLifecycleHooks.Pre()
	}
	txn.store.WaitGroup().Add(1)
	go func() {
		if txn.backgroundGoroutineLifecycleHooks.Post != nil {
			defer txn.backgroundGoroutineLifecycleHooks.Post()
		}
		defer txn.store.WaitGroup().Done()

		f()
	}()
}

// spawnWithStorePool starts a goroutine to run the given function with the store's goroutine pool.
func (txn *KVTxn) spawnWithStorePool(f func()) error {
	if txn.backgroundGoroutineLifecycleHooks.Pre != nil {
		txn.backgroundGoroutineLifecycleHooks.Pre()
	}
	txn.store.WaitGroup().Add(1)
	err := txn.store.Go(func() {
		if txn.backgroundGoroutineLifecycleHooks.Post != nil {
			defer txn.backgroundGoroutineLifecycleHooks.Post()
		}
		defer txn.store.WaitGroup().Done()

		f()
	})
	if err != nil {
		txn.store.WaitGroup().Done()
	}
	return err
}

// SetEnableAsyncCommit indicates if the transaction will try to use async commit.
func (txn *KVTxn) SetEnableAsyncCommit(b bool) {
	txn.enableAsyncCommit = b
}

// SetEnable1PC indicates that the transaction will try to use 1 phase commit(which should be faster).
// 1PC does not work if the keys to update in the current txn are in multiple regions.
func (txn *KVTxn) SetEnable1PC(b bool) {
	txn.enable1PC = b
}

// SetCausalConsistency indicates if the transaction does not need to
// guarantee linearizability. Default value is false which means
// linearizability is guaranteed.
func (txn *KVTxn) SetCausalConsistency(b bool) {
	txn.causalConsistency = b
}

// SetScope sets the geographical scope of the transaction.
func (txn *KVTxn) SetScope(scope string) {
	txn.scope = scope
}

// SetKVFilter sets the filter to ignore key-values in memory buffer.
func (txn *KVTxn) SetKVFilter(filter KVFilter) {
	txn.kvFilter = filter
}

// SetCommitTSUpperBoundCheck provide a way to restrict the commit TS upper bound.
// The 2PC processing will pass the commitTS for the checker function, if the function
// returns false, the 2PC processing will abort.
func (txn *KVTxn) SetCommitTSUpperBoundCheck(f func(commitTS uint64) bool) {
	txn.commitTSUpperBoundCheck = f
}

// SetDiskFullOpt sets whether current operation is allowed in each TiKV disk usage level.
func (txn *KVTxn) SetDiskFullOpt(level kvrpcpb.DiskFullOpt) {
	txn.diskFullOpt = level
}

// SetTxnSource sets the source of the transaction.
func (txn *KVTxn) SetTxnSource(txnSource uint64) {
	txn.txnSource = txnSource
}

// SetSessionID sets the session ID of the transaction.
// If the committer is not initialized yet, the function won't take effect.
// It is supposed to be set before performing any writes in the transaction to avoid data race.
// It is designed to be called in ActivateTxn(), though subject to change.
// It is especially useful for pipelined transactions, as its committer is initialized immediately
// when the transaction is created.
//
// Note that commiter may also obtain a sessionID from context directly via sessionIDCtxKey.
// TODO: consider unifying them.

func (txn *KVTxn) SetSessionID(sessionID uint64) {
	if txn.committer != nil {
		txn.committer.sessionID = sessionID
	}
}

// GetDiskFullOpt gets the options of current operation in each TiKV disk usage level.
func (txn *KVTxn) GetDiskFullOpt() kvrpcpb.DiskFullOpt {
	return txn.diskFullOpt
}

// ClearDiskFullOpt clears the options of current operation in each tikv disk usage level.
func (txn *KVTxn) ClearDiskFullOpt() {
	txn.diskFullOpt = kvrpcpb.DiskFullOpt_NotAllowedOnFull
}

// SetAssertionLevel sets how strict the assertions in the transaction should be.
func (txn *KVTxn) SetAssertionLevel(assertionLevel kvrpcpb.AssertionLevel) {
	txn.assertionLevel = assertionLevel
}

// SetPrewriteEncounterLockPolicy specifies the behavior when prewrite encounters locks.
func (txn *KVTxn) SetPrewriteEncounterLockPolicy(policy PrewriteEncounterLockPolicy) {
	txn.prewriteEncounterLockPolicy = policy
}

// IsPessimistic returns true if it is pessimistic.
func (txn *KVTxn) IsPessimistic() bool {
	return txn.isPessimistic
}

// IsPipelined returns true if it's a pipelined transaction.
func (txn *KVTxn) IsPipelined() bool {
	return txn.isPipelined
}

func (txn *KVTxn) InitPipelinedMemDB() error {
	if txn.committer != nil {
		return errors.New("pipelined memdb should be set before the transaction is committed")
	}
	txn.isPipelined = true
	txn.snapshot.SetPipelined(txn.startTS)
	// TODO: set the correct sessionID
	committer, err := newTwoPhaseCommitter(txn, 0)
	if err != nil {
		return err
	}
	txn.committer = committer
	// disable 1pc and async commit for pipelined txn.
	if txn.committer.isOnePC() || txn.committer.isAsyncCommit() {
		logutil.BgLogger().Fatal("[pipelined dml] should not enable 1pc or async commit for pipelined txn",
			zap.Uint64("startTS", txn.startTS),
			zap.Bool("1pc", txn.committer.isOnePC()),
			zap.Bool("async commit", txn.committer.isAsyncCommit()))
	}
	commitDetail := &util.CommitDetails{
		ResolveLock: util.ResolveLockDetail{},
	}
	txn.committer.setDetail(commitDetail)
	flushCtx, flushCancel := context.WithCancel(context.Background())
	txn.pipelinedCancel = flushCancel
	// generation is increased when the memdb is flushed to kv store.
	// note the first generation is 1, which can mark pipelined dml's lock.
	flushedKeys, flushedSize := 0, 0
	pipelinedMemDB := unionstore.NewPipelinedMemDB(func(ctx context.Context, keys [][]byte) (map[string]tikv.ValueEntry, error) {
		return txn.snapshot.BatchGetWithTier(ctx, keys, txnsnapshot.BatchGetBufferTier, tikv.BatchGetOptions{})
	}, func(generation uint64, memdb *unionstore.MemDB) (err error) {
		if atomic.LoadUint32((*uint32)(&txn.committer.state)) == uint32(stateClosed) {
			return errors.New("ttl manager is closed")
		}
		startTime := time.Now()
		defer func() {
			if err != nil {
				txn.committer.close()
			}
			flushedKeys += memdb.Len()
			flushedSize += memdb.Size()
			logutil.BgLogger().Info(
				"[pipelined dml] flushed memdb to kv store",
				zap.Uint64("startTS", txn.startTS),
				zap.Uint64("generation", generation),
				zap.Uint64("session", txn.committer.sessionID),
				zap.Int("keys", memdb.Len()),
				zap.String("size", units.HumanSize(float64(memdb.Size()))),
				zap.Int("flushed keys", flushedKeys),
				zap.String("flushed size", units.HumanSize(float64(flushedSize))),
				zap.Duration("take time", time.Since(startTime)),
			)
		}()

		// The flush function will not be called concurrently.
		// Keep the default backoff settings while checking the transaction's kill signal.
		vars := *tikv.DefaultVars
		if txn.vars != nil {
			vars.Killed = txn.vars.Killed
			vars.KillSignalHandler = txn.vars.KillSignalHandler
		}
		// TODO: set backoffer from upper context.
		bo := retry.NewBackofferWithVars(flushCtx, 20000, &vars)
		mutations := newMemBufferMutations(memdb.Len(), memdb)
		if memdb.Len() == 0 {
			return nil
		}
		// update bounds
		{
			var it unionstore.Iterator
			// lower bound
			it = memdb.IterWithFlags(nil, nil)
			if !it.Valid() {
				return errors.New("invalid iterator")
			}
			startKey := it.Key()
			if len(txn.committer.pipelinedCommitInfo.pipelinedStart) == 0 || bytes.Compare(txn.committer.pipelinedCommitInfo.pipelinedStart, startKey) > 0 {
				txn.committer.pipelinedCommitInfo.pipelinedStart = make([]byte, len(startKey))
				copy(txn.committer.pipelinedCommitInfo.pipelinedStart, startKey)
			}
			it.Close()
			// upper bound
			it = memdb.IterReverseWithFlags(nil)
			if !it.Valid() {
				return errors.New("invalid iterator")
			}
			endKey := it.Key()
			if len(txn.committer.pipelinedCommitInfo.pipelinedEnd) == 0 || bytes.Compare(txn.committer.pipelinedCommitInfo.pipelinedEnd, endKey) < 0 {
				txn.committer.pipelinedCommitInfo.pipelinedEnd = make([]byte, len(endKey))
				copy(txn.committer.pipelinedCommitInfo.pipelinedEnd, endKey)
			}
			it.Close()
		}
		// TODO: reuse initKeysAndMutations
		for it := memdb.IterWithFlags(nil, nil); it.Valid(); err = it.Next() {
			if err != nil {
				return err
			}
			flags := it.Flags()
			if r := txn.rowVersions; r != nil && r.flushing.unused > 0 && (it.HasValue() || flags.HasLocked()) {
				r.countFlushInput(it.Key())
			}
			var value []byte
			var op kvrpcpb.Op

			if flags.HasLockedInShareMode() {
				return errors.New("shared lock is not supported in pipelined transaction")
			}
			if !it.HasValue() {
				if !flags.HasLocked() {
					continue
				}
				op = kvrpcpb.Op_Lock
			} else {
				value = it.Value()
				if len(value) > 0 {
					op = kvrpcpb.Op_Put
					if flags.HasPresumeKeyNotExists() {
						op = kvrpcpb.Op_Insert
					}
				} else {
					if flags.HasPresumeKeyNotExists() {
						// delete-your-writes keys in optimistic txn need check not exists in prewrite-phase
						// due to `Op_CheckNotExists` doesn't prewrite lock, so mark those keys should not be used in commit-phase.
						op = kvrpcpb.Op_CheckNotExists
					} else {
						if flags.HasNewlyInserted() {
							// The delete-your-write keys in pessimistic transactions, only lock needed keys and skip
							// other deletes for example the secondary index delete.
							// Here if `tidb_constraint_check_in_place` is enabled and the transaction is in optimistic mode,
							// the logic is same as the pessimistic mode.
							if flags.HasLocked() {
								op = kvrpcpb.Op_Lock
							} else {
								continue
							}
						} else {
							op = kvrpcpb.Op_Del
						}
					}
				}
			}

			if len(txn.committer.primaryKey) == 0 && op != kvrpcpb.Op_CheckNotExists {
				pk := it.Key()
				txn.committer.primaryKey = make([]byte, len(pk))
				// copy the primary key to avoid reference to the memory arena.
				copy(txn.committer.primaryKey, pk)
				txn.committer.pipelinedCommitInfo.primaryOp = op
			}

			mustExist, mustNotExist := flags.HasAssertExist(), flags.HasAssertNotExist()
			if txn.assertionLevel == kvrpcpb.AssertionLevel_Off {
				mustExist, mustNotExist = false, false
			}
			mutations.Push(op, false, mustExist, mustNotExist, flags.HasNeedConstraintCheckInPrewrite(), it.Handle())
		}
		txn.throttlePipelinedTxn()
		flushStart := time.Now()
		err = txn.committer.pipelinedFlushMutations(bo, mutations, generation)
		if txn.flushBatchDurationEWMA.Value() == 0 {
			txn.flushBatchDurationEWMA.Set(float64(time.Since(flushStart).Milliseconds()))
		} else {
			txn.flushBatchDurationEWMA.Add(float64(time.Since(flushStart).Milliseconds()))
		}
		return err
	})
	txn.committer.priority = txn.priority.ToPB()
	txn.committer.syncLog = txn.syncLog
	txn.committer.resourceGroupTag = txn.resourceGroupTag
	txn.committer.resourceGroupTagger = txn.resourceGroupTagger
	txn.committer.resourceGroupName = txn.resourceGroupName
	txn.us = unionstore.NewUnionStore(pipelinedMemDB, txn.snapshot)
	txn.bindMemBufferHooks()
	return nil
}

func (txn *KVTxn) throttlePipelinedTxn() {
	if txn.writeThrottleRatio >= 1 || txn.writeThrottleRatio < 0 {
		logutil.BgLogger().Error(
			"[pipelined dml] invalid write speed ratio",
			zap.Float64("writeThrottleRatio", txn.writeThrottleRatio),
			zap.Uint64("session", txn.committer.sessionID),
			zap.Uint64("startTS", txn.startTS),
		)
		return
	}

	expectedFlushMs := txn.flushBatchDurationEWMA.Value()
	// T_sleep / (T_sleep + T_flush) = writeThrottleRatio
	sleepMs := int(txn.writeThrottleRatio / (1.0 - txn.writeThrottleRatio) * expectedFlushMs)
	metrics.TiKVPipelinedFlushThrottleSecondsHistogram.Observe(float64(sleepMs) / 1000)
	if sleepMs == 0 {
		return
	}
	logutil.BgLogger().Info(
		"[pipelined dml] throttle",
		zap.Uint64("session", txn.committer.sessionID),
		zap.Uint64("startTS", txn.startTS),
		zap.Int("sleepMs", sleepMs),
		zap.Float64("writeThrottleRatio", txn.writeThrottleRatio),
	)
	time.Sleep(time.Duration(sleepMs) * time.Millisecond)
}

// IsCasualConsistency returns if the transaction allows linearizability
// inconsistency.
func (txn *KVTxn) IsCasualConsistency() bool {
	return txn.causalConsistency
}

// GetScope returns the geographical scope of the transaction.
func (txn *KVTxn) GetScope() string {
	return txn.scope
}

// DisableTxnFile disables the file-based transaction path for this transaction.
func (txn *KVTxn) DisableTxnFile() {
	txn.disableTxnFile = true
}

// Commit commits the transaction operations to KV store.
func (txn *KVTxn) Commit(ctx context.Context) error {
	if span := opentracing.SpanFromContext(ctx); span != nil && span.Tracer() != nil {
		span1 := span.Tracer().StartSpan("tikvTxn.Commit", opentracing.ChildOf(span.Context()))
		defer span1.Finish()
		ctx = opentracing.ContextWithSpan(ctx, span1)
	}
	defer trace.StartRegion(ctx, "CommitTxn").End()

	if !txn.valid {
		return tikverr.ErrInvalidTxn
	}
	defer txn.close()

	if txn.committer == nil || txn.committer.getUndeterminedErr() == nil {
		earlyErr := txn.getSharedLockAbortErr()
		if earlyErr == nil && txn.pendingRollbacksCount.Load() > 0 {
			if err := txn.waitSharedAbortPendingRollbacks(ctx); err != nil {
				earlyErr = err
			} else {
				earlyErr = txn.getSharedLockAbortErr()
			}
		}
		if earlyErr != nil {
			if txn.IsInAggressiveLockingMode() {
				txn.CancelAggressiveLocking(ctx)
			}
			if txn.committer != nil {
				txn.rollbackPessimisticLocksBeforePrewrite(ctx)
				txn.committer.close()
			}
			return earlyErr
		}
	}

	ctx = context.WithValue(ctx, util.RequestSourceKey, *txn.RequestSource)

	if txn.IsInAggressiveLockingMode() {
		if len(txn.aggressiveLockingContext.currentLockedKeys) != 0 {
			return errors.New("trying to commit transaction when aggressive locking is pending")
		}
		txn.CancelAggressiveLocking(ctx)
	}

	if val, err := util.EvalFailpoint("mockCommitError"); err == nil && val.(bool) {
		if _, err := util.EvalFailpoint("mockCommitErrorOpt"); err == nil {
			failpoint.Disable("tikvclient/mockCommitErrorOpt")
			return errors.New("mock commit error")
		}
	}

	start := time.Now()
	defer func() {
		if txn.isInternal() {
			metrics.TxnCmdHistogramWithCommitInternal.Observe(time.Since(start).Seconds())
		} else {
			metrics.TxnCmdHistogramWithCommitGeneral.Observe(time.Since(start).Seconds())
		}
	}()

	// sessionID is used for log.
	var sessionID uint64
	val := ctx.Value(util.SessionID)
	if val != nil {
		sessionID = val.(uint64)
	}

	if txn.interceptor != nil {
		// User has called txn.SetRPCInterceptor() to explicitly set an interceptor, we
		// need to bind it to ctx so that the internal client can perceive and execute
		// it before initiating an RPC request.
		ctx = interceptor.WithRPCInterceptor(ctx, txn.interceptor)
	}

	var err error
	// If the txn use pessimistic lock, committer is initialized.
	committer := txn.committer
	if committer == nil {
		committer, err = newTwoPhaseCommitter(txn, sessionID)
		if err != nil {
			return err
		}
		txn.committer = committer
	}
	defer committer.close()
	if err := txn.getTxnStateErr(); err != nil {
		return err
	}

	committer.SetDiskFullOpt(txn.diskFullOpt)
	committer.SetTxnSource(txn.txnSource)
	txn.committer.forUpdateTSConstraints = txn.forUpdateTSChecks

	if !txn.isPipelined {
		initRegion := trace.StartRegion(ctx, "InitKeys")
		err = committer.initKeysAndMutations(ctx)
		initRegion.End()
	} else if !txn.GetMemBuffer().Dirty() {
		return nil
	}
	if err != nil {
		if txn.IsPessimistic() {
			txn.asyncPessimisticRollback(ctx, committer.mutations.GetKeys(), txn.committer.forUpdateTS)
		}
		return err
	}
	if !txn.isPipelined && committer.mutations.Len() == 0 {
		if check := txn.commitAdmission; check != nil {
			if err := check(CommitCost{}); err != nil {
				txn.rollbackPessimisticLocksBeforePrewrite(ctx)
				return err
			}
		}
		return nil
	}
	if txn.IsPessimistic() && !txn.isPipelined && txn.pendingRollbacksCount.Load() > 0 {
		if err := txn.waitCommitPendingRollbacks(ctx, committer.mutations, committer.forUpdateTS); err != nil {
			txn.rollbackPessimisticLocksBeforePrewrite(ctx)
			return err
		}
	}

	defer func() {
		detail := committer.getDetail()
		detail.Mu.Lock()
		metrics.TiKVTxnCommitBackoffSeconds.Observe(float64(detail.Mu.CommitBackoffTime) / float64(time.Second))
		metrics.TiKVTxnCommitBackoffCount.Observe(float64(len(detail.Mu.PrewriteBackoffTypes) + len(detail.Mu.CommitBackoffTypes)))
		detail.Mu.Unlock()

		ctxValue := ctx.Value(util.CommitDetailCtxKey)
		if ctxValue != nil {
			commitDetail := ctxValue.(**util.CommitDetails)
			if *commitDetail != nil {
				(*commitDetail).TxnRetry++
			} else {
				*commitDetail = detail
			}
		}
	}()

	useTxnFile := !txn.disableTxnFile
	if useTxnFile {
		useTxnFile, err = committer.useTxnFile(ctx)
		if err != nil {
			return err
		}
	}
	if useTxnFile {
		err = committer.executeTxnFile(ctx)
		// TODO: fall back to normal 2PC when tikv-worker is unavailable.
		txn.onCommitted(err)
		return err
	}

	// latches disabled
	// pessimistic transaction should also bypass latch.
	// transaction with pipelined memdb should also bypass latch.
	if txn.store.TxnLatches() == nil || txn.IsPessimistic() || txn.IsPipelined() {
		err = committer.execute(ctx)
		txn.onCommitted(err)
		logutil.Logger(ctx).Debug("[kv] txnLatches disabled, 2pc directly", zap.Error(err))
		return err
	}

	// latches enabled
	// for transactions which need to acquire latches
	start = time.Now()
	latches := txn.store.TxnLatches()
	lock, err := latches.LockWithContext(ctx, committer.startTS, committer.mutations.GetKeys())
	commitDetail := committer.getDetail()
	commitDetail.LocalLatchTime = time.Since(start)
	if commitDetail.LocalLatchTime > 0 {
		metrics.TiKVLocalLatchWaitTimeHistogram.Observe(commitDetail.LocalLatchTime.Seconds())
	}
	if err != nil {
		return err
	}
	defer latches.UnLock(lock)
	if lock.IsStale() {
		return &tikverr.ErrWriteConflictInLatch{StartTS: txn.startTS}
	}
	err = committer.execute(ctx)
	txn.onCommitted(err)
	if err == nil {
		lock.SetCommitTS(committer.commitTS)
	}
	logutil.Logger(ctx).Debug("[kv] txnLatches enabled while txn retryable", zap.Error(err))
	return err
}

func (txn *KVTxn) close() {
	txn.valid = false
	txn.ClearDiskFullOpt()
}

// Rollback undoes the transaction operations to KV store.
func (txn *KVTxn) Rollback() error {
	if !txn.valid {
		return tikverr.ErrInvalidTxn
	}

	if txn.IsInAggressiveLockingMode() {
		if len(txn.aggressiveLockingContext.currentLockedKeys) != 0 {
			txn.close()
			return errors.New("trying to rollback transaction when aggressive locking is pending")
		}
		txn.CancelAggressiveLocking(context.Background())
	}

	// `skipPessimisticRollback` may be true only when set by failpoint in tests.
	skipPessimisticRollback := false
	if val, err := util.EvalFailpoint("onRollback"); err == nil {
		if s, ok := val.(string); ok {
			if s == "skipRollbackPessimisticLock" {
				logutil.BgLogger().Info("[failpoint] injected skip pessimistic rollback on explicit rollback",
					zap.Uint64("txnStartTS", txn.startTS))
				skipPessimisticRollback = true
			} else {
				panic(fmt.Sprintf("unknown instruction %s for failpoint \"onRollback\"", s))
			}
		}
	}

	start := time.Now()
	// Clean up pessimistic lock.
	if txn.IsPessimistic() && txn.committer != nil {
		var err error
		if !skipPessimisticRollback {
			err = txn.rollbackPessimisticLocks()
		}
		txn.committer.close()
		if err != nil {
			logutil.BgLogger().Error(err.Error())
		}
	}
	if txn.IsPipelined() && txn.committer != nil {
		// wait all flush to finish, this avoids data race.
		txn.pipelinedCancel()
		txn.GetMemBuffer().FlushWait()
		txn.committer.close()
		// no need to clean up locks when no flush triggered.
		pipelinedStart, pipelinedEnd := txn.committer.pipelinedCommitInfo.pipelinedStart, txn.committer.pipelinedCommitInfo.pipelinedEnd
		needCleanUpLocks := len(pipelinedStart) != 0 && len(pipelinedEnd) != 0
		txn.spawnWithStorePool(
			func() {
				broadcastToAllStores(
					txn,
					txn.committer.store,
					retry.NewBackofferWithVars(
						txn.store.Ctx(),
						broadcastMaxBackoff,
						txn.committer.txn.vars,
					),
					&kvrpcpb.TxnStatus{
						StartTs:     txn.startTS,
						MinCommitTs: txn.committer.minCommitTSMgr.get(),
						CommitTs:    0,
						RolledBack:  true,
						IsCompleted: !needCleanUpLocks,
					},
					txn.resourceGroupName,
					txn.resourceGroupTag,
				)
			},
		)
		if needCleanUpLocks {
			rollbackBo := retry.NewBackofferWithVars(txn.store.Ctx(), CommitSecondaryMaxBackoff, txn.vars)
			txn.committer.resolveFlushedLocks(rollbackBo, pipelinedStart, pipelinedEnd, false)
		}
	}
	txn.close()
	logutil.BgLogger().Debug("[kv] rollback txn", zap.Uint64("txnStartTS", txn.StartTS()))
	if txn.isInternal() {
		metrics.TxnCmdHistogramWithRollbackInternal.Observe(time.Since(start).Seconds())
	} else {
		metrics.TxnCmdHistogramWithRollbackGeneral.Observe(time.Since(start).Seconds())
	}
	return nil
}

func (txn *KVTxn) rollbackPessimisticLocksBeforePrewrite(ctx context.Context) {
	if !txn.IsPessimistic() {
		return
	}
	if err := txn.rollbackPessimisticLocks(); err != nil {
		logutil.Logger(ctx).Warn("lock cleanup before prewrite failed", zap.Error(err))
	}
}

func (txn *KVTxn) rollbackPessimisticLocks() error {
	if txn.lockedCnt == 0 {
		return nil
	}
	ctx := context.WithValue(context.Background(), util.RequestSourceKey, *txn.RequestSource)
	bo := newCleanupBackoffer(ctx, cleanupMaxBackoff, txn.vars)
	if txn.interceptor != nil {
		// User has called txn.SetRPCInterceptor() to explicitly set an interceptor, we
		// need to bind it to ctx so that the internal client can perceive and execute
		// it before initiating an RPC request.
		bo.SetCtx(interceptor.WithRPCInterceptor(bo.GetCtx(), txn.interceptor))
	}
	keys := txn.collectLockedKeys()
	return txn.committer.pessimisticRollbackMutations(bo, &PlainMutations{keys: keys})
}

func (txn *KVTxn) collectLockedKeys() [][]byte {
	keys := make([][]byte, 0, txn.lockedCnt)
	buf := txn.GetMemBuffer().GetMemDB()
	var err error
	for it := buf.IterWithFlags(nil, nil); it.Valid(); err = it.Next() {
		_ = err
		if it.Flags().HasLocked() {
			keys = append(keys, it.Key())
		}
	}
	return keys
}

func (txn *KVTxn) isInternal() bool {
	return util.IsRequestSourceInternal(txn.RequestSource)
}

// TxnInfo is used to keep track the info of a committed transaction (mainly for diagnosis and testing)
type TxnInfo struct {
	TxnScope            string `json:"txn_scope"`
	StartTS             uint64 `json:"start_ts"`
	CommitTS            uint64 `json:"commit_ts"`
	TxnCommitMode       string `json:"txn_commit_mode"`
	AsyncCommitFallback bool   `json:"async_commit_fallback"`
	OnePCFallback       bool   `json:"one_pc_fallback"`
	ErrMsg              string `json:"error,omitempty"`
	Pipelined           bool   `json:"pipelined"`
	FlushWaitMs         int64  `json:"flush_wait_ms"`
}

func (txn *KVTxn) onCommitted(err error) {
	if txn.commitCallback != nil {
		isAsyncCommit := txn.committer.isAsyncCommit()
		isOnePC := txn.committer.isOnePC()

		commitMode := "2pc"
		if isOnePC {
			commitMode = "1pc"
		} else if isAsyncCommit {
			commitMode = "async_commit"
		}

		info := TxnInfo{
			TxnScope:            txn.GetScope(),
			StartTS:             txn.startTS,
			CommitTS:            txn.commitTS,
			TxnCommitMode:       commitMode,
			AsyncCommitFallback: txn.committer.hasTriedAsyncCommit && !isAsyncCommit,
			OnePCFallback:       txn.committer.hasTriedOnePC && !isOnePC,
			Pipelined:           txn.IsPipelined(),
			FlushWaitMs:         txn.GetMemBuffer().GetMetrics().WaitDuration.Milliseconds(),
		}
		if err != nil {
			info.ErrMsg = err.Error()
		}
		infoStr, err2 := json.Marshal(info)
		_ = err2
		txn.commitCallback(string(infoStr), err)
	}
}

// LockKeysWithWaitTime tries to lock the entries with the keys in KV store.
// lockWaitTime in ms, 0 means nowait lock.
func (txn *KVTxn) LockKeysWithWaitTime(ctx context.Context, lockWaitTime int64, keysInput ...[]byte) (err error) {
	txn.mu.Lock()
	err = txn.getTxnStateErr()
	txn.mu.Unlock()
	if err != nil {
		return err
	}

	forUpdateTs := txn.startTS
	if txn.IsPessimistic() {
		bo := retry.NewBackofferWithVars(context.Background(), TsoMaxBackoff, nil)
		forUpdateTs, err = txn.store.GetTimestampWithRetry(bo, txn.scope)
		if err != nil {
			return err
		}
	}
	return txn.LockKeys(ctx, tikv.NewLockCtx(forUpdateTs, lockWaitTime, time.Now()), keysInput...)
}

// StartAggressiveLocking makes the transaction enters aggressive locking state.
//
// Aggressive locking refers to the behavior that when a DML in a pessimistic transaction encounters write conflict,
// do not pessimistic-rollback them immediately; instead, keep the already-acquired locks and retry the statement.
// In this way, during retry, if it needs to acquire the same locks that was acquired in the previous execution, the
// lock RPC can be skipped. After finishing the execution, if some of the locks that were acquired in the previous
// execution but not needed in the current retried execution, they will be released.
//
// In aggressive locking state, keys locked by `LockKeys` will be recorded to a separated buffer. For `LockKeys`
// invocations that involves only one key, the pessimistic lock request will be performed in ForceLock mode
// (kvrpcpb.PessimisticLockWakeUpMode_WakeUpModeForceLock).
func (txn *KVTxn) StartAggressiveLocking() {
	if txn.IsInAggressiveLockingMode() {
		panic("Trying to start aggressive locking while it's already started")
	}
	txn.aggressiveLockingDisabled = txn.usesSharedLockPrimary
	if txn.aggressiveLockingDisabled {
		return
	}
	txn.aggressiveLockingContext = &aggressiveLockingContext{
		lastRetryUnnecessaryLocks: nil,
		currentLockedKeys:         make(map[string]tempLockBufferEntry),
		startTime:                 time.Now(),
	}
}

// RetryAggressiveLocking tells the transaction that the current statement will be retried (ends the current attempt
// and starts the next attempt).
// If some keys are already locked during the aggressive locking, after calling this function, these locks will then be
// regarded as being acquired in the previous attempt.
// If some locks is acquired in the previous attempt but not needed in the current attempt, after calling this function,
// these locks will then be released.
func (txn *KVTxn) RetryAggressiveLocking(ctx context.Context) {
	if txn.aggressiveLockingDisabled {
		return
	}
	if txn.aggressiveLockingContext == nil {
		panic("Trying to retry aggressive locking while it's not started")
	}
	txn.cleanupAggressiveLockingRedundantLocks(ctx)
	if txn.aggressiveLockingContext.assignedPrimaryKey {
		txn.aggressiveLockingContext.assignedPrimaryKey = false
		txn.aggressiveLockingContext.lastAssignedPrimaryKey = true
		// Do not reset the ttlManager immediately. Instead, we
		// will handle the case specially (see KVTxn.resetTTLManagerForAggressiveLockingMode).
		// See: https://github.com/pingcap/tidb/issues/58279
		txn.resetPrimary(true)
	}

	txn.aggressiveLockingContext.lastPrimaryKey = txn.aggressiveLockingContext.primaryKey
	txn.aggressiveLockingContext.primaryKey = nil

	txn.aggressiveLockingContext.lastAttemptStartTime = txn.aggressiveLockingContext.startTime
	txn.aggressiveLockingContext.startTime = time.Now()

	txn.aggressiveLockingContext.lastRetryUnnecessaryLocks = txn.aggressiveLockingContext.currentLockedKeys
	txn.aggressiveLockingContext.currentLockedKeys = make(map[string]tempLockBufferEntry)
}

// CancelAggressiveLocking cancels the current aggressive locking state. All pessimistic locks that were acquired
// during the aggressive locking state will be rolled back by PessimisticRollback.
func (txn *KVTxn) CancelAggressiveLocking(ctx context.Context) {
	if txn.aggressiveLockingDisabled {
		txn.aggressiveLockingDisabled = false
		return
	}
	if txn.aggressiveLockingContext == nil {
		panic("Trying to cancel aggressive locking while it's not started")
	}

	// Unset `aggressiveLockingContext` in a defer block to ensure it must be executed even it panicked on the half way.
	// It's because that if it's panicked by an OOM-kill of TiDB, it can then be recovered and the user can still
	// continue using the transaction's state.
	// The usage of `defer` can be removed once we have other way to avoid the panicking.
	// See: https://github.com/pingcap/tidb/issues/53540#issuecomment-2138089140
	// Currently the problem only exists in `DoneAggressiveLocking`, but we do the same to `CancelAggressiveLocking`
	// to the two function consistent, and prevent for new panics that might be introduced in the future.
	defer func() {
		txn.aggressiveLockingContext = nil
	}()

	txn.cleanupAggressiveLockingRedundantLocks(context.Background())
	if txn.aggressiveLockingContext.assignedPrimaryKey || txn.aggressiveLockingContext.lastAssignedPrimaryKey {
		txn.resetPrimary(false)
		txn.aggressiveLockingContext.assignedPrimaryKey = false
	}

	keys := make([][]byte, 0, len(txn.aggressiveLockingContext.currentLockedKeys))
	for key := range txn.aggressiveLockingContext.currentLockedKeys {
		keys = append(keys, []byte(key))
	}
	if len(keys) != 0 {
		// The committer must have been initialized if some keys are locked
		forUpdateTS := txn.committer.forUpdateTS
		if txn.aggressiveLockingContext.maxLockedWithConflictTS > forUpdateTS {
			forUpdateTS = txn.aggressiveLockingContext.maxLockedWithConflictTS
		}
		txn.asyncPessimisticRollback(context.Background(), keys, forUpdateTS)
		txn.lockedCnt -= len(keys)
	}
}

// DoneAggressiveLocking finishes the current aggressive locking. The locked keys will be moved to the membuffer as if
// these keys are locked in nomral way. If there's any unneeded locks, they will be released.
func (txn *KVTxn) DoneAggressiveLocking(ctx context.Context) {
	if txn.aggressiveLockingDisabled {
		txn.aggressiveLockingDisabled = false
		return
	}
	if txn.aggressiveLockingContext == nil {
		panic("Trying to finish aggressive locking while it's not started")
	}

	// Unset `aggressiveLockingContext` in a defer block to ensure it must be executed even it panicked on the half way.
	// It's because that if it's panicked by an OOM-kill of TiDB, it can then be recovered and the user can still
	// continue using the transaction's state.
	// The usage of `defer` can be removed once we have other way to avoid the panicking.
	// See: https://github.com/pingcap/tidb/issues/53540#issuecomment-2138089140
	defer func() {
		txn.aggressiveLockingContext = nil
	}()

	// If finally no key locked and ttlManager is just started during the current fair locking procedure, reset the
	// ttlManager as no key will be the primary.
	if txn.aggressiveLockingContext.lastAssignedPrimaryKey && !txn.aggressiveLockingContext.assignedPrimaryKey {
		txn.committer.reset()
	}

	txn.cleanupAggressiveLockingRedundantLocks(context.Background())

	if txn.forUpdateTSChecks == nil {
		txn.forUpdateTSChecks = make(map[string]uint64, len(txn.aggressiveLockingContext.currentLockedKeys))
	}

	memBuffer := txn.GetMemBuffer()
	for key, entry := range txn.aggressiveLockingContext.currentLockedKeys {
		setValExists := tikv.SetKeyLockedValueExists
		if (entry.HasCheckExistence || entry.HasReturnValue) && !entry.Value.Exists {
			setValExists = tikv.SetKeyLockedValueNotExists
		}
		memBuffer.UpdateFlags([]byte(key), tikv.SetKeyLocked, tikv.DelNeedCheckExists, setValExists)

		if _, ok := txn.forUpdateTSChecks[key]; !ok {
			txn.forUpdateTSChecks[key] = entry.ActualLockForUpdateTS
		}
	}
	if txn.aggressiveLockingContext.maxLockedWithConflictTS > 0 {
		// There are some keys locked so the committer must have been created.
		if txn.aggressiveLockingContext.maxLockedWithConflictTS > txn.committer.maxLockedWithConflictTS {
			txn.committer.maxLockedWithConflictTS = txn.aggressiveLockingContext.maxLockedWithConflictTS
		}
	}
}

// IsInAggressiveLockingMode checks if the transaction is currently in aggressive locking mode.
func (txn *KVTxn) IsInAggressiveLockingMode() bool {
	return txn.aggressiveLockingContext != nil
}

// IsInAggressiveLockingStage checks if a key is locked during the current aggressive locking stage.
func (txn *KVTxn) IsInAggressiveLockingStage(key []byte) bool {
	if txn.IsInAggressiveLockingMode() {
		_, ok := txn.aggressiveLockingContext.currentLockedKeys[string(key)]
		return ok
	}
	return false
}

func (txn *KVTxn) mayAggressiveLockingLastLockedKeysExpire() bool {
	ttl := atomic.LoadUint64(&ManagedLockTTL)
	return ttl <= math.MaxInt64 &&
		time.Since(txn.aggressiveLockingContext.lastAttemptStartTime).Milliseconds() >= int64(ttl)
}

func (txn *KVTxn) cleanupAggressiveLockingRedundantLocks(ctx context.Context) {
	if len(txn.aggressiveLockingContext.lastRetryUnnecessaryLocks) == 0 {
		return
	}
	keys := make([][]byte, 0, len(txn.aggressiveLockingContext.lastRetryUnnecessaryLocks))
	for keyStr := range txn.aggressiveLockingContext.lastRetryUnnecessaryLocks {
		key := []byte(keyStr)
		keys = append(keys, key)
	}
	if len(keys) != 0 {
		// The committer must have been initialized if some keys are locked
		forUpdateTS := txn.committer.forUpdateTS
		if txn.aggressiveLockingContext.maxLockedWithConflictTS > forUpdateTS {
			forUpdateTS = txn.aggressiveLockingContext.maxLockedWithConflictTS
		}
		txn.asyncPessimisticRollback(ctx, keys, forUpdateTS)
		txn.lockedCnt -= len(keys)
	}
}

func (txn *KVTxn) filterAggressiveLockedKeys(lockCtx *tikv.LockCtx, allKeys [][]byte) ([][]byte, error) {
	// In aggressive locking mode, we can skip locking if all of these conditions are met:
	// * The primary is unchanged during the current aggressive locking (which means primary is already set
	//   before the current aggressive locking or the selected primary is the same as that selected during the
	//   previous attempt).
	// * The key is already locked in the previous attempt.
	// * The time since last attempt is short enough so that the locks we acquired during last attempt is
	//   unlikely to be resolved by other transactions.

	// In case primary is not assigned in this phase, or primary is already set but unchanged, we don't need
	// to update the locks.
	canTrySkip := !txn.aggressiveLockingContext.assignedPrimaryKey || bytes.Equal(txn.aggressiveLockingContext.lastPrimaryKey, txn.aggressiveLockingContext.primaryKey)

	// Do not preallocate since in most cases the keys need to lock doesn't change during pessimistic-retry.
	keys := make([][]byte, 0)
	for _, k := range allKeys {
		keyStr := string(k)
		if lastResult, ok := txn.aggressiveLockingContext.lastRetryUnnecessaryLocks[keyStr]; ok {
			if lockCtx.ForUpdateTS < lastResult.Value.LockedWithConflictTS {
				// This should be an unreachable path.
				return nil, errors.Errorf("Txn %v Retrying aggressive locking with ForUpdateTS (%v) less than previous LockedWithConflictTS (%v)", txn.StartTS(), lockCtx.ForUpdateTS, lastResult.Value.LockedWithConflictTS)
			}
			delete(txn.aggressiveLockingContext.lastRetryUnnecessaryLocks, keyStr)
			if canTrySkip &&
				lastResult.trySkipLockingOnRetry(lockCtx.ReturnValues, lockCtx.CheckExistence) &&
				!txn.mayAggressiveLockingLastLockedKeysExpire() {
				// We can skip locking it since it's already locked during last attempt to aggressive locking, and
				// we already have the information that we need.
				if lockCtx.Values != nil {
					lockCtx.Values[keyStr] = lastResult.Value
				}
				txn.aggressiveLockingContext.currentLockedKeys[keyStr] = lastResult
				continue
			}
		}
		keys = append(keys, k)
	}

	return keys, nil
}

// collectAggressiveLockingStats collects statistics about aggressive locking and updates metrics if needed.
func (txn *KVTxn) collectAggressiveLockingStats(lockCtx *tikv.LockCtx, keys int, skippedLockKeys int, filteredAggressiveLockedKeysCount int, lockWakeUpMode kvrpcpb.PessimisticLockWakeUpMode) {
	if keys > 0 {
		lockCtx.Stats.AggressiveLockNewCount += keys - skippedLockKeys

		lockedWithConflictCount := 0
		for _, v := range lockCtx.Values {
			if v.LockedWithConflictTS != 0 {
				lockedWithConflictCount++
			}
		}
		lockCtx.Stats.LockedWithConflictCount += lockedWithConflictCount
		metrics.AggressiveLockedKeysLockedWithConflict.Add(float64(lockedWithConflictCount))

		if lockWakeUpMode == kvrpcpb.PessimisticLockWakeUpMode_WakeUpModeNormal {
			metrics.AggressiveLockedKeysNonForceLock.Add(float64(keys))
		}
	}

	lockCtx.Stats.AggressiveLockDerivedCount += filteredAggressiveLockedKeysCount
}

func (txn *KVTxn) exitAggressiveLockingIfInapplicable(ctx context.Context, lockCtx *tikv.LockCtx, keys [][]byte) error {
	if !txn.IsInAggressiveLockingMode() {
		return nil
	}
	if lockCtx.InShareMode && !lockCtx.AllowSharedLockPrimary {
		return errors.New("shared lock is not supported in aggressive/fair locking mode")
	}
	if lockCtx.InShareMode || len(keys) > 1 {
		// ForceLock supports one exclusive key. Transfer X locks already
		// acquired in this attempt to the membuffer before switching modes.
		txn.DoneAggressiveLocking(ctx)
		if lockCtx.InShareMode {
			txn.aggressiveLockingDisabled = true
		}
	}
	return nil
}

// LockKeys tries to lock the entries with the keys in KV store.
// lockCtx is the context for lock, lockCtx.lockWaitTime in ms
func (txn *KVTxn) LockKeys(ctx context.Context, lockCtx *tikv.LockCtx, keysInput ...[]byte) error {
	return txn.lockKeys(ctx, lockCtx, nil, keysInput...)
}

// LockKeysFunc tries to lock the entries with the keys in KV store.
// lockCtx is the context for lock, lockCtx.lockWaitTime in ms
// fn is a function which run before the lock is released.
func (txn *KVTxn) LockKeysFunc(ctx context.Context, lockCtx *tikv.LockCtx, fn func(), keysInput ...[]byte) error {
	return txn.lockKeys(ctx, lockCtx, fn, keysInput...)
}

func (txn *KVTxn) recordSharedLockAbort(err error) {
	if err == nil {
		return
	}
	var sharedLockLost *tikverr.ErrSharedLockLost
	var lockUpgradeConflict *tikverr.ErrLockUpgradeConflict
	if !errors.As(err, &sharedLockLost) && !errors.As(err, &lockUpgradeConflict) {
		return
	}
	txn.setSharedLockAbort(err)
}

func (txn *KVTxn) setSharedLockAbort(err error) error {
	txn.sharedLockAbortMu.Lock()
	defer txn.sharedLockAbortMu.Unlock()
	if txn.sharedLockAbortErr == nil {
		txn.sharedLockAbortErr = err
	}
	return txn.sharedLockAbortErr
}

func (txn *KVTxn) getSharedLockAbortErr() error {
	txn.sharedLockAbortMu.Lock()
	defer txn.sharedLockAbortMu.Unlock()
	return txn.sharedLockAbortErr
}

func (txn *KVTxn) getTxnStateErr() error {
	if txn.committer != nil && txn.committer.getUndeterminedErr() != nil {
		return errors.WithStack(tikverr.ErrResultUndetermined)
	}
	return txn.getSharedLockAbortErr()
}

func (txn *KVTxn) deadlockAbortsSharedTxn(lockCtx *tikv.LockCtx) bool {
	return txn.usesSharedLockPrimary || (lockCtx.InShareMode && lockCtx.AllowSharedLockPrimary)
}

// A statement retry cannot release previously returned shared reads. Preserve
// the deadlock diagnostic and poison the whole transaction when it is the victim.
func (txn *KVTxn) onLockDeadlock(lockCtx *tikv.LockCtx, dl *tikverr.ErrDeadlock, keys [][]byte) {
	if txn.deadlockAbortsSharedTxn(lockCtx) {
		dl.IsRetryable = false
		txn.setSharedLockAbort(dl)
	} else if hashInKeys(dl.DeadlockKeyHash, keys) {
		dl.IsRetryable = true
	}
	if lockCtx.OnDeadlock != nil {
		lockCtx.OnDeadlock(dl)
	}
}

func (txn *KVTxn) handlePessimisticLockError(
	ctx context.Context,
	lockCtx *tikv.LockCtx,
	keys [][]byte,
	allKeys [][]byte,
	lockWakeUpMode kvrpcpb.PessimisticLockWakeUpMode,
	lockTracker *pessimisticLockAttemptTracker,
	isUpgrade, hadPriorLock bool,
	err error,
) error {
	var unmarkKeys [][]byte
	memBuf := txn.us.GetMemBuffer()
	// Avoid data race with concurrent updates to the memBuf
	memBuf.RLock()
	for _, key := range keys {
		if txn.us.HasPresumeKeyNotExists(key) {
			unmarkKeys = append(unmarkKeys, key)
		}
	}
	memBuf.RUnlock()
	for _, key := range unmarkKeys {
		txn.us.UnmarkPresumeKeyNotExists(key)
	}

	if isUpgrade {
		if dl, ok := errors.Cause(err).(*tikverr.ErrDeadlock); ok {
			dl.IsRetryable = false
			txn.setSharedLockAbort(dl)
			if lockCtx.OnDeadlock != nil {
				lockCtx.OnDeadlock(dl)
			}
		}
		txn.recordSharedLockAbort(err)
		return err
	}

	abortSharedOnErr := txn.deadlockAbortsSharedTxn(lockCtx)
	writeConflict := tikverr.IsErrWriteConflict(err)
	keyMayBeLocked := !writeConflict && !tikverr.IsErrKeyExist(err)
	isZeroLockErr := !keyMayBeLocked ||
		errors.Is(err, tikverr.ErrLockAcquireFailAndNoWaitSet) ||
		errors.Is(err, tikverr.ErrLockWaitTimeout)
	normalMode := lockWakeUpMode == kvrpcpb.PessimisticLockWakeUpMode_WakeUpModeNormal
	provablyNoLock := !hadPriorLock && len(allKeys) == len(keys) &&
		lockTracker.provablyLockedZeroKeys(isZeroLockErr && normalMode && !txn.IsInAggressiveLockingMode())
	// After a retry, neither WriteConflict nor KeyExist rules out a lock
	// from an earlier attempt, even for a single key.
	if !provablyNoLock && (hadPriorLock || len(keys) > 1 || keyMayBeLocked || (abortSharedOnErr && normalMode)) {
		dl, isDeadlock := errors.Cause(err).(*tikverr.ErrDeadlock)
		if isDeadlock {
			txn.onLockDeadlock(lockCtx, dl, keys)
		}

		// TODO: It's possible that there are some locks successfully locked with conflict but the client didn't
		//   receive the response due to RPC error. In case the lost LockedWithConflictTS > any received
		//   LockedWithConflictTS, it might not be successfully rolled back here.
		rollbackForUpdateTS := lockCtx.ForUpdateTS
		if lockCtx.MaxLockedWithConflictTS > rollbackForUpdateTS {
			rollbackForUpdateTS = lockCtx.MaxLockedWithConflictTS
		}
		rollback := txn.startAsyncPessimisticRollback(ctx, allKeys, rollbackForUpdateTS, lockCtx.InShareMode, abortSharedOnErr)
		txn.lockedCnt -= len(allKeys) - len(keys)
		if txn.IsInAggressiveLockingMode() {
			for _, k := range allKeys {
				delete(txn.aggressiveLockingContext.currentLockedKeys, string(k))
			}
		}

		if isDeadlock {
			logutil.Logger(ctx).Debug("deadlock error received", zap.Uint64("startTS", txn.startTS), zap.Stringer("deadlockInfo", dl))
			if dl.IsRetryable {
				// Wait for the pessimistic rollback to finish before we retry the statement.
				if waitErr := txn.waitForRollback(ctx, lockCtx, rollback, rollback.soleKey, false, false); waitErr != nil {
					err = waitErr
				} else {
					// Sleep a little, wait for the other transaction that blocked by this transaction to acquire the lock.
					time.Sleep(time.Millisecond * 5)
					if _, err := util.EvalFailpoint("SingleStmtDeadLockRetrySleep"); err == nil {
						time.Sleep(300 * time.Millisecond)
					}
				}
			}
		} else if writeConflict && abortSharedOnErr {
			if waitErr := txn.waitForRollback(ctx, lockCtx, rollback, rollback.soleKey, true, false); waitErr != nil {
				err = waitErr
			}
		}
	}
	return err
}

func (txn *KVTxn) lockPessimisticKeyGroup(
	ctx context.Context,
	lockCtx *tikv.LockCtx,
	keys [][]byte,
	isUpgrade bool,
) (int, error) {
	bo := retry.NewBackofferWithVars(ctx, pessimisticLockMaxBackoff, txn.vars)
	txn.committer.isFirstLock = txn.lockedCnt == 0 && len(keys) == 1
	lockTracker := &pessimisticLockAttemptTracker{}
	err := txn.committer.pessimisticLockMutations(bo, lockCtx, kvrpcpb.PessimisticLockWakeUpMode_WakeUpModeNormal, &PlainMutations{keys: keys}, isUpgrade, lockTracker)
	if lockCtx.Stats != nil && bo.GetTotalSleep() > 0 {
		atomic.AddInt64(&lockCtx.Stats.BackoffTime, int64(bo.GetTotalSleep())*int64(time.Millisecond))
		lockCtx.Stats.Mu.Lock()
		lockCtx.Stats.Mu.BackoffTypes = append(lockCtx.Stats.Mu.BackoffTypes, bo.GetTypes()...)
		lockCtx.Stats.Mu.Unlock()
	}
	if err != nil {
		return 0, txn.handlePessimisticLockError(
			ctx, lockCtx, keys, keys, kvrpcpb.PessimisticLockWakeUpMode_WakeUpModeNormal,
			lockTracker, isUpgrade, false, err,
		)
	}

	checkedExistence := lockCtx.CheckExistence
	skippedLockKeys := 0
	memBuf := txn.us.GetMemBuffer()
	for _, key := range keys {
		valExists := true
		if val, ok := lockCtx.Values[string(key)]; ok {
			if lockCtx.ReturnValues || checkedExistence || val.LockedWithConflictTS != 0 {
				if !val.Exists {
					valExists = false
				}
			}
		}

		if lockCtx.LockOnlyIfExists && !valExists {
			skippedLockKeys++
			continue
		}

		setValExists := tikv.SetKeyLockedValueExists
		if !valExists {
			setValExists = tikv.SetKeyLockedValueNotExists
		}
		memBuf.UpdateFlags(key, tikv.SetKeyLocked, tikv.DelNeedCheckExists, setValExists, tikv.SetKeyLockedInExclusiveMode)
	}
	if !isUpgrade {
		txn.lockedCnt += len(keys) - skippedLockKeys
	}
	return skippedLockKeys, nil
}

func (txn *KVTxn) lockKeysWithSharedLockUpgrade(
	ctx context.Context,
	lockCtx *tikv.LockCtx,
	normalExclusiveKeys [][]byte,
	upgradeKeys [][]byte,
) error {
	if txn.committer == nil {
		var sessionID uint64
		val := ctx.Value(util.SessionID)
		if val != nil {
			sessionID = val.(uint64)
		}
		var err error
		txn.committer, err = newTwoPhaseCommitter(txn, sessionID)
		if err != nil {
			return err
		}
	}

	assignedPrimaryKey := false
	totalKeys := len(normalExclusiveKeys) + len(upgradeKeys)
	if txn.committer.primaryKey == nil {
		if len(normalExclusiveKeys) == 0 {
			return errors.New("pessimistic lock in share mode requires primary key to be selected")
		}
		assignedPrimaryKey = true
		txn.selectPrimaryForPessimisticLock(normalExclusiveKeys)
	}

	txn.committer.forUpdateTS = lockCtx.ForUpdateTS
	lockCtx.Stats = &util.LockKeysDetails{
		LockKeys:    int32(totalKeys),
		ResolveLock: util.ResolveLockDetail{},
	}

	lockedInThisCall := 0
	if len(normalExclusiveKeys) > 0 {
		skipped, err := txn.lockPessimisticKeyGroup(ctx, lockCtx, normalExclusiveKeys, false)
		if err != nil {
			if assignedPrimaryKey && lockedInThisCall == 0 {
				txn.resetPrimary(false)
			}
			return err
		}
		lockedInThisCall += len(normalExclusiveKeys) - skipped
	}

	for _, key := range upgradeKeys {
		skipped, err := txn.lockPessimisticKeyGroup(ctx, lockCtx, [][]byte{key}, true)
		if err != nil {
			if assignedPrimaryKey && lockedInThisCall == 0 {
				txn.resetPrimary(false)
			}
			return err
		}
		lockedInThisCall += 1 - skipped
	}

	if assignedPrimaryKey && lockCtx.LockOnlyIfExists {
		if totalKeys != 1 {
			panic("LockOnlyIfExists only assigns the primary key when locking only one key")
		}
		txn.unsetPrimaryKeyIfNeeded(lockCtx)
	}
	return nil
}

// A shared lock must prewrite as Op_SharedLock in initKeysAndMutations.
func (txn *KVTxn) checkSharedLockBuffer(ctx context.Context, key []byte, flags tikv.KeyFlags) error {
	value, err := txn.GetMemBuffer().GetLocal(ctx, key)
	if tikverr.IsErrNotFound(err) {
		return nil // Flags only.
	}
	if err != nil {
		return err
	}
	var filtered bool
	if txn.kvFilter != nil {
		filtered, err = txn.kvFilter.IsUnnecessaryKeyValue(key, value, flags)
		if err != nil {
			return err
		}
	}
	if len(value) == 0 && filtered {
		return errors.New("cannot acquire a shared lock on a filtered delete skipped by prewrite")
	}
	if !filtered && (len(value) > 0 || !flags.HasNewlyInserted()) {
		return errors.New("buffered write requires an exclusive lock before a shared read")
	}
	return nil
}

func (txn *KVTxn) lockKeys(ctx context.Context, lockCtx *tikv.LockCtx, fn func(), keysInput ...[]byte) error {
	if txn.interceptor != nil {
		// User has called txn.SetRPCInterceptor() to explicitly set an interceptor, we
		// need to bind it to ctx so that the internal client can perceive and execute
		// it before initiating an RPC request.
		ctx = interceptor.WithRPCInterceptor(ctx, txn.interceptor)
	}

	ctx = context.WithValue(ctx, util.RequestSourceKey, *txn.RequestSource)
	// Exclude keys that are already locked.
	var err error
	keys := make([][]byte, 0, len(keysInput))
	startTime := time.Now()
	txn.mu.Lock()
	defer txn.mu.Unlock()
	// Report the lock history after the Region workers finish, while txn.mu
	// still prevents another LockKeys call from growing the buffer.
	if txn.rowVersions != nil {
		defer txn.notifyMemoryChange()
	}
	if fn != nil {
		defer fn()
	}

	if err := txn.getTxnStateErr(); err != nil {
		return err
	}
	if !txn.IsPessimistic() && txn.IsInAggressiveLockingMode() {
		return errors.New("trying to perform aggressive locking in optimistic transaction")
	}
	if lockCtx.InShareMode && txn.IsPipelined() {
		return errors.New("shared lock is not supported in pipelined transaction")
	}
	nativeSharedRead := lockCtx.InShareMode && lockCtx.AllowSharedLockPrimary
	if nativeSharedRead && lockCtx.ForUpdateTS == 0 {
		return errors.New("shared primary lock requires ForUpdateTS to be greater than zero")
	}
	if err := txn.exitAggressiveLockingIfInapplicable(ctx, lockCtx, keysInput); err != nil {
		return err
	}
	if err := txn.waitForPendingRollbacks(ctx, lockCtx, keysInput, nativeSharedRead); err != nil {
		return err
	}

	defer func() {
		if lockCtx.InShareMode {
			if txn.isInternal() {
				metrics.TxnCmdHistogramWithSharedLockKeysInternal.Observe(time.Since(startTime).Seconds())
			} else {
				metrics.TxnCmdHistogramWithSharedLockKeysGeneral.Observe(time.Since(startTime).Seconds())
			}
		} else {
			if txn.isInternal() {
				metrics.TxnCmdHistogramWithLockKeysInternal.Observe(time.Since(startTime).Seconds())
			} else {
				metrics.TxnCmdHistogramWithLockKeysGeneral.Observe(time.Since(startTime).Seconds())
			}
		}
		if lockCtx.Stats != nil {
			lockCtx.Stats.TotalTime = time.Since(startTime)
			ctxValue := ctx.Value(util.LockKeysDetailCtxKey)
			if ctxValue != nil {
				lockKeysDetail := ctxValue.(**util.LockKeysDetails)
				*lockKeysDetail = lockCtx.Stats
			}
		}
	}()

	if lockCtx.InShareMode {
		// create shared lock span in tracing.
		if span := opentracing.SpanFromContext(ctx); span != nil && span.Tracer() != nil {
			span1 := span.Tracer().StartSpan("Shared Lock", opentracing.ChildOf(span.Context()))
			defer span1.Finish()
			ctx = opentracing.ContextWithSpan(ctx, span1)
		}
	}

	memBuf := txn.us.GetMemBuffer()
	// Avoid data race with concurrent updates to the memBuf
	memBuf.RLock()
	upgradeKeys := make([][]byte, 0, len(keysInput))
	enableSharedLockPrimary := false
	hadPriorLock := false
	for _, key := range keysInput {
		// The value of lockedMap is only used by pessimistic transactions.
		var valueExist, locked, lockedInShareMode, checkKeyExists bool
		if flags, err := memBuf.GetFlags(key); err == nil {
			locked = flags.HasLocked()
			lockedInShareMode = flags.HasLockedInShareMode()
			valueExist = flags.HasLockedValueExists()
			checkKeyExists = flags.HasNeedCheckExists()
			if lockCtx.InShareMode && txn.IsPessimistic() && (!locked || lockedInShareMode) {
				if err := txn.checkSharedLockBuffer(ctx, key, flags); err != nil {
					memBuf.RUnlock()
					return err
				}
			}
		}

		if lockedInShareMode && nativeSharedRead {
			enableSharedLockPrimary = true
		}
		upgradeCandidate := lockedInShareMode && !lockCtx.InShareMode
		if upgradeCandidate {
			if !txn.IsPessimistic() || (!txn.usesSharedLockPrimary && !lockCtx.AllowSharedLockUpgrade) {
				memBuf.RUnlock()
				return errors.New("upgrading a shared lock to an exclusive lock is not supported")
			}
			if txn.IsInAggressiveLockingMode() {
				memBuf.RUnlock()
				return errors.New("shared lock upgrade is not supported in aggressive/fair locking mode")
			}
		}

		// If the key is locked in the current aggressive locking stage, override the information in memBuf.
		isInLastAggressiveLockingStage := false
		if txn.IsInAggressiveLockingMode() {
			if entry, ok := txn.aggressiveLockingContext.currentLockedKeys[string(key)]; ok {
				locked = true
				valueExist = entry.Value.Exists
			} else if entry, ok := txn.aggressiveLockingContext.lastRetryUnnecessaryLocks[string(key)]; ok {
				locked = true
				valueExist = entry.Value.Exists
				isInLastAggressiveLockingStage = true
				// The retry filter removes this lock even if it must be requested again.
				hadPriorLock = true
			}
		}

		if upgradeCandidate {
			upgradeKeys = append(upgradeKeys, key)
		} else if !locked || isInLastAggressiveLockingStage {
			// Locks acquired in the previous aggressive locking stage might need to be updated later in
			// `filterAggressiveLockedKeys`.
			keys = append(keys, key)
		}
		if locked && txn.IsPessimistic() {
			if checkKeyExists && valueExist {
				alreadyExist := kvrpcpb.AlreadyExist{Key: key}
				e := &tikverr.ErrKeyExist{AlreadyExist: &alreadyExist}
				memBuf.RUnlock()
				return txn.committer.extractKeyExistsErr(e)
			}
		}
		if lockCtx.ReturnValues && locked && !upgradeCandidate {
			keyStr := string(key)
			// An already locked key can not return values, we add an entry to let the caller get the value
			// in other ways.
			lockCtx.Values[keyStr] = tikv.ReturnedValue{AlreadyLocked: true}
		}
	}
	memBuf.RUnlock()

	if len(keys) == 0 && len(upgradeKeys) == 0 {
		if enableSharedLockPrimary {
			txn.usesSharedLockPrimary = true
		}
		return nil
	}
	if len(upgradeKeys) > 0 && lockCtx.ForUpdateTS == 0 {
		return errors.New("shared lock upgrade requires ForUpdateTS to be greater than zero")
	}
	if lockCtx.LockOnlyIfExists {
		var lockKey []byte
		if len(keys) > 0 {
			lockKey = keys[0]
		} else {
			lockKey = upgradeKeys[0]
		}
		if !lockCtx.ReturnValues {
			return &tikverr.ErrLockOnlyIfExistsNoReturnValue{
				StartTS:     txn.startTS,
				ForUpdateTs: lockCtx.ForUpdateTS,
				LockKey:     lockKey,
			}
		}
		// It can't transform LockOnlyIfExists mode to normal mode. If so, it can add a lock to a key
		// which doesn't exist in tikv. TiDB should ensure that primary key must be set when it sends
		// a LockOnlyIfExists pessimistic lock request.
		if (txn.committer == nil || txn.committer.primaryKey == nil) && len(keys)+len(upgradeKeys) > 1 {
			return &tikverr.ErrLockOnlyIfExistsNoPrimaryKey{
				StartTS:     txn.startTS,
				ForUpdateTs: lockCtx.ForUpdateTS,
				LockKey:     lockKey,
			}
		}
	}
	if len(upgradeKeys) > 0 {
		if len(keys) > 0 {
			keys = deduplicateKeys(keys)
		}
		upgradeKeys = deduplicateKeys(upgradeKeys)
		return txn.lockKeysWithSharedLockUpgrade(ctx, lockCtx, keys, upgradeKeys)
	}
	keys = deduplicateKeys(keys)
	checkedExistence := false
	filteredAggressiveLockedKeysCount := 0
	var assignedPrimaryKey bool
	lockWakeUpMode := kvrpcpb.PessimisticLockWakeUpMode_WakeUpModeNormal
	if txn.IsPessimistic() && lockCtx.ForUpdateTS > 0 {
		if txn.committer == nil {
			// sessionID is used for log.
			var sessionID uint64
			var err error
			val := ctx.Value(util.SessionID)
			if val != nil {
				sessionID = val.(uint64)
			}
			txn.committer, err = newTwoPhaseCommitter(txn, sessionID)
			if err != nil {
				return err
			}
		}
		if txn.committer.primaryKey == nil {
			if lockCtx.InShareMode && !lockCtx.AllowSharedLockPrimary {
				return errors.New("pessimistic lock in share mode requires primary key to be selected")
			}
			assignedPrimaryKey = true
			txn.selectPrimaryForPessimisticLock(keys)
		}

		txn.committer.forUpdateTS = lockCtx.ForUpdateTS

		allKeys := keys
		lockCtx.Stats = &util.LockKeysDetails{
			LockKeys:    int32(len(keys)),
			ResolveLock: util.ResolveLockDetail{},
		}

		// If aggressive locking is enabled, and we don't need to update the primary for all locks, we can avoid sending
		// RPC to those already locked keys.
		if txn.IsInAggressiveLockingMode() {
			keys, err = txn.filterAggressiveLockedKeys(lockCtx, allKeys)
			if err != nil {
				return err
			}

			filteredAggressiveLockedKeysCount = len(allKeys) - len(keys)
			metrics.AggressiveLockedKeysDerived.Add(float64(filteredAggressiveLockedKeysCount))
			metrics.AggressiveLockedKeysNew.Add(float64(len(keys)))

			txn.resetTTLManagerForAggressiveLockingMode(len(keys) != 0, assignedPrimaryKey)

			if len(keys) == 0 {
				if lockCtx.Stats != nil {
					txn.collectAggressiveLockingStats(lockCtx, 0, 0, filteredAggressiveLockedKeysCount, lockWakeUpMode)
				}
				return nil
			}
		}

		if txn.IsInAggressiveLockingMode() && len(keys) == 1 {
			lockWakeUpMode = kvrpcpb.PessimisticLockWakeUpMode_WakeUpModeForceLock
		}
		bo := retry.NewBackofferWithVars(ctx, pessimisticLockMaxBackoff, txn.vars)
		// If the number of keys greater than 1, it can be on different region,
		// concurrently execute on multiple regions may lead to deadlock.
		txn.committer.isFirstLock = txn.lockedCnt == 0 && len(keys) == 1
		lockTracker := &pessimisticLockAttemptTracker{}
		err = txn.committer.pessimisticLockMutations(bo, lockCtx, lockWakeUpMode, &PlainMutations{keys: keys}, false, lockTracker)
		if lockCtx.Stats != nil && bo.GetTotalSleep() > 0 {
			atomic.AddInt64(&lockCtx.Stats.BackoffTime, int64(bo.GetTotalSleep())*int64(time.Millisecond))
			lockCtx.Stats.Mu.Lock()
			lockCtx.Stats.Mu.BackoffTypes = append(lockCtx.Stats.Mu.BackoffTypes, bo.GetTypes()...)
			lockCtx.Stats.Mu.Unlock()
		}
		if txn.IsInAggressiveLockingMode() {
			if txn.aggressiveLockingContext.maxLockedWithConflictTS < lockCtx.MaxLockedWithConflictTS {
				txn.aggressiveLockingContext.maxLockedWithConflictTS = lockCtx.MaxLockedWithConflictTS
			}
		}
		if err != nil {
			err = txn.handlePessimisticLockError(
				ctx, lockCtx, keys, allKeys, lockWakeUpMode,
				lockTracker, false, hadPriorLock, err,
			)
			if assignedPrimaryKey {
				// unset the primary key and stop heartbeat if we assigned primary key when failed to lock it.
				txn.resetPrimary(false)
			}
			return err
		}

		if lockCtx.CheckExistence {
			checkedExistence = true
		}
	}
	if assignedPrimaryKey && lockCtx.LockOnlyIfExists {
		if len(keys) != 1 {
			panic("LockOnlyIfExists only assigns the primary key when locking only one key")
		}
		txn.unsetPrimaryKeyIfNeeded(lockCtx)
	}
	skippedLockKeys := 0
	err = nil
	for _, key := range keys {
		valExists := true
		// PointGet and BatchPointGet will return value in pessimistic lock response, the value may not exist.
		// For other lock modes, the locked key values always exist.
		keyStr := string(key)
		var val tikv.ReturnedValue
		var ok bool
		if val, ok = lockCtx.Values[keyStr]; ok {
			if lockCtx.ReturnValues || checkedExistence || val.LockedWithConflictTS != 0 {
				if !val.Exists {
					valExists = false
				}
			}
		}

		// note that lock_only_if_exists guarantees the response tells us whether the value exists
		if lockCtx.LockOnlyIfExists && !valExists {
			skippedLockKeys++
			continue
		}

		if txn.IsInAggressiveLockingMode() {
			actualForUpdateTS := lockCtx.ForUpdateTS
			if val.LockedWithConflictTS > actualForUpdateTS {
				actualForUpdateTS = val.LockedWithConflictTS
			} else if val.LockedWithConflictTS != 0 {
				// If LockedWithConflictTS is not zero, it must indicate that there's a version of the key whose
				// commitTS is greater than lockCtx.ForUpdateTS. Therefore, this branch should never be executed.
				err = errors.Errorf("pessimistic lock request to key %v returns LockedWithConflictTS(%v) not greater than requested ForUpdateTS(%v)",
					redact.Key(key), val.LockedWithConflictTS, lockCtx.ForUpdateTS)
			}
			txn.aggressiveLockingContext.currentLockedKeys[keyStr] = tempLockBufferEntry{
				HasReturnValue:        lockCtx.ReturnValues,
				HasCheckExistence:     lockCtx.CheckExistence,
				Value:                 val,
				ActualLockForUpdateTS: actualForUpdateTS,
			}
			txn.aggressiveLockingDirty.Store(true)
		} else {
			setValExists := tikv.SetKeyLockedValueExists
			if !valExists {
				setValExists = tikv.SetKeyLockedValueNotExists
			}
			setLockMode := tikv.SetKeyLockedInExclusiveMode
			if lockCtx.InShareMode && txn.IsPessimistic() {
				setLockMode = tikv.SetKeyLockedInShareMode
				if lockCtx.AllowSharedLockPrimary {
					enableSharedLockPrimary = true
				}
			}
			memBuf.UpdateFlags(key, tikv.SetKeyLocked, tikv.DelNeedCheckExists, setValExists, setLockMode)
		}
	}
	if err != nil {
		return err
	}
	if enableSharedLockPrimary {
		txn.usesSharedLockPrimary = true
	}

	// Update statistics information.
	txn.lockedCnt += len(keys) - skippedLockKeys
	if txn.IsInAggressiveLockingMode() && lockCtx.Stats != nil {
		txn.collectAggressiveLockingStats(lockCtx, len(keys), skippedLockKeys, filteredAggressiveLockedKeysCount, lockWakeUpMode)
	}
	return nil
}

// resetPrimary resets the primary. It's used when the first LockKeys call in a transaction is failed, or need to be
// rolled back for some reason (e.g. TiDB may perform statement rollback), in which case the primary will be unlocked
// another key may be chosen as the new primary.
func (txn *KVTxn) resetPrimary(keepTTLManager bool) {
	txn.committer.primaryKey = nil
	if !keepTTLManager {
		txn.committer.reset()
	}
}

// resetTTLManagerForAggressiveLockingMode is used in a fair locking procedure to reset the ttlManager when necessary.
// This function is only used during the LockKeys invocation. The parameter hasNewLockToAcquire indicates whether
// there are any key needs to be locked in the current LockKeys call, after filtering out those that have already been
// locked before the most recent RetryAggressiveLocking. The parameter assignedPrimary is whether the primary is
// just assigned in the current LockKeys invocation where this function is called.
// Also note that this function is not the only path that fair locking resets the ttlManager. DoneAggressiveLocking may
// also stop the ttlManager if no key is locked after exiting.
func (txn *KVTxn) resetTTLManagerForAggressiveLockingMode(hasNewLockToAcquire bool, assignedPrimary bool) {
	if !txn.IsInAggressiveLockingMode() {
		// Not supposed to be called in a non fair locking context
		return
	}
	// * When there's no new lock to acquire, assume the primary key is not changed in this case. Keep the ttlManager
	//   running.
	// * When the current LockKeys invocation didn't trigger assigning primary, it's sure that we shouldn't reset
	//   the ttlManager this time.
	// * When there is key to write:
	//   * If the primary key is not changed, also keep the ttlManager running. Then, when sending the
	//     acquirePessimisticLock requests, it will call ttlManager.run() again, but it's reentrant and will do nothing
	//     as the ttlManager is already running.
	//   * If the primary key is changed, the ttlManager will need to run on the new primary key instead. Reset it.
	//     Note that primaryKey != lastPrimaryKey is true when LockKeys is called the second time in the same
	//     aggressive locking stage, in which case the ttlManager should not be reset. This case is excluded by checking
	//     assignedPrimary.
	if hasNewLockToAcquire && assignedPrimary && !bytes.Equal(txn.aggressiveLockingContext.primaryKey, txn.aggressiveLockingContext.lastPrimaryKey) {
		txn.committer.reset()
	}
}

func (txn *KVTxn) selectPrimaryForPessimisticLock(sortedKeys [][]byte) {
	if txn.IsInAggressiveLockingMode() {
		lastPrimaryKey := txn.aggressiveLockingContext.lastPrimaryKey
		if lastPrimaryKey != nil {
			foundIdx := sort.Search(len(sortedKeys), func(i int) bool {
				return bytes.Compare(sortedKeys[i], lastPrimaryKey) >= 0
			})
			if foundIdx < len(sortedKeys) && bytes.Equal(sortedKeys[foundIdx], lastPrimaryKey) {
				// The last selected primary is included in the current list of keys we are going to lock. Select it
				// as the primary.
				txn.committer.primaryKey = sortedKeys[foundIdx]
				txn.aggressiveLockingContext.assignedPrimaryKey = true
				txn.aggressiveLockingContext.primaryKey = sortedKeys[foundIdx]
			} else {
				txn.committer.primaryKey = sortedKeys[0]
				txn.aggressiveLockingContext.assignedPrimaryKey = true
				txn.aggressiveLockingContext.primaryKey = sortedKeys[0]
			}
		} else {
			txn.committer.primaryKey = sortedKeys[0]
			txn.aggressiveLockingContext.assignedPrimaryKey = true
			txn.aggressiveLockingContext.primaryKey = sortedKeys[0]
		}
	} else {
		txn.committer.primaryKey = bytes.Clone(sortedKeys[0])
	}
}

type aggressiveLockingContext struct {
	lastRetryUnnecessaryLocks map[string]tempLockBufferEntry
	lastPrimaryKey            []byte
	lastAssignedPrimaryKey    bool
	lastAttemptStartTime      time.Time

	currentLockedKeys       map[string]tempLockBufferEntry
	maxLockedWithConflictTS uint64
	assignedPrimaryKey      bool
	primaryKey              []byte
	startTime               time.Time
}

// unsetPrimaryKeyIfNeed is used to unset primary key of the transaction after performing LockOnlyIfExists.
// When locking only one key with LockOnlyIfExists flag, the key will be selected as primary if
// it's the first lock of the transaction. If the key doesn't exist on TiKV, the key won't be
// locked, in which case we should unset the primary of the transaction.
// The caller must ensure the conditions below:
// (1) only one key to be locked (2) primary is not selected before (2) with LockOnlyIfExists
func (txn *KVTxn) unsetPrimaryKeyIfNeeded(lockCtx *tikv.LockCtx) {
	if val, ok := lockCtx.Values[string(txn.committer.primaryKey)]; ok {
		if !val.Exists {
			txn.committer.primaryKey = nil
			txn.committer.reset()
		}
	}
}

// deduplicateKeys deduplicate the keys, it use sort instead of map to avoid memory allocation.
func deduplicateKeys(keys [][]byte) [][]byte {
	if len(keys) == 1 {
		return keys
	}

	slices.SortFunc(keys, func(i, j []byte) int {
		return bytes.Compare(i, j)
	})
	deduped := keys[:1]
	for i := 1; i < len(keys); i++ {
		if !bytes.Equal(deduped[len(deduped)-1], keys[i]) {
			deduped = append(deduped, keys[i])
		}
	}
	return deduped
}

const pessimisticRollbackMaxBackoff = 20000

// newCleanupBackoffer preserves the transaction's retry settings while preventing
// a query kill signal from aborting compensating cleanup such as pessimistic lock
// rollback. Cleanup is still bounded by the backoff limit and context.
func newCleanupBackoffer(ctx context.Context, maxSleep int, vars *tikv.Variables) *retry.Backoffer {
	if vars == nil {
		return retry.NewBackofferWithVars(ctx, maxSleep, nil)
	}
	cleanupVars := *vars
	cleanupVars.Killed = nil
	cleanupVars.KillSignalHandler = nil
	return retry.NewBackofferWithVars(ctx, maxSleep, &cleanupVars)
}

type pessimisticRollbackResult struct {
	done             chan struct{}
	err              error  // published by closing done
	soleKey          []byte // Only a single-key rollback identifies a key without an overlap.
	forUpdateTS      uint64
	isShared         bool
	abortSharedOnErr bool
}

func (r *pessimisticRollbackResult) sharedLockAbortErr(startTS uint64, key []byte) error {
	lost := tikverr.ExtractKeyErr(&kvrpcpb.KeyError{
		SharedLockLost: &kvrpcpb.SharedLockLost{
			StartTs: startTS,
			Key:     bytes.Clone(key),
		},
	})
	// Wrap only the lost lock so a retryable rollback error cannot trigger a retry.
	if redact.NeedRedact() {
		return errors.WithMessagef(lost, "pessimistic rollback failed (%T)", errors.Cause(r.err))
	}
	return errors.WithMessagef(lost, "pessimistic rollback failed (%v)", r.err)
}

func (txn *KVTxn) rollbackDoneErr(rollback *pessimisticRollbackResult, key []byte, abortSharedOnErr bool) error {
	if rollback.err == nil {
		return nil
	}
	if abortSharedOnErr {
		return txn.setSharedLockAbort(rollback.sharedLockAbortErr(txn.startTS, key))
	}
	return rollback.err
}

func (txn *KVTxn) waitForRollback(
	ctx context.Context,
	lockCtx *tikv.LockCtx,
	rollback *pessimisticRollbackResult,
	key []byte,
	abortSharedOnErr, respectLockWaitBudget bool,
) error {
	select {
	case <-rollback.done:
		return txn.rollbackDoneErr(rollback, key, abortSharedOnErr)
	default:
	}

	// Commit only observes its context. Statement cleanup observes execution
	// deadlines and kill signals, but only a new lock consumes the lock budget.
	var deadline time.Time
	now := time.Now()
	if lockCtx != nil {
		deadline = lockCtx.MaxExecutionDeadline
		if err := checkMaxExecutionTimeExceeded(lockCtx, now); err != nil {
			return err
		}
	}
	if respectLockWaitBudget {
		wait := lockCtx.LockWaitTime()
		if wait == tikv.LockNoWait {
			return errors.WithStack(tikverr.ErrLockAcquireFailAndNoWaitSet)
		}
		if wait != tikv.LockAlwaysWait {
			if lockCtx.WaitStartTime.IsZero() {
				lockCtx.WaitStartTime = now
			}
			lockDeadline := lockCtx.WaitStartTime.Add(time.Duration(wait) * time.Millisecond)
			if wait == 0 || !now.Before(lockDeadline) {
				return errors.WithStack(tikverr.ErrLockWaitTimeout)
			}
			if deadline.IsZero() || lockDeadline.Before(deadline) {
				deadline = lockDeadline
			}
		}
	}
	var deadlineCh <-chan time.Time
	if !deadline.IsZero() {
		timer := time.NewTimer(time.Until(deadline))
		defer timer.Stop()
		deadlineCh = timer.C
	}
	var killBo *retry.Backoffer
	var killCh <-chan time.Time
	if lockCtx != nil && txn.vars != nil && (txn.vars.Killed != nil || txn.vars.KillSignalHandler != nil) {
		killBo = retry.NewBackofferWithVars(ctx, 0, txn.vars)
		if err := killBo.CheckKilled(); err != nil {
			return err
		}
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		killCh = ticker.C
	}
	for {
		select {
		case <-rollback.done:
			if deadline.IsZero() || time.Now().Before(deadline) {
				return txn.rollbackDoneErr(rollback, key, abortSharedOnErr)
			}
		case <-ctx.Done():
			return ctx.Err()
		case <-killCh:
			if err := killBo.CheckKilled(); err != nil {
				return err
			}
			continue
		case <-deadlineCh:
		}
		// Both channels may be ready. A published rollback failure takes
		// precedence over timeout, but a successful rollback cannot extend the budget.
		select {
		case <-rollback.done:
			if err := txn.rollbackDoneErr(rollback, key, abortSharedOnErr); err != nil {
				return err
			}
		default:
		}
		if err := checkMaxExecutionTimeExceeded(lockCtx, deadline); err != nil {
			return err
		}
		return errors.WithStack(tikverr.ErrLockWaitTimeout)
	}
}

// Wait for any in-flight asynchronous pessimistic rollbacks (from either normal
// multi-key lock failures or aggressive locking retries) that could interfere
// with the keys being locked.
func (txn *KVTxn) waitForPendingRollbacks(ctx context.Context, lockCtx *tikv.LockCtx, keys [][]byte, nativeSharedRead bool) (err error) {
	if txn.pendingRollbacksCount.Load() == 0 || len(keys) == 0 {
		return nil
	}
	abortSharedOnErr := nativeSharedRead || txn.usesSharedLockPrimary
	txn.pendingRollbacks.Range(func(batchVal, keySet any) bool {
		batch := batchVal.(*pessimisticRollbackResult)
		if !batch.isShared &&
			!lockCtx.InShareMode &&
			!lockCtx.LockOnlyIfExists &&
			lockCtx.ForUpdateTS != 0 &&
			batch.forUpdateTS != 0 &&
			lockCtx.ForUpdateTS > batch.forUpdateTS {
			return true
		}
		rolledBackKeys := keySet.(map[string]struct{})
		for _, key := range keys {
			if _, overlaps := rolledBackKeys[string(key)]; !overlaps {
				continue
			}
			if !batch.isShared && !batch.abortSharedOnErr {
				// A newer unconditional exclusive lock supersedes the rollback
				// on this key only. Other keys in the batch can still overlap.
				memBuf := txn.us.GetMemBuffer()
				memBuf.RLock()
				flags, flagErr := memBuf.GetFlags(key)
				memBuf.RUnlock()
				if flagErr == nil && flags.HasLocked() && !flags.HasLockedInShareMode() {
					continue
				}
			}
			err = txn.waitForRollback(ctx, lockCtx, batch, key, abortSharedOnErr || batch.abortSharedOnErr, true)
			if err == nil {
				err = txn.getTxnStateErr()
			}
			break
		}
		return err == nil
	})
	return err
}

func (txn *KVTxn) waitSharedAbortPendingRollbacks(ctx context.Context) (err error) {
	txn.pendingRollbacks.Range(func(batchVal, _ any) bool {
		batch := batchVal.(*pessimisticRollbackResult)
		if !batch.abortSharedOnErr {
			return true
		}
		select {
		case <-batch.done:
			return true
		default:
		}
		select {
		case <-batch.done:
			return true
		case <-ctx.Done():
			err = ctx.Err()
			return false
		}
	})
	return err
}

func (txn *KVTxn) waitCommitPendingRollbacks(ctx context.Context, mutations CommitterMutations, forUpdateTS uint64) (err error) {
	txn.pendingRollbacks.Range(func(batchVal, keySet any) bool {
		batch := batchVal.(*pessimisticRollbackResult)
		rolledBackKeys := keySet.(map[string]struct{})
		for i := 0; i < mutations.Len(); i++ {
			key := mutations.GetKey(i)
			if _, overlaps := rolledBackKeys[string(key)]; !overlaps {
				continue
			}
			// A newer exclusive pessimistic lock already superseded an older
			// non-shared rollback on this key.
			if !batch.isShared &&
				mutations.IsPessimisticLock(i) &&
				mutations.GetOp(i) != kvrpcpb.Op_SharedLock &&
				forUpdateTS > 0 && batch.forUpdateTS > 0 && forUpdateTS > batch.forUpdateTS {
				continue
			}
			err = txn.waitForRollback(ctx, nil, batch, key, txn.usesSharedLockPrimary || batch.abortSharedOnErr, false)
			break
		}
		return err == nil
	})
	return err
}

// asyncPessimisticRollback rollbacks pessimistic locks of the current transaction on the specified keys asynchronously.
// Pessimistic locks on specified keys with its forUpdateTS <= specifiedForUpdateTS will be unlocked. If 0 is passed
// to specifiedForUpdateTS, the current forUpdateTS of the current transaction will be used.
func (txn *KVTxn) asyncPessimisticRollback(ctx context.Context, keys [][]byte, specifiedForUpdateTS uint64) <-chan struct{} {
	return txn.startAsyncPessimisticRollback(ctx, keys, specifiedForUpdateTS, false, false).done
}

func (txn *KVTxn) startAsyncPessimisticRollback(
	ctx context.Context,
	keys [][]byte,
	specifiedForUpdateTS uint64,
	isShared bool,
	abortSharedOnErr bool,
) *pessimisticRollbackResult {
	if len(keys) == 0 {
		done := make(chan struct{})
		close(done)
		return &pessimisticRollbackResult{done: done}
	}
	// Clone a new committer for execute in background.
	committer := &twoPhaseCommitter{
		store:       txn.committer.store,
		sessionID:   txn.committer.sessionID,
		startTS:     txn.committer.startTS,
		forUpdateTS: txn.committer.forUpdateTS,
		primaryKey:  bytes.Clone(txn.committer.primaryKey),
		isInternal:  txn.isInternal(),
	}
	if specifiedForUpdateTS > committer.forUpdateTS {
		committer.forUpdateTS = specifiedForUpdateTS
	}
	totalBytes := 0
	for _, key := range keys {
		totalBytes += len(key)
	}
	buf := make([]byte, 0, totalBytes)
	rollbackKeys := make([][]byte, len(keys))
	keySet := make(map[string]struct{}, len(keys))
	for i, key := range keys {
		start := len(buf)
		buf = append(buf, key...)
		cloned := buf[start:len(buf):len(buf)]
		rollbackKeys[i] = cloned
		keySet[string(cloned)] = struct{}{}
	}
	result := &pessimisticRollbackResult{
		done:             make(chan struct{}),
		forUpdateTS:      committer.forUpdateTS,
		isShared:         isShared,
		abortSharedOnErr: abortSharedOnErr,
	}
	if len(rollbackKeys) == 1 {
		result.soleKey = rollbackKeys[0]
	}
	txn.pendingRollbacks.Store(result, keySet)
	txn.pendingRollbacksCount.Add(1)
	// Detach from statement cancellation (for example BatchPointGet's deferred
	// timeout cancel or RPCCanceller after LockKeys returns a retryable error)
	// while retaining request metadata and bounding cleanup by store shutdown and backoff.
	cleanupCtx := context.WithValue(context.WithoutCancel(ctx), locate.RPCCancellerCtxKey{}, nil)
	var stopStoreCancel func() bool
	var cancelCleanup context.CancelFunc
	if storeCtx := txn.store.Ctx(); storeCtx != nil {
		cleanupCtx, cancelCleanup = context.WithCancel(cleanupCtx)
		stopStoreCancel = context.AfterFunc(storeCtx, cancelCleanup)
		if storeCtx.Err() != nil {
			stopStoreCancel()
			cancelCleanup()
		}
	}
	txn.store.WaitGroup().Add(1)
	go func() {
		defer txn.store.WaitGroup().Done()
		if stopStoreCancel != nil {
			defer func() {
				stopStoreCancel()
				cancelCleanup()
			}()
		}
		defer func() {
			if result.err == nil {
				if _, loaded := txn.pendingRollbacks.LoadAndDelete(result); loaded {
					txn.pendingRollbacksCount.Add(-1)
				}
			} else if abortSharedOnErr {
				txn.setSharedLockAbort(result.sharedLockAbortErr(txn.startTS, result.soleKey))
			}
			close(result.done)
		}()
		if val, err := util.EvalFailpoint("beforeAsyncPessimisticRollback"); err == nil {
			if s, ok := val.(string); ok {
				switch s {
				case "skip":
					logutil.Logger(cleanupCtx).Info("[failpoint] injected skip async pessimistic rollback",
						zap.Uint64("txnStartTS", txn.startTS))
					return
				case "delay":
					duration := time.Duration(rand.Int63n(int64(time.Second) * 2))
					logutil.Logger(cleanupCtx).Info("[failpoint] injected delay before async pessimistic rollback",
						zap.Uint64("txnStartTS", txn.startTS), zap.Duration("duration", duration))
					time.Sleep(duration)
				}
			}
		}

		result.err = committer.pessimisticRollbackMutations(newCleanupBackoffer(cleanupCtx, pessimisticRollbackMaxBackoff, txn.vars), &PlainMutations{keys: rollbackKeys})
		if result.err != nil {
			logutil.Logger(cleanupCtx).Warn("[kv] pessimisticRollback failed.", zap.Uint64("startTS", txn.startTS), zap.Error(result.err))
		}
	}()
	return result
}

func hashInKeys(deadlockKeyHash uint64, keys [][]byte) bool {
	for _, key := range keys {
		if farm.Fingerprint64(key) == deadlockKeyHash {
			return true
		}
	}
	return false
}

// IsReadOnly reports whether the caller can safely skip Commit.
func (txn *KVTxn) IsReadOnly() bool {
	return !txn.us.GetMemBuffer().Dirty() && !txn.aggressiveLockingDirty.Load() &&
		txn.pendingRollbacksCount.Load() == 0 && txn.getSharedLockAbortErr() == nil
}

// StartTS returns the transaction start timestamp.
func (txn *KVTxn) StartTS() uint64 {
	return txn.startTS
}

// CommitTS returns the commit timestamp of the already committed transaction, or zero if it's not committed yet.
func (txn *KVTxn) CommitTS() uint64 {
	return txn.commitTS
}

// Valid returns if the transaction is valid.
// A transaction become invalid after commit or rollback.
func (txn *KVTxn) Valid() bool {
	return txn.valid
}

// Len returns the number of entries in the DB.
func (txn *KVTxn) Len() int {
	return txn.us.GetMemBuffer().Len()
}

// Size returns sum of keys and values length.
func (txn *KVTxn) Size() int {
	return txn.us.GetMemBuffer().Size()
}

// GetUnionStore returns the UnionStore binding to this transaction.
func (txn *KVTxn) GetUnionStore() *unionstore.KVUnionStore {
	return txn.us
}

// GetMemBuffer return the MemBuffer binding to this transaction.
func (txn *KVTxn) GetMemBuffer() unionstore.MemBuffer {
	return txn.us.GetMemBuffer()
}

// GetSnapshot returns the Snapshot binding to this transaction.
func (txn *KVTxn) GetSnapshot() *txnsnapshot.KVSnapshot {
	return txn.snapshot
}

// SetBinlogExecutor sets the method to perform binlong synchronization.
func (txn *KVTxn) SetBinlogExecutor(binlog BinlogExecutor) {
	txn.binlog = binlog
	if txn.committer != nil {
		txn.committer.binlog = binlog
	}
}

// GetClusterID returns store's cluster id.
func (txn *KVTxn) GetClusterID() uint64 {
	return txn.store.GetClusterID()
}

// SetMemoryFootprintChangeHook registers a callback that receives the combined
// size in bytes when the MemDB grows or the row version footprint changes.
// The hook can run under txn.mu and must not call LockKeys on this transaction.
func (txn *KVTxn) SetMemoryFootprintChangeHook(hook func(uint64)) {
	txn.memHook = hook
	buf := txn.us.GetMemBuffer()
	if r := txn.rowVersions; r != nil && hook != nil {
		buf.SetMemoryFootprintChangeHook(func(mem uint64) { hook(mem + r.mem()) })
	} else {
		buf.SetMemoryFootprintChangeHook(hook)
	}
}

func (txn *KVTxn) notifyMemoryChange() {
	if txn.memHook != nil {
		txn.memHook(txn.Mem())
	}
}

// Mem returns the current memory footprint
func (txn *KVTxn) Mem() uint64 {
	return txn.us.GetMemBuffer().Mem() + txn.rowVersions.mem()
}

// SetRequestSourceInternal sets the scope of the request source.
func (txn *KVTxn) SetRequestSourceInternal(internal bool) {
	txn.RequestSource.SetRequestSourceInternal(internal)
}

// SetRequestSourceType sets the type of the request source.
func (txn *KVTxn) SetRequestSourceType(tp string) {
	txn.RequestSource.SetRequestSourceType(tp)
}

// SetExplicitRequestSourceType sets the explicit type of the request source.
func (txn *KVTxn) SetExplicitRequestSourceType(tp string) {
	txn.RequestSource.SetExplicitRequestSourceType(tp)
}

// MemHookSet returns whether the mem buffer has a memory footprint change hook set.
func (txn *KVTxn) MemHookSet() bool {
	return txn.us.GetMemBuffer().MemHookSet()
}

type ctxInGetTimestampForCommitKeyType struct{}

var CtxInGetTimestampForCommitKey = ctxInGetTimestampForCommitKeyType{}

// GetTimestampForCommit returns the timestamp for commit.
// Unlike a direct wrap, it also checks commitWaitUntilTSO constraint from the SetcommitWaitUntilTSO option.
func (txn *KVTxn) GetTimestampForCommit(bo *retry.Backoffer, scope string) (_ uint64, err error) {
	if intest.InTest {
		ctx := bo.GetCtx()
		bo.SetCtx(context.WithValue(ctx, CtxInGetTimestampForCommitKey, txn.StartTS()))
		defer bo.SetCtx(ctx)
	}
	firstAttemptTS, err := txn.store.GetTimestampWithRetry(bo, scope)
	if err != nil {
		return firstAttemptTS, err
	}

	if firstAttemptTS > txn.commitWaitUntilTSO {
		return firstAttemptTS, nil
	}

	start := time.Now()
	attempts := 1
	defer func() {
		// If the first attempt got a valid TSO, it is not the lag case,
		// so only to record the metrics when firstAttempt lags.
		duration := time.Since(start)
		txn.commitLagWaitStats.waitDuration = duration
		txn.commitLagWaitStats.firstAttemptTS = firstAttemptTS
		txn.commitLagWaitStats.backoffCnt = attempts - 1
		if err != nil {
			metrics.LagCommitTSAttemptHistogramWithError.Observe(float64(attempts))
			metrics.LagCommitTSWaitHistogramWithError.Observe(duration.Seconds())
		} else {
			metrics.LagCommitTSAttemptHistogramWithOK.Observe(float64(attempts))
			metrics.LagCommitTSWaitHistogramWithOK.Observe(duration.Seconds())
		}
	}()

	// maxSleep is the maximum time we are allowed to wait for the expected commit TS.
	// It is 1 second by default to avoid infinite blocking but can be overridden by commitWaitUntilTSOTimeout.
	// If the TSO drift is larger than the maxSleep, return error directly.
	maxSleep := txn.commitWaitUntilTSOTimeout
	if maxSleep == 0 {
		return 0, errors.Wrapf(
			tikverr.ErrCommitTSLag,
			"PD TSO '%d' lags the expected timestamp '%d', fail immediately since zero max sleep time is set",
			firstAttemptTS, txn.commitWaitUntilTSO,
		)
	}

	interval := oracle.GetTimeFromTS(txn.commitWaitUntilTSO).Sub(oracle.GetTimeFromTS(firstAttemptTS))
	if interval > maxSleep {
		return 0, errors.Wrapf(
			tikverr.ErrCommitTSLag,
			"PD TSO '%d' lags the expected timestamp '%d', clock drift %v exceeds maximum allowed timeout %v",
			firstAttemptTS, txn.commitWaitUntilTSO,
			interval,
			maxSleep,
		)
	}

	lastAttemptTS := firstAttemptTS
	bo = retry.NewBackoffer(bo.GetCtx(), int(maxSleep.Milliseconds()))
	mockErr := errors.Errorf("clock drift from the upstream cluster")
	for ts := firstAttemptTS; ts <= txn.commitWaitUntilTSO; {
		// It's neither sleeping interval milliseconds (maybe sleep too long without handling any context.Cancel)
		// nor sleep every 1ms until we reach the lag interval (maybe we just lag for 1ms, and but PD update the physical time every 50ms,
		// so after sleeping 1ms, the next GetTimestamp still return the same physical part value)
		// Just backoff, blindly.
		err = bo.Backoff(retry.BoCommitTSLag, mockErr)
		if err != nil {
			break
		}

		attempts++
		ts, err = txn.store.GetTimestampWithRetry(bo, scope)
		if err != nil {
			break
		}
		lastAttemptTS = ts
	}

	if err != nil {
		if tikverr.IsErrorCommitTSLag(err) {
			err = errors.Wrapf(
				err,
				"PD TSO '%d' lags the expected timestamp '%d', retry timeout: %v, attempts: %d, last attempted commit TS: %d",
				firstAttemptTS,
				txn.commitWaitUntilTSO,
				maxSleep,
				attempts,
				lastAttemptTS,
			)
		}
		return 0, err
	}

	return lastAttemptTS, err
}

func (txn *KVTxn) fillCommitTSLagDetails(details *util.CommitTSLagDetails) {
	// only fill when `firstAttemptTS > 0` which indicates there is actually a lag
	if stats := txn.commitLagWaitStats; stats.firstAttemptTS > 0 {
		details.WaitTime = stats.waitDuration
		details.FirstLagTS = stats.firstAttemptTS
		details.BackoffCnt = stats.backoffCnt
		details.WaitUntilTS = txn.commitWaitUntilTSO
	}
}

// LifecycleHooks is a struct that contains hooks for a background goroutine.
// The `Pre` is called before the goroutine starts, and the `Post` is called after the goroutine finishes.
type LifecycleHooks struct {
	Pre  func()
	Post func()
}

// SetResourceControlContextProvider installs per-batch resource control for this transaction and its snapshot.
func (txn *KVTxn) SetResourceControlContextProvider(p tikvrpc.ResourceControlContextProvider) {
	txn.resourceContext = p
	txn.GetSnapshot().SetResourceControlContextProvider(p)
}

// SetCommitAdmission installs the final admission decision for buffered transactions.
// A rejected attempt never starts remote commit writes. Cost collection is optional.
// Empty buffered commits pass a zero CommitCost to check.
func (txn *KVTxn) SetCommitAdmission(estimate bool, check func(CommitCost) error) {
	txn.estimateCommitCost, txn.commitAdmission = estimate && check != nil, check
}
