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
// https://github.com/pingcap/tidb/tree/cc5e161ac06827589c4966674597c137cc9e809c/store/tikv/pessimistic.go
//

// Copyright 2020 PingCAP, Inc.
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
	"math/rand"
	"strings"
	"sync/atomic"
	"time"

	"github.com/pingcap/kvproto/pkg/errorpb"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/tikv/client-go/v2/config/retry"
	tikverr "github.com/tikv/client-go/v2/error"
	"github.com/tikv/client-go/v2/internal/client"
	"github.com/tikv/client-go/v2/internal/locate"
	"github.com/tikv/client-go/v2/internal/logutil"
	"github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/metrics"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/txnkv/txnlock"
	"github.com/tikv/client-go/v2/util"
	"github.com/tikv/client-go/v2/util/redact"
	"go.uber.org/zap"
)

// MaxExecTimeExceededSignal represents the signal value for max_execution_time exceeded errors.
// This must match the value of MaxExecTimeExceeded in TiDB's sqlkiller package.
const MaxExecTimeExceededSignal uint32 = 2

// checkMaxExecutionTimeExceeded checks if the max_execution_time deadline has been exceeded.
// Returns an error if exceeded, nil otherwise.
func checkMaxExecutionTimeExceeded(lockCtx *kv.LockCtx, now time.Time) error {
	if !lockCtx.MaxExecutionDeadline.IsZero() && !now.Before(lockCtx.MaxExecutionDeadline) {
		return errors.WithStack(tikverr.ErrQueryInterruptedWithSignal{Signal: MaxExecTimeExceededSignal})
	}
	return nil
}

// calculateEffectiveWaitTime calculates the effective timeout considering both lockWaitTime and max_execution_time.
// Returns the minimum timeout that should be applied, or kv.LockAlwaysWait if no timeout constraints apply.
func calculateEffectiveWaitTime(lockCtx *kv.LockCtx, lockWaitTime int64, lockWaitStartTime time.Time, now time.Time) int64 {
	if lockWaitTime == kv.LockNoWait || lockWaitTime <= 0 {
		return kv.LockNoWait
	}

	effectiveTimeout := lockWaitTime

	// Consider lockWaitTime if set
	if lockWaitTime > 0 && lockWaitTime != kv.LockAlwaysWait {
		lockTimeLeft := lockWaitTime - (now.Sub(lockWaitStartTime)).Milliseconds()
		if lockTimeLeft <= 0 {
			return kv.LockNoWait
		}
		effectiveTimeout = lockTimeLeft
	}

	// Consider max_execution_time deadline
	if !lockCtx.MaxExecutionDeadline.IsZero() {
		maxExecTimeLeft := lockCtx.MaxExecutionDeadline.Sub(now).Milliseconds()
		if maxExecTimeLeft <= 0 {
			return kv.LockNoWait
		}
		if effectiveTimeout == kv.LockAlwaysWait || maxExecTimeLeft < effectiveTimeout {
			effectiveTimeout = maxExecTimeLeft
		}
	}

	return effectiveTimeout
}

// pessimisticLockAttemptTracker tracks RPC attempts within a pessimisticLockMutations call:
// 0 means no RPC was sent, 1 means one clean RPC was sent, and >= 2 means multiple or ambiguous.
type pessimisticLockAttemptTracker struct {
	attempts atomic.Int32
}

func (t *pessimisticLockAttemptTracker) recordAttempt() {
	if t != nil {
		t.attempts.Add(1)
	}
}

func (t *pessimisticLockAttemptTracker) markAmbiguous() {
	if t != nil {
		t.attempts.Add(2)
	}
}

func (t *pessimisticLockAttemptTracker) provablyLockedZeroKeys(zeroLockErr bool) bool {
	if t == nil {
		return false
	}
	n := t.attempts.Load()
	return n == 0 || (n == 1 && zeroLockErr)
}

type actionPessimisticLock struct {
	*kv.LockCtx
	wakeUpMode          kvrpcpb.PessimisticLockWakeUpMode
	isInternal          bool
	isSharedLockUpgrade bool
	tracker             *pessimisticLockAttemptTracker
}
type actionPessimisticRollback struct {
	isInternal bool
}

var (
	_ twoPhaseCommitAction = actionPessimisticLock{}
	_ twoPhaseCommitAction = actionPessimisticRollback{}
)

func (action actionPessimisticLock) String() string {
	return "pessimistic_lock"
}

func (action actionPessimisticLock) tiKVTxnRegionsNumHistogram() prometheus.Observer {
	if action.isInternal {
		return metrics.TxnRegionsNumHistogramPessimisticLockInternal
	}
	return metrics.TxnRegionsNumHistogramPessimisticLock
}

func (action actionPessimisticRollback) String() string {
	return "pessimistic_rollback"
}

func (action actionPessimisticRollback) tiKVTxnRegionsNumHistogram() prometheus.Observer {
	if action.isInternal {
		return metrics.TxnRegionsNumHistogramPessimisticRollbackInternal
	}
	return metrics.TxnRegionsNumHistogramPessimisticRollback
}

type diagnosticContext struct {
	sender      *locate.RegionRequestSender
	reqDuration time.Duration
}

func (action actionPessimisticLock) handleSingleBatch(
	c *twoPhaseCommitter, bo *retry.Backoffer, batch batchMutations,
) error {
	convertMutationsToPb := func(committerMutations CommitterMutations) []*kvrpcpb.Mutation {
		mutations := make([]*kvrpcpb.Mutation, committerMutations.Len())
		op := kvrpcpb.Op_PessimisticLock
		if action.InShareMode {
			op = kvrpcpb.Op_SharedPessimisticLock
		}
		c.txn.GetMemBuffer().RLock()
		for i := 0; i < committerMutations.Len(); i++ {
			mut := &kvrpcpb.Mutation{
				Op:  op,
				Key: committerMutations.GetKey(i),
			}
			if c.txn.us.HasPresumeKeyNotExists(committerMutations.GetKey(i)) {
				mut.Assertion = kvrpcpb.Assertion_NotExist
			}
			mutations[i] = mut
		}
		c.txn.GetMemBuffer().RUnlock()
		return mutations
	}

	m := batch.mutations
	mutations := convertMutationsToPb(m)
	req := tikvrpc.NewRequest(
		tikvrpc.CmdPessimisticLock, &kvrpcpb.PessimisticLockRequest{
			Mutations:           mutations,
			PrimaryLock:         c.primary(),
			StartVersion:        c.startTS,
			ForUpdateTs:         c.forUpdateTS,
			IsFirstLock:         c.isFirstLock,
			WaitTimeout:         action.LockWaitTime(),
			ReturnValues:        action.ReturnValues,
			CheckExistence:      action.CheckExistence,
			MinCommitTs:         c.forUpdateTS + 1,
			WakeUpMode:          action.wakeUpMode,
			LockOnlyIfExists:    action.LockOnlyIfExists,
			IsSharedLockUpgrade: action.isSharedLockUpgrade,
		}, kvrpcpb.Context{
			Priority:               c.priority,
			SyncLog:                c.syncLog,
			ResourceGroupTag:       action.ResourceGroupTag,
			MaxExecutionDurationMs: uint64(client.MaxWriteExecutionTime.Milliseconds()),
			RequestSource:          c.txn.GetRequestSource(),
			ResourceControlContext: &kvrpcpb.ResourceControlContext{
				ResourceGroupName: c.resourceGroupName,
			},
		},
	)
	if action.ResourceGroupTag == nil && action.ResourceGroupTagger != nil {
		req.ResourceGroupTag = action.ResourceGroupTagger(req.Req.(*kvrpcpb.PessimisticLockRequest))
	}
	lockWaitStartTime := action.WaitStartTime
	diagCtx := diagnosticContext{}
	for {
		if err := bo.GetCtx().Err(); err != nil {
			return err
		}
		now := time.Now()
		if err := checkMaxExecutionTimeExceeded(action.LockCtx, now); err != nil {
			return err
		}
		req.PessimisticLock().WaitTimeout = calculateEffectiveWaitTime(action.LockCtx, action.LockWaitTime(), lockWaitStartTime, now)
		elapsed := uint64(time.Since(c.txn.startTime) / time.Millisecond)
		ttl := elapsed + atomic.LoadUint64(&ManagedLockTTL)
		if _, err := util.EvalFailpoint("shortPessimisticLockTTL"); err == nil {
			ttl = 1
			keys := make([]string, 0, len(mutations))
			for _, m := range mutations {
				keys = append(keys, redact.Key(m.Key))
			}
			logutil.BgLogger().Debug(
				"[failpoint] injected lock ttl = 1 on pessimistic lock",
				zap.Uint64("txnStartTS", c.startTS), zap.Strings("keys", keys),
			)
		}
		req.PessimisticLock().LockTtl = ttl
		if _, err := util.EvalFailpoint("PessimisticLockErrWriteConflict"); err == nil {
			action.tracker.markAmbiguous()
			time.Sleep(300 * time.Millisecond)
			return errors.WithStack(&tikverr.ErrWriteConflict{WriteConflict: nil})
		}
		sender := locate.NewRegionRequestSender(c.store.GetRegionCache(), c.store.GetTiKVClient(), c.store.GetOracle())
		sender.ReturnOnSharedLockWaitQueueFull = action.LockWaitTime() != kv.LockAlwaysWait || !action.MaxExecutionDeadline.IsZero()
		startTime := time.Now()
		resp, retryTimes, err := sender.SendReq(bo, req, batch.region, client.ReadTimeoutShort)
		diagCtx.reqDuration = time.Since(startTime)
		diagCtx.sender = sender
		if action.Stats != nil {
			atomic.AddInt64(&action.Stats.LockRPCTime, int64(diagCtx.reqDuration))
			atomic.AddInt64(&action.Stats.LockRPCCount, 1)
		}
		if sender.RPCDispatched() {
			action.tracker.recordAttempt()
			if err != nil || retryTimes > 0 {
				action.tracker.markAmbiguous()
			}
		}
		if err != nil {
			return err
		}

		switch action.wakeUpMode {
		case kvrpcpb.PessimisticLockWakeUpMode_WakeUpModeNormal:
			finished, err := action.handlePessimisticLockResponseNormalMode(c, bo, &batch, mutations, resp, &diagCtx)
			if err != nil {
				return err
			}
			if finished {
				return nil
			}
		case kvrpcpb.PessimisticLockWakeUpMode_WakeUpModeForceLock:
			finished, err := action.handlePessimisticLockResponseForceLockMode(c, bo, &batch, mutations, resp, &diagCtx)
			if err != nil {
				return err
			}
			if finished {
				return nil
			}
		}
	}
}

func (action actionPessimisticLock) handleRegionError(
	c *twoPhaseCommitter, bo *retry.Backoffer, batch *batchMutations, regionErr *errorpb.Error, dispatched bool,
) (finished bool, err error) {
<<<<<<< HEAD
	// For other region error and the fake region error, backoff because
	// there's something wrong.
	// For the real EpochNotMatch error, don't backoff.
	if regionErr.GetEpochNotMatch() == nil || locate.IsFakeRegionError(regionErr) {
		err = bo.Backoff(retry.BoRegionMiss, errors.New(regionErr.String()))
		if err != nil {
			return true, err
		}
=======
	if busy := regionErr.GetServerIsBusy(); busy != nil && busy.GetReason() == locate.SharedLockWaitQueueFullReason {
		if done, err := action.checkLockWaitBudget(); done {
			return true, err
		}
		if dispatched {
			action.tracker.markAmbiguous()
		}
		remaining := calculateEffectiveWaitTime(action.LockCtx, action.LockWaitTime(), action.WaitStartTime, time.Now())
		if err := bo.BackoffWithCfgAndMaxSleep(retry.BoTiKVServerBusy, int(max(1, remaining)), errors.New(busy.String())); err != nil {
			return true, err
		}
		return action.checkLockWaitBudget()
	}
	// A stale cache can produce a local region error before any RPC.
	if dispatched {
		action.tracker.markAmbiguous()
	}
	if err := retry.MayBackoffForRegionError(regionErr, bo); err != nil {
		return true, err
>>>>>>> 2acc03cd (txnkv, tikv: support Classic shared-read primaries, explicit upgrades, and lock pagination (#2184))
	}
	same, err := batch.relocate(bo, c.store.GetRegionCache())
	if err != nil {
		return true, err
	}
	if same {
		return false, nil
	}
	err = c.pessimisticLockMutations(bo, action.LockCtx, action.wakeUpMode, batch.mutations, action.isSharedLockUpgrade, action.tracker)
	return true, err
}

// When handling wait timeout, if the current lock is updated within the threshold, do not try to resolve lock
// The default timeout in TiKV is 1 second. 300ms should be appropriate for common hot update workloads.
const skipResolveThresholdMs = 300

func (action actionPessimisticLock) handleKeyErrorForResolve(
	c *twoPhaseCommitter, keyErrs []*kvrpcpb.KeyError,
) (locks []*txnlock.Lock, skippedLive bool, err error) {
	for _, keyErr := range keyErrs {
		// Check already exists error
		if alreadyExist := keyErr.GetAlreadyExist(); alreadyExist != nil {
			e := &tikverr.ErrKeyExist{AlreadyExist: alreadyExist}
			return nil, false, c.extractKeyExistsErr(e)
		}
		if deadlock := keyErr.Deadlock; deadlock != nil {
			return nil, false, errors.WithStack(&tikverr.ErrDeadlock{Deadlock: deadlock})
		}

		// Do not resolve the lock if the lock was recently updated which indicates the txn holding the lock is
		// much likely alive.
		// This should only happen for wait timeout.
		lockInfo := keyErr.GetLocked()
		if lockInfo != nil {
			if sharedLockInfos := lockInfo.GetSharedLockInfos(); len(sharedLockInfos) > 0 {
				for _, sharedLockInfo := range sharedLockInfos {
					if action.isSharedLockUpgrade && sharedLockInfo.LockVersion == c.startTS {
						// The upgrader keeps its own S while waiting for peers.
						continue
					}
					if sharedLockInfo.DurationToLastUpdateMs > 0 &&
						sharedLockInfo.DurationToLastUpdateMs < skipResolveThresholdMs {
						skippedLive = true
						continue
					}
					lock := txnlock.NewLock(sharedLockInfo)
					locks = append(locks, lock)
				}
				// If there are shared locks, the wrapper lock is meaningless.
				continue
			}
			if lockInfo.DurationToLastUpdateMs > 0 &&
				lockInfo.DurationToLastUpdateMs < skipResolveThresholdMs {
				skippedLive = true
				continue
			}
		}

		// Extract lock from key error
		lock, err1 := txnlock.ExtractLockFromKeyErr(keyErr)
		if err1 != nil {
			return nil, false, err1
		}
		locks = append(locks, lock)
	}
	return locks, skippedLive, nil
}

func (action actionPessimisticLock) handlePessimisticLockResponseNormalMode(
	c *twoPhaseCommitter, bo *retry.Backoffer, batch *batchMutations, mutationsPb []*kvrpcpb.Mutation,
	resp *tikvrpc.Response, diagCtx *diagnosticContext,
) (finished bool, err error) {
	regionErr, err := resp.GetRegionError()
	if err != nil {
		if diagCtx.sender.RPCDispatched() {
			action.tracker.markAmbiguous()
		}
		return true, err
	}
	if regionErr != nil {
		return action.handleRegionError(c, bo, batch, regionErr, diagCtx.sender.RPCDispatched())
	}
	if resp.Resp == nil {
		return true, errors.WithStack(tikverr.ErrBodyMissing)
	}
	lockResp := resp.Resp.(*kvrpcpb.PessimisticLockResponse)
	if len(lockResp.Results) != 0 {
		// We use old protocol in this mode. The `Result` field should not be used.
		return true, errors.New("Pessimistic lock response corrupted")
	}
	keyErrs := lockResp.GetErrors()
	if len(keyErrs) == 0 {

		if action.Stats != nil {
			action.Stats.MergeReqDetails(
				diagCtx.reqDuration,
				batch.region.GetID(),
				diagCtx.sender.GetStoreAddr(),
				lockResp.ExecDetailsV2,
			)
		}

		if batch.isPrimary {
			// After locking the primary key, we should protect the primary lock from expiring
			// now in case locking the remaining keys take a long time.
			c.run(c, action.LockCtx, false)
		}

		// Handle the case that the TiKV's version is too old and doesn't support `CheckExistence`.
		// If `CheckExistence` is set, `ReturnValues` is not set and `CheckExistence` is not supported, skip
		// retrieving value totally (indicated by `skipRetrievingValue`) to avoid panicking.
		skipRetrievingValue := !action.ReturnValues && action.CheckExistence && len(lockResp.NotFounds) == 0

		if (action.ReturnValues || action.CheckExistence) && !skipRetrievingValue {
			action.ValuesLock.Lock()
			for i, mutation := range mutationsPb {
				var value []byte
				if action.ReturnValues {
					value = lockResp.Values[i]
				}
				var exists = !lockResp.NotFounds[i]
				action.Values[string(mutation.Key)] = kv.ReturnedValue{
					Value:  value,
					Exists: exists,
				}
			}
			action.ValuesLock.Unlock()
		}
		return true, nil
	}

	locks, skippedLive, err := action.handleKeyErrorForResolve(c, keyErrs)
	if err != nil {
		return true, err
	}
	return action.resolveLocksAndCheckBudget(c, bo, locks, skippedLive)
}

func (action actionPessimisticLock) resolveLocksAndCheckBudget(
	c *twoPhaseCommitter, bo *retry.Backoffer, locks []*txnlock.Lock, skippedLive bool,
) (finished bool, err error) {
	if len(locks) == 0 {
		// All blockers were recently updated (or our own S). Skipping the
		// resolver does not extend NOWAIT or the statement's lock wait budget.
		return action.checkLockWaitBudget()
	}
	if err := checkMaxExecutionTimeExceeded(action.LockCtx, time.Now()); err != nil {
		return true, err
	}

	// Because we already waited on tikv, no need to Backoff here.
	// tikv default will wait 3s(also the maximum wait value) when lock error occurs
	resolveLockOpts := txnlock.ResolveLocksOptions{
		CallerStartTS:            0,
		Locks:                    locks,
		PessimisticRegionResolve: true,
	}
	if action.Stats != nil {
		resolveLockOpts.Detail = &action.Stats.ResolveLock
	}
	// Stop reporting these locks before the next RPC waits in TiKV.
	resolver := c.store.GetLockResolver()
	token := resolver.RecordResolvingLocks(locks, c.startTS)
	defer resolver.ResolveLocksDone(c.startTS, token)
	resolveLockRes, err := resolver.ResolveLocksWithOpts(bo, resolveLockOpts)
	if err != nil {
		return true, err
	}

	// If msBeforeTxnExpired is not zero, it means there are still locks blocking us acquiring
	// the pessimistic lock. We should return acquire fail with nowait set or timeout error if necessary.
<<<<<<< HEAD
	if resolveLockRes.TTL > 0 {
		// Check max_execution_time deadline first
		if err := checkMaxExecutionTimeExceeded(action.LockCtx, time.Now()); err != nil {
			return true, err
		}

		if action.LockWaitTime() == kv.LockNoWait {
			return true, errors.WithStack(tikverr.ErrLockAcquireFailAndNoWaitSet)
		} else if action.LockWaitTime() == kv.LockAlwaysWait {
			// do nothing but keep wait
		} else {
			// the lockWaitTime is set, we should return wait timeout if we are still blocked by a lock
			if time.Since(action.WaitStartTime).Milliseconds() >= action.LockWaitTime() {
				return true, errors.WithStack(tikverr.ErrLockWaitTimeout)
			}
		}
		if action.PessimisticLockWaited != nil {
			atomic.StoreInt32(action.PessimisticLockWaited, 1)
		}
=======
	if skippedLive || resolveLockRes.TTL > 0 {
		return action.checkLockWaitBudget()
>>>>>>> 2acc03cd (txnkv, tikv: support Classic shared-read primaries, explicit upgrades, and lock pagination (#2184))
	}
	return false, nil
}

func (action actionPessimisticLock) checkLockWaitBudget() (bool, error) {
	now := time.Now()
	if err := checkMaxExecutionTimeExceeded(action.LockCtx, now); err != nil {
		return true, err
	}
	budget := action.LockWaitTime()
	if budget == kv.LockNoWait {
		return true, errors.WithStack(tikverr.ErrLockAcquireFailAndNoWaitSet)
	}
	if budget != kv.LockAlwaysWait && (budget == 0 || now.Sub(action.WaitStartTime).Milliseconds() >= budget) {
		return true, errors.WithStack(tikverr.ErrLockWaitTimeout)
	}
	return false, nil
}

func (action actionPessimisticLock) handlePessimisticLockResponseForceLockMode(
	c *twoPhaseCommitter, bo *retry.Backoffer, batch *batchMutations, mutationsPb []*kvrpcpb.Mutation,
	resp *tikvrpc.Response, diagCtx *diagnosticContext,
) (finished bool, err error) {
	regionErr, err := resp.GetRegionError()
	if err != nil {
		return true, err
	}
	if resp.Resp == nil {
		return true, errors.WithStack(tikverr.ErrBodyMissing)
	}
	lockResp := resp.Resp.(*kvrpcpb.PessimisticLockResponse)
	isMutationFailed := false
	keyErrs := lockResp.GetErrors()

	// the mutation will fail when it meets a shared lock
	for _, keyErr := range keyErrs {
		if lockInfo := keyErr.GetLocked(); lockInfo != nil {
			if sharedLockInfos := lockInfo.GetSharedLockInfos(); len(sharedLockInfos) > 0 {
				isMutationFailed = true
				break
			}
		}
	}

	// We only allow single key in ForceLock mode now.
	if len(mutationsPb) > 1 || len(lockResp.Results) > 1 {
		panic("unreachable")
	}
	if batch.isPrimary &&
		len(lockResp.Results) > 0 &&
		lockResp.Results[0].Type != kvrpcpb.PessimisticLockKeyResultType_LockResultFailed {
		// After locking the primary key, we should protect the primary lock from expiring.
		c.run(c, action.LockCtx, false)
	}

	if len(lockResp.Results) > 0 {
		res := lockResp.Results[0]
		switch res.Type {
		case kvrpcpb.PessimisticLockKeyResultType_LockResultNormal:
			if action.ReturnValues {
				action.ValuesLock.Lock()
				action.Values[string(mutationsPb[0].Key)] = kv.ReturnedValue{
					Value:  res.Value,
					Exists: res.Existence,
				}
				action.ValuesLock.Unlock()
			} else if action.CheckExistence {
				action.ValuesLock.Lock()
				action.Values[string(mutationsPb[0].Key)] = kv.ReturnedValue{
					Exists: res.Existence,
				}
				action.ValuesLock.Unlock()
			}
		case kvrpcpb.PessimisticLockKeyResultType_LockResultLockedWithConflict:
			action.ValuesLock.Lock()
			if action.Values == nil {
				action.Values = make(map[string]kv.ReturnedValue, 1)
			}
			action.Values[string(mutationsPb[0].Key)] = kv.ReturnedValue{
				Value:                res.Value,
				Exists:               res.Existence,
				LockedWithConflictTS: res.LockedWithConflictTs,
			}
			if res.LockedWithConflictTs > action.MaxLockedWithConflictTS {
				action.MaxLockedWithConflictTS = res.LockedWithConflictTs
			}
			action.ValuesLock.Unlock()
		case kvrpcpb.PessimisticLockKeyResultType_LockResultFailed:
			isMutationFailed = true
		default:
			panic("unreachable")
		}
	}

	if len(lockResp.Results) > 0 && !isMutationFailed {
		if action.Stats != nil {
			action.Stats.MergeReqDetails(
				diagCtx.reqDuration,
				batch.region.GetID(),
				diagCtx.sender.GetStoreAddr(),
				lockResp.ExecDetailsV2,
			)
		}
	}

	locks, skippedLive, err := action.handleKeyErrorForResolve(c, keyErrs)
	if err != nil {
		return true, err
	}

	if regionErr != nil {
		return action.handleRegionError(c, bo, batch, regionErr, diagCtx.sender.RPCDispatched())
	}

	if isMutationFailed {
<<<<<<< HEAD
		if len(locks) > 0 {
			if err := checkMaxExecutionTimeExceeded(action.LockCtx, time.Now()); err != nil {
				return true, err
			}

			// Because we already waited on tikv, no need to Backoff here.
			// tikv default will wait 3s(also the maximum wait value) when lock error occurs
			if diagCtx.resolvingRecordToken == nil {
				token := c.store.GetLockResolver().RecordResolvingLocks(locks, c.startTS)
				diagCtx.resolvingRecordToken = &token
			} else {
				c.store.GetLockResolver().UpdateResolvingLocks(locks, c.startTS, *diagCtx.resolvingRecordToken)
			}
			resolveLockOpts := txnlock.ResolveLocksOptions{
				CallerStartTS:            0,
				Locks:                    locks,
				PessimisticRegionResolve: true,
			}
			if action.Stats != nil {
				resolveLockOpts.Detail = &action.Stats.ResolveLock
			}
			resolveLockRes, err := c.store.GetLockResolver().ResolveLocksWithOpts(bo, resolveLockOpts)
			if err != nil {
				return true, err
			}

			// If msBeforeTxnExpired is not zero, it means there are still locks blocking us acquiring
			// the pessimistic lock. We should return acquire fail with nowait set or timeout error if necessary.
			if resolveLockRes.TTL > 0 {
				// Check max_execution_time deadline first
				if err := checkMaxExecutionTimeExceeded(action.LockCtx, time.Now()); err != nil {
					return true, err
				}

				if action.LockWaitTime() == kv.LockNoWait {
					return true, errors.WithStack(tikverr.ErrLockAcquireFailAndNoWaitSet)
				} else if action.LockWaitTime() == kv.LockAlwaysWait {
					// do nothing but keep wait
				} else {
					// the lockWaitTime is set, we should return wait timeout if we are still blocked by a lock
					if time.Since(action.WaitStartTime).Milliseconds() >= action.LockWaitTime() {
						return true, errors.WithStack(tikverr.ErrLockWaitTimeout)
					}
				}
				if action.PessimisticLockWaited != nil {
					atomic.StoreInt32(action.PessimisticLockWaited, 1)
				}
			}
			return false, nil
		}

		// This can be the situation where KeyIsLocked errors are generated by timeout,
		// and we decide not to resolve them. Instead, just retry
		return false, nil
=======
		return action.resolveLocksAndCheckBudget(c, bo, locks, skippedLive)
>>>>>>> 2acc03cd (txnkv, tikv: support Classic shared-read primaries, explicit upgrades, and lock pagination (#2184))
	}

	if len(locks) != 0 {
		// If the key error is KeyIsLocked, we assume the server must have set resp.Results.
		return true, errors.New("Pessimistic lock response corrupted")
	}

	if len(lockResp.Results) == 0 {
		// If the `Results` field is missing in response, there must be either some unretryable error in keyErrs or some
		// region error, therefore the function must have returned in above logic. This is supposed to be an unreachable
		// path if TiKV is implemented correctly.
		return true, errors.New("Pessimistic lock response corrupted")
	}

	return true, nil
}

func (actionPessimisticLock) isInterruptible() bool {
	return true
}

func (actionPessimisticRollback) handleSingleBatch(
	c *twoPhaseCommitter, bo *retry.Backoffer, batch batchMutations,
) error {
	forUpdateTS := c.forUpdateTS
	if c.maxLockedWithConflictTS > forUpdateTS {
		forUpdateTS = c.maxLockedWithConflictTS
	}
	req := tikvrpc.NewRequest(
		tikvrpc.CmdPessimisticRollback, &kvrpcpb.PessimisticRollbackRequest{
			StartVersion: c.startTS,
			ForUpdateTs:  forUpdateTS,
			Keys:         batch.mutations.GetKeys(),
		},
	)
	req.RequestSource = util.RequestSourceFromCtx(bo.GetCtx())
	req.MaxExecutionDurationMs = uint64(client.MaxWriteExecutionTime.Milliseconds())
	resp, err := c.store.SendReq(bo, req, batch.region, client.ReadTimeoutShort)

	if err != nil {
		return err
	}
	regionErr, err := resp.GetRegionError()
	if err != nil {
		return err
	}
	if regionErr != nil {
		err = bo.Backoff(retry.BoRegionMiss, errors.New(regionErr.String()))
		if err != nil {
			return err
		}
		return c.pessimisticRollbackMutations(bo, batch.mutations)
	}
<<<<<<< HEAD
=======
	if resp.Resp == nil {
		return errors.WithStack(tikverr.ErrBodyMissing)
	}
	if keyErrs := resp.Resp.(*kvrpcpb.PessimisticRollbackResponse).GetErrors(); len(keyErrs) != 0 {
		return tikverr.ExtractKeyErr(keyErrs[0])
	}
	logutil.Logger(bo.GetCtx()).Debug("2PC pessimistic-rollback rpc finished",
		zap.Uint64("txnStartTS", c.startTS),
		zap.Uint64("forUpdateTS", forUpdateTS),
		zap.Uint64("regionID", batch.region.GetID()),
		zap.Int("keyCount", batch.mutations.Len()),
	)
>>>>>>> 2acc03cd (txnkv, tikv: support Classic shared-read primaries, explicit upgrades, and lock pagination (#2184))
	return nil
}

func (actionPessimisticRollback) isInterruptible() bool {
	return false
}

func (c *twoPhaseCommitter) pessimisticLockMutations(
	bo *retry.Backoffer, lockCtx *kv.LockCtx, lockWaitMode kvrpcpb.PessimisticLockWakeUpMode,
	mutations CommitterMutations, isSharedLockUpgrade bool, tracker *pessimisticLockAttemptTracker,
) error {
	if c.sessionID > 0 {
		if val, err := util.EvalFailpoint("beforePessimisticLock"); err == nil {
			// Pass multiple instructions in one string, delimited by commas, to trigger multiple behaviors, like
			// `return("delay,fail")`. Then they will be executed sequentially at once.
			if v, ok := val.(string); ok {
				for _, action := range strings.Split(v, ",") {
					switch action {
					case "delay":
						duration := time.Duration(rand.Int63n(int64(time.Second) * 5))
						logutil.Logger(bo.GetCtx()).Info(
							"[failpoint] injected delay at pessimistic lock",
							zap.Uint64("txnStartTS", c.startTS), zap.Duration("duration", duration),
						)
						time.Sleep(duration)
					case "fail":
						logutil.Logger(bo.GetCtx()).Info(
							"[failpoint] injected failure at pessimistic lock",
							zap.Uint64("txnStartTS", c.startTS),
						)
						return errors.New("injected failure at pessimistic lock")
					}
				}
			}
		}
	}
	return c.doActionOnMutations(
		bo,
		actionPessimisticLock{
			LockCtx:             lockCtx,
			wakeUpMode:          lockWaitMode,
			isInternal:          c.txn.isInternal(),
			isSharedLockUpgrade: isSharedLockUpgrade,
			tracker:             tracker,
		},
		mutations,
	)
}

func (c *twoPhaseCommitter) pessimisticRollbackMutations(bo *retry.Backoffer, mutations CommitterMutations) error {
	isInternal := false
	if c.txn != nil {
		isInternal = c.txn.isInternal()
	} else {
		isInternal = c.isInternal
	}
	return c.doActionOnMutations(bo, actionPessimisticRollback{isInternal: isInternal}, mutations)
}
