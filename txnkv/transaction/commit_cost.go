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

package transaction

import (
	"bytes"

	"github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"
	"github.com/tikv/client-go/v2/config/retry"
	"github.com/tikv/client-go/v2/internal/locate"
	"github.com/tikv/client-go/v2/internal/resourcecontrol"
	"github.com/tikv/client-go/v2/kv"
	"github.com/tikv/pd/client/resource_group/controller"
)

// CommitCost describes the expected successful write requests, weighted by the charged replica count.
type CommitCost struct {
	WeightedWriteBytes    float64
	WeightedWriteRequests float64
}

// EstimatedWRU applies the PD write model without reserving tokens or modifying consumption.
func (cost CommitCost) EstimatedWRU(cfg *controller.RUConfig) float64 {
	if cfg == nil || cost.WeightedWriteRequests <= 0 {
		return 0
	}
	calc := controller.KVCalculator{RUConfig: cfg}
	var base, total rmpb.Consumption
	calc.BeforeKVRequest(&base, resourcecontrol.NewRequestInfo(0, 0, 1, false))
	calc.BeforeKVRequest(&total, resourcecontrol.NewRequestInfo(max(0, int64(cost.WeightedWriteBytes)), 0, 1, false))
	return total.WRU + (cost.WeightedWriteRequests-1)*base.WRU
}

type commitCostBuilder struct {
	loc                                  *locate.KeyLocation
	replicas, limit, preSize, commitSize int
	pre, commit                          CommitCost
	preBatches, commitKeyBytes           int
	primaryReplicas                      int
}

func locateCommitRegion(cache *locate.RegionCache, bo *retry.Backoffer, key []byte) (*locate.KeyLocation, *locate.Region, error) {
	for {
		loc, err := cache.LocateKey(bo, key)
		if err != nil {
			return nil, nil, err
		}
		if region := cache.GetCachedRegionWithRLock(loc.Region); region != nil {
			return loc, region, nil
		}
		if err := bo.Backoff(retry.BoRegionMiss, errors.New("commit region was evicted from cache")); err != nil {
			return nil, nil, err
		}
	}
}

// estimateCommitCost reads the final mutations and warms the same Region cache used by prewrite.
func (c *twoPhaseCommitter) estimateCommitCost(bo *retry.Backoffer) (CommitCost, error) {
	if !c.txn.estimateCommitCost {
		return CommitCost{}, nil
	}
	cache := c.store.GetRegionCache()
	primary := c.primary()
	b := commitCostBuilder{limit: int(kv.TxnCommitBatchSize.Load())}
	for i := range c.mutations.Len() {
		key := c.mutations.GetKey(i)
		if b.loc == nil || !b.loc.Contains(key) {
			loc, region, err := locateCommitRegion(cache, bo, key)
			if err != nil {
				return CommitCost{}, err
			}
			b.loc = loc
			b.replicas = max(1, int(locate.ResourceControlReplicaCount(region.GetMeta())))
			b.preSize, b.commitSize = 0, 0
		}
		if bytes.Equal(key, primary) {
			b.primaryReplicas = b.replicas
		}
		b.add(key, len(c.mutations.GetValue(i)), c.mutations.GetOp(i) != kvrpcpb.Op_CheckNotExists)
	}
	return b.finish(c), nil
}

func (b *commitCostBuilder) add(key []byte, valueBytes int, commit bool) {
	weight := float64(b.replicas)
	if b.preSize == 0 || b.preSize >= b.limit {
		b.pre.WeightedWriteRequests += weight
		b.preSize = 0
		b.preBatches++
	}
	size := len(key) + valueBytes
	b.preSize += size
	b.pre.WeightedWriteBytes += weight * float64(size)
	if commit {
		if b.commitSize == 0 || b.commitSize >= b.limit {
			b.commit.WeightedWriteRequests += weight
			b.commitSize = 0
		}
		b.commitSize += len(key)
		b.commitKeyBytes += len(key)
		b.commit.WeightedWriteBytes += weight * float64(len(key))
	}
}

func (b *commitCostBuilder) finish(c *twoPhaseCommitter) CommitCost {
	cost := b.pre
	primaryBytes := len(c.primary())
	cost.WeightedWriteBytes += cost.WeightedWriteRequests * float64(primaryBytes)
	// Only a batch containing the primary includes the secondary keys in prewrite.
	if c.isAsyncCommit() && b.primaryReplicas > 0 {
		cost.WeightedWriteBytes += float64(max(0, b.commitKeyBytes-primaryBytes)) * float64(b.primaryReplicas)
	}
	// Use the successful 1PC estimate for a single batch. TiKV may still fall back.
	if !c.isOnePC() || b.preBatches != 1 {
		cost.WeightedWriteBytes += b.commit.WeightedWriteBytes
		cost.WeightedWriteRequests += b.commit.WeightedWriteRequests
	}
	return cost
}
