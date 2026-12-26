/*
Copyright 2025 The llm-d Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

	http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package kvblock

import (
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/llm-d/llm-d-router/pkg/common/observability/logging"
)

// TestCostAwareKeyIndexBoundedUnderEviction verifies keyIndex does not grow with
// every key ever added. keyIndex exists only so Clear can enumerate keys (ristretto
// has no iteration); without pruning it would defeat the cost cache's memory bound.
// The OnEvict/OnReject callback prunes keyIndex whenever ristretto drops an entry,
// so after adding N keys to a cache sized for ~2, keyIndex tracks the live set, not N.
func TestCostAwareKeyIndexBoundedUnderEviction(t *testing.T) {
	ctx := logging.NewTestLoggerIntoContext(t.Context())

	// Size the cache to hold only a couple of single-entry keys.
	probe := &CostPodCache{}
	probe.Add(PodEntry{PodIdentifier: "pod", DeviceTier: "gpu"})
	oneKeyCost := probe.CalculateByteSize(BlockHash(1).String())

	cfg := DefaultCostAwareMemoryIndexConfig()
	cfg.Size = fmt.Sprintf("%d", 2*oneKeyCost) // room for ~2 keys
	cfg.NumCounters = 10_000

	index, err := NewCostAwareMemoryIndex(cfg)
	require.NoError(t, err)

	const n = 1000
	for i := uint64(0); i < n; i++ {
		key := BlockHash(i + 1)
		require.NoError(t, index.Add(ctx,
			[]BlockHash{key}, []BlockHash{key},
			[]PodEntry{{PodIdentifier: "pod", DeviceTier: "gpu"}}))
	}

	index.keyIndexMu.Lock()
	got := len(index.keyIndex)
	index.keyIndexMu.Unlock()

	t.Logf("keyIndex size after %d adds into a ~2-key cache: %d", n, got)
	// Must stay near the live cost-cache set, not grow with every Add.
	assert.Less(t, got, n/10, "keyIndex should be pruned on eviction/rejection, not retain every key")
}

// TestCostAwareMappingsFollowTheBudget stores far more blocks than fit. The engine
// key mappings of the blocks that Ristretto dropped have to go with them, and an
// engine must still be able to remove every block that is left.
func TestCostAwareMappingsFollowTheBudget(t *testing.T) {
	pods := []PodEntry{{PodIdentifier: "pod-a", DeviceTier: "gpu"}, {PodIdentifier: "pod-b", DeviceTier: "gpu"}}
	for _, tc := range []struct {
		name string
		// Engine keys and request keys of one store.
		engine, request int
	}{
		{name: "one_to_one", engine: 1, request: 1},
		{name: "small_engine_blocks", engine: 4, request: 1},
		{name: "large_engine_blocks", engine: 1, request: 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := logging.NewTestLoggerIntoContext(t.Context())
			cfg := DefaultCostAwareMemoryIndexConfig()
			cfg.Size = "256KiB"
			cfg.NumCounters = 100_000
			index, err := NewCostAwareMemoryIndex(cfg)
			require.NoError(t, err)

			// Each pod reports a block under engine keys of its own.
			keys := func(pod, block int) (engine, request []BlockHash) {
				for i := range tc.engine {
					engine = append(engine, BlockHash((pod+1)*1_000_000+block*tc.engine+i))
				}
				for i := range tc.request {
					request = append(request, BlockHash(1+block*tc.request+i))
				}
				return engine, request
			}
			const blocks = 10_000
			for block := range blocks {
				for pod := range pods {
					engine, request := keys(pod, block)
					require.NoError(t, index.Add(ctx, engine, request, pods[pod:pod+1]))
				}
			}
			live := len(index.snapshotKeyIndex())
			require.Less(t, live, blocks*tc.request/4, "the budget must be too small for the blocks")
			require.LessOrEqual(t, index.requestKeys.Len(), live*tc.engine*len(pods))

			credited := func(pod int, request BlockHash) bool {
				hits, err := index.Lookup(ctx, []BlockHash{request}, nil)
				require.NoError(t, err)
				return slices.Contains(hits[request], pods[pod])
			}
			removed := 0
			for block := range blocks {
				for pod := range pods {
					engine, request := keys(pod, block)
					last := request[len(request)-1]
					if !credited(pod, last) {
						continue
					}
					removed++
					require.NoError(t, index.Evict(ctx, EngineKey, engine, pods[pod:pod+1]))
					require.False(t, credited(pod, last), "pod %d keeps its credit for block %d", pod, block)
				}
			}
			require.Positive(t, removed)
		})
	}
}
