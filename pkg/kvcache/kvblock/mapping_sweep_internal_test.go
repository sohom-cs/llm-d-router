/*
Copyright 2026 The llm-d Authors.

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
	"math/rand"
	"testing"

	"github.com/stretchr/testify/require"
)

// The case of #3503: a lookup keeps the request key of the first block in a full
// index, and its mapping was the oldest.
func TestInMemoryIndex_RemovalResolvesAfterALookupKeptTheKey(t *testing.T) {
	ctx := t.Context()
	index, err := NewInMemoryIndex(&InMemoryIndexConfig{Size: 2, PodCacheSize: 2})
	require.NoError(t, err)
	pod := []PodEntry{{PodIdentifier: "pod-a", DeviceTier: "gpu"}}
	add := func(engine, request BlockHash) {
		require.NoError(t, index.Add(ctx, []BlockHash{engine}, []BlockHash{request}, pod))
	}
	add(101, 201)
	add(102, 202)
	hits, err := index.Lookup(ctx, []BlockHash{201}, nil)
	require.NoError(t, err)
	require.Len(t, hits[201], 1)
	add(103, 203)

	require.NoError(t, index.Evict(ctx, EngineKey, []BlockHash{101}, pod))
	hits, err = index.Lookup(ctx, []BlockHash{201}, nil)
	require.NoError(t, err)
	require.Empty(t, hits[201])
}

// Pods store, look up and remove random blocks in an index that is far too small
// for them. Every credit has to be removable by its engine at any time, and the
// table must follow the request keys, not the number of blocks stored.
func TestInMemoryIndex_MappingsFollowTheRequestKeys(t *testing.T) {
	const size, pods, blocks = 64, 3, 400
	for _, tc := range []struct {
		name string
		// Engine keys and request keys of one store.
		engine, request int
		// Engines whose hash seeds differ report one block under their own keys.
		ownHashes bool
	}{
		{name: "one_to_one", engine: 1, request: 1},
		{name: "own_hashes", engine: 1, request: 1, ownHashes: true},
		{name: "small_engine_blocks", engine: 4, request: 1},
		{name: "large_engine_blocks", engine: 1, request: 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			index, err := NewInMemoryIndex(&InMemoryIndexConfig{Size: size, PodCacheSize: pods})
			require.NoError(t, err)
			rng := rand.New(rand.NewSource(1))
			keys := func(pod, block int) (engine, request []BlockHash, entry []PodEntry) {
				for i := range tc.engine {
					key := 1_000_000 + block*tc.engine + i
					if tc.ownHashes {
						key += (pod + 1) * 1_000_000
					}
					engine = append(engine, BlockHash(key))
				}
				for i := range tc.request {
					request = append(request, BlockHash(1+block*tc.request+i))
				}
				return engine, request, []PodEntry{{PodIdentifier: fmt.Sprint("pod-", pod), DeviceTier: "gpu"}}
			}
			held := map[[2]int]bool{}
			credited := func(pod, block int) bool {
				_, request, entry := keys(pod, block)
				cache, found := index.data.Peek(request[len(request)-1])
				return found && indexOf(cache.load(), entry[0]) >= 0
			}
			for step := range 20_000 {
				pod := rng.Intn(pods)
				block := rng.Intn(blocks)
				if rng.Intn(3) == 0 {
					block = rng.Intn(20) // Hot blocks, which lookups keep.
				}
				engine, request, entry := keys(pod, block)
				switch rng.Intn(4) {
				case 0, 1:
					require.NoError(t, index.Add(ctx, engine, request, entry))
					held[[2]int{pod, block}] = true
				case 2:
					_, err := index.Lookup(ctx, request, nil)
					require.NoError(t, err)
				default:
					if !held[[2]int{pod, block}] {
						continue
					}
					require.NoError(t, index.Evict(ctx, EngineKey, engine, entry))
					delete(held, [2]int{pod, block})
					require.False(t, credited(pod, block), "step %d: pod %d keeps its credit for block %d", step, pod, block)
				}
			}
			needed := size
			if tc.ownHashes {
				needed *= pods
			}
			require.LessOrEqual(t, index.engineToRequestKeys.Len(), 2*needed+size)

			// The table shrinks again once the mappings are no longer in use.
			for pod := range pods {
				require.NoError(t, index.Clear(ctx, fmt.Sprint("pod-", pod)))
			}
			for block := range size {
				engine, request, entry := keys(0, blocks+block)
				require.NoError(t, index.Add(ctx, engine, request, entry))
				require.GreaterOrEqual(t, index.mappingLimit, size)
			}
			require.LessOrEqual(t, index.engineToRequestKeys.Len(), 2*size)
		})
	}
}
