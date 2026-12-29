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

package kvevents_test

import (
	"math/rand"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/llm-d/llm-d-router/pkg/kvevents"
)

func newOriginLog(t *testing.T, engines ...string) *kvevents.OriginLog {
	t.Helper()
	log := kvevents.NewOriginLog()
	for _, engine := range engines {
		require.True(t, log.Attach(engine))
	}
	return log
}

// Three engines relay the cache's log at random paces. A block must be in the
// result exactly when the newest change that any of them relayed is a store.
func TestOriginLogOrdersRelays(t *testing.T) {
	const changes = 120
	engines := []string{"a", "b", "c"}
	for seed := range int64(200) {
		rng := rand.New(rand.NewSource(seed)) //nolint:gosec // deterministic test inputs
		log := newOriginLog(t, engines...)
		hashes, stores, cached := make([]uint64, changes), make([]bool, changes), map[uint64]bool{}
		for seq := range hashes {
			hash := rng.Uint64() % 4
			cached[hash] = !cached[hash]
			hashes[seq], stores[seq] = hash, cached[hash]
		}
		next, newest, held := map[string]int{}, map[uint64]int{}, map[uint64]bool{}
		for next["a"]+next["b"]+next["c"] < 3*changes {
			engine := engines[rng.Intn(3)]
			for range min(rng.Intn(20), changes-next[engine]) {
				seq, hash, apply := next[engine], hashes[next[engine]], log.Evict
				if stores[seq] {
					apply = log.Store
				}
				if len(apply(engine, seq, []uint64{hash})) > 0 {
					held[hash] = stores[seq]
				}
				next[engine], newest[hash] = seq+1, max(newest[hash], seq)
				require.Equal(t, stores[newest[hash]], held[hash], "seed %d: %s relayed %d", seed, engine, seq)
			}
		}
	}
}

func TestOriginLogWithdraw(t *testing.T) {
	log := newOriginLog(t, "a", "b")
	log.Store("a", 5, []uint64{7, 8})
	log.Store("b", 5, []uint64{7})
	require.Empty(t, log.Withdraw("b", []uint64{7}), "a still reports it")
	require.Equal(t, []uint64{7, 8}, log.Withdraw("a", []uint64{7, 8, 9}))
	require.Equal(t, []uint64{8}, log.Store("b", 5, []uint64{8}), "a withdrawal is not an eviction")
	require.Equal(t, []uint64{8}, log.Detach("b"))
	require.Empty(t, log.Store("b", 6, []uint64{8}), "b is not attached")
}

func TestOriginLogSilentEngine(t *testing.T) {
	log := newOriginLog(t, "a", "silent")
	hashes := make([]uint64, 1<<16+1) // one more than the log keeps
	for i := range hashes {
		hashes[i] = uint64(i + 1)
	}
	log.Store("a", 1, hashes)
	log.Evict("a", 2, hashes)
	require.Equal(t, hashes[:1], log.Store("silent", 1, hashes))
	require.Equal(t, hashes[:1], log.Evict("silent", 2, hashes))
}
