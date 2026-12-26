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

package main

import (
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/llm-d/llm-d-router/pkg/epp/scheduling/capture"
)

func TestCurveMatchesLRUAtEverySize(t *testing.T) {
	// Random sessions over two endpoints, whose prompts grow by turns and
	// share a system prompt. A block's hash names its session and depth.
	rng := rand.New(rand.NewPCG(1, 2))
	turns := map[int]int{}
	records := make([]capture.Record, 0, 300)
	for i := range cap(records) {
		session := rng.IntN(20) + 1
		turns[session] += rng.IntN(4) + 1
		hashes := append(make([]uint64, 0, 3+turns[session]), 1, 2, 3)
		for depth := range turns[session] {
			hashes = append(hashes, uint64(session*1000+depth))
		}
		records = append(records, record(i, both[rng.IntN(2)], both, hashes...))
	}

	c := computeCurve(records)
	for size := 1; size < 700; size++ {
		caches := map[string]*lru{"e1": newLRU(size), "e2": newLRU(size)}
		var want rung
		for _, r := range records {
			want.add(caches[r.Endpoint].prefix(r.BlockHashes), len(r.BlockHashes))
			caches[r.Endpoint].store(r.BlockHashes)
		}
		require.Equal(t, want, c.at(size), "size %d", size)
	}
	l, err := computeLadder(records, 200)
	require.NoError(t, err)
	require.Equal(t, l.routed, c.at(100))
}

func TestCurveSizeFor(t *testing.T) {
	// Blocks 1 and 2 return after four other blocks, 7 and 8 right away.
	c := computeCurve([]capture.Record{
		record(0, "e1", both, 1, 2),
		record(1, "e1", both, 3, 4, 5, 6),
		record(2, "e1", both, 1, 2),
		record(3, "e1", both, 7, 8),
		record(4, "e1", both, 7, 8),
	})
	require.Equal(t, []int{1, 2, 5, 6}, c.depths)
	require.Equal(t, 2, c.sizeFor(0.5))
	require.Equal(t, 6, c.sizeFor(0.9))
	require.Equal(t, rung{hits: 3, blocks: 12}, c.at(5))
}

func TestCurveSkipsWhatTheLadderSkips(t *testing.T) {
	records := []capture.Record{
		record(0, "e1", both, 1, 2),
		record(1, "", both, 1, 2),
		record(2, "e1", both),
		record(3, "e1", both, 3, 4),
	}
	c := computeCurve(records)
	require.Equal(t, rung{hits: 0, blocks: 4}, c.at(100))
	require.Zero(t, c.sizeFor(0.9))
}
