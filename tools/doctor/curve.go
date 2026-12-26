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
	"cmp"
	"fmt"
	"io"
	"math"
	"slices"

	"github.com/llm-d/llm-d-router/pkg/epp/scheduling/capture"
)

// curve is the hit rate of the ladder's Routed rung at every cache size. An
// LRU cache keeps a block for as long as fewer blocks than its capacity were
// used since, so one pass that notes this count for each reused block answers
// for all sizes.
type curve struct {
	blocks int // prompt blocks replayed
	// depths holds, for each block an unbounded cache would hit, the smallest
	// per-endpoint cache in blocks that still holds it, in ascending order.
	depths []int
}

// computeCurve replays records, in time order, with one cache per endpoint
// and each request on the router's pick. It skips what computeLadder skips.
func computeCurve(records []capture.Record) curve {
	stores := map[string]int{}
	for _, r := range records {
		if r.Endpoint != "" {
			stores[r.Endpoint] += len(r.BlockHashes)
		}
	}
	caches := map[string]*recency{}
	var c curve
	for _, r := range records {
		if r.Endpoint == "" || len(r.BlockHashes) == 0 {
			continue
		}
		cache := caches[r.Endpoint]
		if cache == nil {
			cache = newRecency(stores[r.Endpoint])
			caches[r.Endpoint] = cache
		}
		c.blocks += len(r.BlockHashes)
		for _, h := range r.BlockHashes {
			depth := cache.depth(h)
			if depth == 0 {
				break
			}
			c.depths = append(c.depths, depth)
		}
		cache.store(r.BlockHashes)
	}
	slices.Sort(c.depths)
	return c
}

// at returns the hits with a cache of size blocks on each endpoint.
func (c curve) at(size int) rung {
	hits, _ := slices.BinarySearchFunc(c.depths, size+1, cmp.Compare[int])
	return rung{hits: hits, blocks: c.blocks}
}

// sizeFor returns the smallest cache per endpoint, in blocks, that keeps the
// given share, above 0 and up to 1, of the hits an unbounded cache has.
func (c curve) sizeFor(share float64) int {
	if len(c.depths) == 0 {
		return 0
	}
	return c.depths[int(math.Ceil(share*float64(len(c.depths))))-1]
}

// write prints the curve at multiples of the size the ladder used.
func (c curve) write(w io.Writer, size int) error {
	if _, err := fmt.Fprintln(w, "CACHE SIZE (hit rate of the router's picks, by blocks kept per endpoint)"); err != nil {
		return err
	}
	for _, times := range []int{1, 2, 4, 8, 16} {
		if _, err := fmt.Fprintf(w, "  %3dx  %12d  %6s\n", times, times*size, c.at(times*size)); err != nil {
			return err
		}
	}
	_, err := fmt.Fprintf(w, "  unbounded          %6s, 90%% of it needs %d blocks per endpoint (%.1fx)\n",
		rung{hits: len(c.depths), blocks: c.blocks}, c.sizeFor(0.9), float64(c.sizeFor(0.9))/float64(size))
	return err
}

// recency orders an unbounded cache's blocks by their last store. tree is a
// Fenwick tree over store times that counts the blocks last stored at each.
type recency struct {
	last map[uint64]int
	tree []int
	now  int
}

func newRecency(stores int) *recency {
	return &recency{last: map[uint64]int{}, tree: make([]int, stores+1)}
}

// depth returns how many blocks were stored since h was, h included, or 0 if
// h was never stored.
func (r *recency) depth(h uint64) int {
	t, ok := r.last[h]
	if !ok {
		return 0
	}
	older := 0
	for i := t - 1; i > 0; i -= i & -i {
		older += r.tree[i]
	}
	return len(r.last) - older
}

// store marks blocks as used, last to first, as lru.store does.
func (r *recency) store(blocks []uint64) {
	for i := len(blocks) - 1; i >= 0; i-- {
		r.now++
		if t, ok := r.last[blocks[i]]; ok {
			r.count(t, -1)
		}
		r.last[blocks[i]] = r.now
		r.count(r.now, 1)
	}
}

func (r *recency) count(t, n int) {
	for ; t < len(r.tree); t += t & -t {
		r.tree[t] += n
	}
}
