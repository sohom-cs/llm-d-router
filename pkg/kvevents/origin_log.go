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

package kvevents

import (
	"maps"
	"math"
	"slices"
)

// maxOriginEvictions bounds the evictions kept for an engine that relays nothing.
const maxOriginEvictions = 1 << 16

// OriginLog puts the changes of one shared cache back in the cache's own order.
// The attached engines relay them at their own pace, so a store can arrive after
// another engine has reported the eviction. Keep one log per model, Location and
// Incarnation. It is not safe for concurrent use.
type OriginLog struct {
	engines map[string]*originEngine
	blocks  map[uint64]originBlock
	gone    []uint64 // blocks without a holder, oldest first
}

type originEngine struct {
	bit uint64
	seq int // the last change it relayed
}

type originBlock struct {
	seq     int    // the last change of the block
	holders uint64 // the engines that reported it and did not withdraw
}

// NewOriginLog returns a log without engines.
func NewOriginLog() *OriginLog {
	return &OriginLog{engines: map[string]*originEngine{}, blocks: map[uint64]originBlock{}}
}

// Attach adds an engine, also one that has relayed nothing yet, since it may
// hold back a store. Detach an engine that restarts before it is attached again.
// Attach returns false when 64 others are attached.
func (l *OriginLog) Attach(engine string) bool {
	free := ^uint64(0)
	for _, e := range l.engines {
		free &^= e.bit
	}
	if l.engines[engine] == nil && free != 0 {
		l.engines[engine] = &originEngine{bit: free & -free, seq: -1}
	}
	return l.engines[engine] != nil
}

// Detach removes an engine and returns the blocks that no other engine reported.
func (l *OriginLog) Detach(engine string) []uint64 {
	removed := l.Withdraw(engine, slices.Collect(maps.Keys(l.blocks)))
	delete(l.engines, engine)
	l.forget()
	return removed
}

// Store applies a store that engine relays and returns the blocks that were not
// in the cache before. A block that has changed since keeps its state.
func (l *OriginLog) Store(engine string, seq int, hashes []uint64) []uint64 {
	return l.apply(engine, seq, hashes, func(b originBlock, bit uint64) originBlock {
		if seq < b.seq {
			return b
		}
		return originBlock{seq, b.holders | bit}
	})
}

// Evict applies an eviction that engine relays and returns the blocks that were
// in the cache until then.
func (l *OriginLog) Evict(engine string, seq int, hashes []uint64) []uint64 {
	return l.apply(engine, seq, hashes, func(b originBlock, _ uint64) originBlock {
		if seq <= b.seq {
			return b
		}
		return originBlock{seq: seq}
	})
}

// Withdraw takes back what engine reported and returns the blocks that no other
// engine reported. It is no eviction and has no place in the order.
func (l *OriginLog) Withdraw(engine string, hashes []uint64) []uint64 {
	return l.apply(engine, -1, hashes, func(b originBlock, bit uint64) originBlock {
		return originBlock{b.seq, b.holders &^ bit}
	})
}

// apply returns the blocks that got their first holder or lost their last one.
func (l *OriginLog) apply(engine string, seq int, hashes []uint64, next func(b originBlock, bit uint64) originBlock) (changed []uint64) {
	e := l.engines[engine]
	if e == nil {
		return nil
	}
	e.seq = max(e.seq, seq)
	for _, hash := range hashes {
		old := l.blocks[hash]
		block := next(old, e.bit)
		if block == old {
			continue
		}
		l.blocks[hash] = block
		if block.holders == 0 {
			l.gone = append(l.gone, hash)
		}
		if (block.holders == 0) != (old.holders == 0) {
			changed = append(changed, hash)
		}
	}
	l.forget()
	return changed
}

// forget drops the evictions that every engine has reached, since none of them
// can relay an older store any more. Beyond maxOriginEvictions the oldest go
// too: a store that comes even later counts until its engine relays the eviction.
func (l *OriginLog) forget() {
	reached := math.MaxInt
	for _, e := range l.engines {
		reached = min(reached, e.seq)
	}
	for len(l.gone) > 0 {
		if block := l.blocks[l.gone[0]]; block.holders == 0 {
			if block.seq > reached && len(l.gone) <= maxOriginEvictions {
				return
			}
			delete(l.blocks, l.gone[0])
		}
		l.gone = l.gone[1:]
	}
}
