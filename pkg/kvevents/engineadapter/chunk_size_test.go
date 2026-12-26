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

package engineadapter

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/vmihailenco/msgpack/v5"

	"github.com/llm-d/llm-d-router/pkg/kvevents"
)

// vllm-project/vllm#65601 adds an optional chunk_size to BlockStored: the token
// span that loads as one unit. The adapter does not read it. This checks that a
// CPU chunk of four 16-token blocks decodes to the same event with the field as
// without it.
func TestVLLMBlockStored_ChunkSizeIsSkipped(t *testing.T) {
	tokens := make([]uint32, 64)
	for i := range tokens {
		tokens[i] = uint32(i)
	}
	parse := func(extra map[string]any) kvevents.GenericEvent {
		stored := map[string]any{
			"type":               "BlockStored",
			"block_hashes":       []uint64{11, 12, 13, 14},
			"parent_block_hash":  nil,
			"token_ids":          tokens,
			"block_size":         16,
			"medium":             "CPU",
			"group_idx":          0,
			"kv_cache_spec_kind": "full_attention",
		}
		for name, value := range extra {
			stored[name] = value
		}
		payload, err := msgpack.Marshal([]any{1.0, []any{stored}, 0})
		require.NoError(t, err)
		_, _, batch, err := NewVLLMAdapter().ParseMessage(&kvevents.RawMessage{Topic: "kv@pod-1@model", Payload: payload})
		require.NoError(t, err)
		require.Len(t, batch.Events, 1)
		return batch.Events[0]
	}

	without := parse(nil)
	require.Len(t, without.(*kvevents.BlockStoredEvent).BlockHashes, 4)
	require.Equal(t, without, parse(map[string]any{"chunk_size": 64}))
}
