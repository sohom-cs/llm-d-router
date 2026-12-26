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

package metrics

// Attribute keys for the outcomes of the KV cache hints a model server received.
// Each value is the cumulative count over the Pod's engines and action types, so
// it restarts from zero when the model server restarts.
const (
	// KVHintActionsAppliedKey holds the hint actions the engine carried out.
	KVHintActionsAppliedKey = "KVHintActionsApplied"
	// KVHintActionsIgnoredKey holds the cpu.* actions of a type the engine does not know.
	KVHintActionsIgnoredKey = "KVHintActionsIgnored"
	// KVHintActionsRejectedKey holds the hint actions with an invalid payload.
	KVHintActionsRejectedKey = "KVHintActionsRejected"
	// KVHintRetainedKeysKey holds the keys that a cpu.retain action protected.
	KVHintRetainedKeysKey = "KVHintRetainedKeys"
	// KVHintRetainNotCachedKeysKey holds the keys of cpu.retain actions that the
	// CPU tier did not hold any more.
	KVHintRetainNotCachedKeysKey = "KVHintRetainNotCachedKeys"
	// KVHintRetainOverLimitKeysKey holds the keys of cpu.retain actions that found
	// the engine's lease table full.
	KVHintRetainOverLimitKeysKey = "KVHintRetainOverLimitKeys"
)

var (
	KVHintActionsAppliedDataKey      = ScalarMetricDataKey(KVHintActionsAppliedKey)
	KVHintActionsIgnoredDataKey      = ScalarMetricDataKey(KVHintActionsIgnoredKey)
	KVHintActionsRejectedDataKey     = ScalarMetricDataKey(KVHintActionsRejectedKey)
	KVHintRetainedKeysDataKey        = ScalarMetricDataKey(KVHintRetainedKeysKey)
	KVHintRetainNotCachedKeysDataKey = ScalarMetricDataKey(KVHintRetainNotCachedKeysKey)
	KVHintRetainOverLimitKeysDataKey = ScalarMetricDataKey(KVHintRetainOverLimitKeysKey)
)
