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

package capture_test

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/llm-d/llm-d-router/pkg/epp/datalayer"
	"github.com/llm-d/llm-d-router/pkg/epp/engine"
	fwkrequest "github.com/llm-d/llm-d-router/pkg/epp/framework/common/request"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	attrconcurrency "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/concurrency"
	attrcapacity "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/enginecapacity"
	attrmetrics "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/metrics"
	attrmodels "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/models"
	attrprefix "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/prefix"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/scheduling/picker/maxscore"
	"github.com/llm-d/llm-d-router/pkg/epp/scheduling"
	"github.com/llm-d/llm-d-router/pkg/epp/scheduling/capture"
)

// replayed are the filters and scorers whose data a State holds, with parameters
// under which their results depend on it.
var replayed = map[string]string{
	"active-request-scorer":                    ``,
	"concurrency-detector":                     `{"maxConcurrency": 20}`,
	"context-length-aware":                     `{"enableFiltering": true}`,
	"decode-filter":                            ``,
	"encode-filter":                            ``,
	"endpoint-attribute-filter":                `{"attributeKey": "WaitingQueueSize", "algorithm": {"type": "threshold", "threshold": {"operator": "LessThan", "value": 5}}}`,
	"endpoint-attribute-scorer":                `{"attributeKey": "KVCacheUsagePercent", "algorithm": {"type": "linear_lower_is_better"}}`,
	"kv-cache-utilization-scorer":              ``,
	"label-selector-filter":                    `{"matchLabels": {"zone": "z1"}}`,
	"load-aware-scorer":                        `{"threshold": 10}`,
	"multicluster-kv-cache-utilization-scorer": ``,
	"multicluster-prefix-cache-scorer":         ``,
	"multicluster-queue-scorer":                ``,
	"prefill-filter":                           ``,
	"prefix-cache-affinity-filter":             `{"affinityThreshold": 0.5}`,
	"prefix-cache-scorer":                      ``,
	"queue-scorer":                             ``,
	"running-requests-size-scorer":             ``,
	"token-load-scorer":                        ``,
	"utilization-detector":                     ``,
	"utilization-filter":                       `{"conditions": [{"metric": "waiting-queue", "maxValue": 5}]}`,
}

// randomEndpoint returns an endpoint as the director passes it to the scheduler.
// Some lack a label, an attribute or a scraped value.
func randomEndpoint(r *rand.Rand, now time.Time, name string) fwksched.Endpoint {
	metadata := &fwkdl.EndpointMetadata{ID: fwkdl.ID{Namespace: "ns", Name: name}, Labels: map[string]string{
		"llm-d.ai/role": []string{"decode", "prefill", "encode"}[r.IntN(3)], "llm-d.ai/context-length-range": fmt.Sprintf("0-%d", 100*r.IntN(12)),
	}}
	metrics := &fwkdl.Metrics{RunningRequestsSize: r.IntN(40), WaitingQueueSize: r.IntN(8), KVCacheUsagePercent: r.Float64(), CacheBlockSize: 16, CacheNumBlocks: 1000}
	attributes := fwkdl.NewAttributes()
	if r.IntN(2) == 0 {
		metadata.Labels["zone"] = fmt.Sprintf("z%d", r.IntN(2))
		seqs := int64(5 + r.IntN(20))
		attributes.Put(attrcapacity.EngineCapacityAttributeKey, &attrcapacity.EngineCapacity{MaxNumSeqs: &seqs})
	}
	metrics.UpdateTime = now.Add(-time.Duration(r.IntN(300)) * time.Millisecond)
	for field, value := range map[fwkdl.ScalarField]float64{
		fwkdl.ScalarFieldWaitingQueueSize:    float64(metrics.WaitingQueueSize),
		fwkdl.ScalarFieldRunningRequestsSize: float64(metrics.RunningRequestsSize),
		fwkdl.ScalarFieldKVCacheUsagePercent: metrics.KVCacheUsagePercent,
	} {
		scraped := metrics.UpdateTime
		switch r.IntN(8) {
		case 0:
			continue
		case 1: // the last scrape did not have it
			scraped = scraped.Add(-time.Minute)
		}
		attributes.Put(attrmetrics.ScalarMetricDataKey(field.String()), attrmetrics.ScalarMetricValue(value))
		update := fwkdl.NewScalarSampleUpdate(metrics.ScalarSamples, "test", scraped, 0)
		update.Observe(field, value)
		metrics.ScalarSamples = update.Result()
	}
	attributes.Put(attrmetrics.MultiClusterQueueSizeDataKey, attrmetrics.ScalarMetricValue(r.IntN(9)))
	attributes.Put(attrmetrics.MultiClusterKVCacheUtilizationDataKey, attrmetrics.ScalarMetricValue(r.Float64()))
	attributes.Put(attrmodels.ModelsAttributeKey, attrmodels.ModelDataCollection{})
	endpoint := fwksched.NewEndpointFromSnapshot(metadata, metrics, attributes)
	endpoint.Put(attrprefix.PrefixCacheMatchInfoDataKey, attrprefix.NewPrefixCacheMatchInfo(r.IntN(11), 10, 64).WithCachedBlockCount(r.IntN(11)))
	endpoint.Put(attrconcurrency.InFlightLoadDataKey, &attrconcurrency.InFlightLoad{Tokens: int64(r.IntN(90000)), Requests: int64(r.IntN(30))})
	endpoint.Put(attrconcurrency.UncachedRequestTokensDataKey, &attrconcurrency.UncachedRequestTokens{Tokens: int64(r.IntN(5000))})
	return endpoint
}

// scores returns the score of each endpoint that the profile leaves.
func scores(t *testing.T, profile *scheduling.SchedulerProfile, request *fwksched.InferenceRequest, endpoints []fwksched.Endpoint) map[string]float64 {
	t.Helper()
	left := map[string]float64{}
	if result, err := profile.Run(t.Context(), request, endpoints); err == nil {
		for _, candidate := range result.ScoredCandidates {
			left[candidate.GetMetadata().ID.String()] = candidate.Score
		}
	}
	return left
}

func TestStateHoldsWhatPluginsRead(t *testing.T) {
	engine.RegisterInTreePlugins()
	for name, parameters := range replayed {
		t.Run(name, func(t *testing.T) {
			plugin, err := fwkplugin.Registry[name](name, fwkplugin.StrictDecoder([]byte(parameters)), fwkplugin.NewEppHandle(t.Context(), nil))
			require.NoError(t, err)
			datalayer.RegisterScopeSpecs([]fwkplugin.Plugin{plugin})
			if scorer, ok := plugin.(fwksched.Scorer); ok {
				plugin = scheduling.NewWeightedScorer(scorer, 1)
			}
			profile := scheduling.NewSchedulerProfile().WithPicker(maxscore.NewMaxScorePicker(1))
			require.NoError(t, profile.AddPlugins(plugin))

			r, results := rand.New(rand.NewPCG(1, 2)), map[string]bool{}
			for range 200 {
				now := time.Now()
				request := &fwksched.InferenceRequest{Body: &fwkrequest.InferenceRequestBody{
					TokenizedRequest: fwkrequest.NewTokenizedRequest([][]uint32{make([]uint32, r.IntN(1200))}),
				}}
				endpoints := []fwksched.Endpoint{randomEndpoint(r, now, "a"), randomEndpoint(r, now, "b"), randomEndpoint(r, now, "c"), randomEndpoint(r, now, "d")}
				line, err := json.Marshal(capture.NewState(request, endpoints, now))
				require.NoError(t, err)
				live := scores(t, profile, request, endpoints)

				var state capture.State
				require.NoError(t, json.Unmarshal(line, &state))
				require.Equal(t, []fwkplugin.DataKey{attrmodels.ModelsAttributeKey}, state.Omitted)
				request, endpoints = state.Restore(time.Now())
				require.Equal(t, live, scores(t, profile, request, endpoints))
				results[fmt.Sprint(live)] = true
			}
			require.Greater(t, len(results), 10, "the results do not depend on the state")
		})
	}
}

func TestNewStatePinsAttributes(t *testing.T) {
	key, load, attributes := attrmetrics.ScalarMetricDataKey("load"), 0, fwkdl.NewAttributes()
	attributes.Put(key, &fwkdl.DynamicAttribute{Get: func() fwkdl.Cloneable {
		load++
		return attrmetrics.ScalarMetricValue(load)
	}})
	endpoint := fwksched.NewEndpointFromSnapshot(&fwkdl.EndpointMetadata{}, nil, attributes)
	state := capture.NewState(&fwksched.InferenceRequest{}, []fwksched.Endpoint{endpoint}, time.Now())
	value, ok := endpoint.Get(key)
	require.True(t, ok)
	require.Equal(t, state.Attributes[key][0], value)
}

// BenchmarkNewState measures what the endpoint state adds to a sampled decision.
func BenchmarkNewState(b *testing.B) {
	for _, n := range []int{10, 50, 100} {
		b.Run(fmt.Sprintf("endpoints_%d", n), func(b *testing.B) {
			r, now, endpoints := rand.New(rand.NewPCG(1, 2)), time.Now(), make([]fwksched.Endpoint, n)
			for i := range endpoints {
				endpoints[i] = randomEndpoint(r, now, fmt.Sprintf("pod-%d", i))
			}
			b.ReportAllocs()
			for b.Loop() {
				_ = capture.NewState(&fwksched.InferenceRequest{}, endpoints, now)
			}
		})
	}
}
