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

package capture

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	fwkrequest "github.com/llm-d/llm-d-router/pkg/epp/framework/common/request"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	attrconcurrency "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/concurrency"
	attrcapacity "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/enginecapacity"
	attrmetrics "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/metrics"
	attrprefix "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/prefix"
)

// State is what filters and scorers read when they schedule a request: the
// endpoints before the first filter, and the request without its prompt.
type State struct {
	Model        string `json:"model,omitempty"`
	Priority     int    `json:"priority,omitempty"`
	PromptTokens int    `json:"promptTokens,omitempty"`
	// The lists are in the order of Endpoints.
	Endpoints  []string            `json:"endpoints"`
	Labels     []map[string]string `json:"labels"`
	Metrics    []Metrics           `json:"metrics"`
	Attributes Attributes          `json:"attributes,omitempty"`
	// Omitted names the attributes that a record can't hold.
	Omitted []fwkplugin.DataKey `json:"omitted,omitempty"`
}

// Metrics are the scraped values that filters and scorers read.
type Metrics struct {
	Running      int     `json:"running"`
	Waiting      int     `json:"waiting"`
	KVCacheUsage float64 `json:"kvCacheUsage"`
	BlockSize    int     `json:"blockSize,omitempty"`
	Blocks       int     `json:"blocks,omitempty"`
	// Ages are the microseconds since the last scrape and since the last value
	// of each of sampledFields, or -1 when there was none.
	Ages [4]int64 `json:"ages"`
}

var sampledFields = [3]fwkdl.ScalarField{fwkdl.ScalarFieldRunningRequestsSize, fwkdl.ScalarFieldWaitingQueueSize, fwkdl.ScalarFieldKVCacheUsagePercent}

// Attributes are the attributes of the endpoints, null where an endpoint has
// none. Numbers are kept under any key, other types only those of attributeTypes.
type Attributes map[fwkplugin.DataKey][]fwkdl.Cloneable

var attributeTypes = map[string]func() fwkdl.Cloneable{
	attrprefix.PrefixCacheMatchInfoDataKey.DataType():       func() fwkdl.Cloneable { return &attrprefix.PrefixCacheMatchInfo{} },
	attrconcurrency.InFlightLoadDataKey.DataType():          func() fwkdl.Cloneable { return &attrconcurrency.InFlightLoad{} },
	attrconcurrency.UncachedRequestTokensDataKey.DataType(): func() fwkdl.Cloneable { return &attrconcurrency.UncachedRequestTokens{} },
	attrcapacity.EngineCapacityAttributeKey.DataType():      func() fwkdl.Cloneable { return &attrcapacity.EngineCapacity{} },
}

// NewState returns the state for a decision that is made at now. Call it before
// the scheduler runs: it pins the attributes, so that the plugins read the values
// of the state even if others replace them. The state shares the labels.
func NewState(request *fwksched.InferenceRequest, endpoints []fwksched.Endpoint, now time.Time) *State {
	n := len(endpoints)
	s := &State{
		Model: request.TargetModel, Priority: request.Objectives.Priority,
		Endpoints: make([]string, n), Labels: make([]map[string]string, n), Metrics: make([]Metrics, n), Attributes: Attributes{},
	}
	if request.Body != nil {
		s.PromptTokens = request.Body.TokenizedRequest.TokenCount()
	}
	for i, endpoint := range endpoints {
		metadata := endpoint.GetMetadata()
		s.Endpoints[i], s.Labels[i], s.Metrics[i] = metadata.ID.String(), metadata.Labels, newMetrics(endpoint.GetMetrics(), now)
		for _, key := range endpoint.Keys() {
			value, ok := attrprefix.PeekAttribute(endpoint, key)
			if _, number := value.(attrmetrics.ScalarMetricValue); number || ok && attributeTypes[key.DataType()] != nil {
				s.Attributes.set(key, i, n, value)
				endpoint.Put(key, value)
			} else if ok && !slices.Contains(s.Omitted, key) {
				s.Omitted = append(s.Omitted, key)
			}
		}
	}
	s.Omitted = append(s.Omitted, request.AttributeKeys()...)
	return s
}

func (a Attributes) set(key fwkplugin.DataKey, i, n int, value fwkdl.Cloneable) {
	if a[key] == nil {
		a[key] = make([]fwkdl.Cloneable, n)
	}
	a[key][i] = value
}

// get returns the value of endpoint i, or the zero value.
func get[V any](column []V, i int) (value V) {
	if i < len(column) {
		value = column[i]
	}
	return value
}

func newMetrics(m *fwkdl.Metrics, now time.Time) Metrics {
	if m == nil {
		m = &fwkdl.Metrics{}
	}
	metrics := Metrics{Running: m.RunningRequestsSize, Waiting: m.WaitingQueueSize, KVCacheUsage: m.KVCacheUsagePercent, BlockSize: m.CacheBlockSize, Blocks: m.CacheNumBlocks}
	times := [4]time.Time{m.UpdateTime}
	for i, field := range sampledFields {
		sample, _ := m.ScalarSample(field)
		times[i+1] = sample.ScrapeTime
	}
	for i, scraped := range times {
		if metrics.Ages[i] = -1; !scraped.IsZero() {
			metrics.Ages[i] = now.Sub(scraped).Microseconds()
		}
	}
	return metrics
}

func (m Metrics) at(now time.Time) *fwkdl.Metrics {
	metrics := &fwkdl.Metrics{RunningRequestsSize: m.Running, WaitingQueueSize: m.Waiting, KVCacheUsagePercent: m.KVCacheUsage, CacheBlockSize: m.BlockSize, CacheNumBlocks: m.Blocks}
	values := []float64{0, float64(m.Running), float64(m.Waiting), m.KVCacheUsage}
	for i, age := range m.Ages {
		if age < 0 {
			continue
		}
		scraped := now.Add(-time.Duration(age) * time.Microsecond)
		if i == 0 {
			metrics.UpdateTime = scraped
			continue
		}
		update := fwkdl.NewScalarSampleUpdate(metrics.ScalarSamples, "capture", scraped, 0)
		update.Observe(sampledFields[i-1], values[i])
		metrics.ScalarSamples = update.Result()
	}
	return metrics
}

// Restore returns the request and the endpoints as they would be if the decision
// was made at now. The request has no headers, and its token IDs are zero.
func (s *State) Restore(now time.Time) (*fwksched.InferenceRequest, []fwksched.Endpoint) {
	request := &fwksched.InferenceRequest{
		TargetModel: s.Model, Objectives: fwksched.RequestObjectives{Priority: s.Priority},
		Headers: map[string]string{}, Body: &fwkrequest.InferenceRequestBody{Model: s.Model},
	}
	if s.PromptTokens > 0 {
		request.Body.TokenizedRequest = fwkrequest.NewTokenizedRequest([][]uint32{make([]uint32, s.PromptTokens)})
	}
	endpoints := make([]fwksched.Endpoint, len(s.Endpoints))
	for i, id := range s.Endpoints {
		namespace, name, _ := strings.Cut(id, "/")
		metadata := &fwkdl.EndpointMetadata{ID: fwkdl.ID{Namespace: namespace, Name: name}, Labels: get(s.Labels, i)}
		endpoints[i] = fwksched.NewEndpoint(metadata, get(s.Metrics, i).at(now), nil)
		for key, values := range s.Attributes {
			if value := get(values, i); value != nil {
				endpoints[i].Put(key, value)
			}
		}
	}
	return request, endpoints
}

// UnmarshalJSON implements json.Unmarshaler.
func (a *Attributes) UnmarshalJSON(data []byte) error {
	var columns map[fwkplugin.DataKey][]json.RawMessage
	if err := json.Unmarshal(data, &columns); err != nil {
		return err
	}
	*a = Attributes{}
	for key, column := range columns {
		for i, raw := range column {
			var number attrmetrics.ScalarMetricValue
			var value fwkdl.Cloneable
			var err error
			if newAttribute := attributeTypes[key.DataType()]; string(raw) == "null" {
				continue
			} else if newAttribute != nil {
				value = newAttribute()
				err = json.Unmarshal(raw, value)
			} else {
				err = json.Unmarshal(raw, &number)
				value = number
			}
			if err != nil {
				return fmt.Errorf("attribute %s: %w", key, err)
			}
			a.set(key, i, len(column), value)
		}
	}
	return nil
}
