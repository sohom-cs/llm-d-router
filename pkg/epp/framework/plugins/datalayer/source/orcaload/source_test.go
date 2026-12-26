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

package orcaload

import (
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	k8stypes "k8s.io/apimachinery/pkg/types"

	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	attrloadsnapshot "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/loadsnapshot"
)

// vLLM's Rust frontend writes this report (vllm-project/vllm#75160).
const rustReport = "TEXT named_metrics.num_requests_running=4, named_metrics.num_requests_waiting=3, " +
	"named_metrics.kv_cache_usage_perc=0.25, named_metrics.step_latency_ms=12.5, named_metrics.prefill_tokens_queued=300"

func TestParseReport(t *testing.T) {
	const all = attrloadsnapshot.FieldRunningReqs | attrloadsnapshot.FieldWaitingReqs | attrloadsnapshot.FieldKVCacheUsage
	for _, tc := range []struct {
		name, header string
		want         *attrloadsnapshot.LoadSnapshot
	}{
		{name: "vllm_rust", header: rustReport,
			want: &attrloadsnapshot.LoadSnapshot{Present: all, RunningReqs: 4, WaitingReqs: 3, KVCacheUsage: 0.25}},
		{name: "vllm_python", header: "TEXT named_metrics.kv_cache_usage_perc=0.5, named_metrics.num_requests_waiting=2.0",
			want: &attrloadsnapshot.LoadSnapshot{Present: all &^ attrloadsnapshot.FieldRunningReqs, WaitingReqs: 2, KVCacheUsage: 0.5}},
		{name: "one_entry_per_engine", header: "TEXT named_metrics.kv_cache_usage_perc=0.5, named_metrics.num_requests_waiting=2.0, " +
			"named_metrics.kv_cache_usage_perc=0.1, named_metrics.num_requests_waiting=5.0",
			want: &attrloadsnapshot.LoadSnapshot{Present: all &^ attrloadsnapshot.FieldRunningReqs, WaitingReqs: 7, KVCacheUsage: 0.3}},
		{name: "idle", header: "text named_metrics.num_requests_running=0",
			want: &attrloadsnapshot.LoadSnapshot{Present: attrloadsnapshot.FieldRunningReqs}},
		{name: "usage_above_one", header: "TEXT named_metrics.kv_cache_usage_perc=1.02",
			want: &attrloadsnapshot.LoadSnapshot{Present: attrloadsnapshot.FieldKVCacheUsage, KVCacheUsage: 1}},
		{name: "json", header: `JSON {"named_metrics":{"num_requests_running":4}}`},
		{name: "no_known_metric", header: "TEXT cpu_utilization=0.3, named_metrics.step_latency_ms=12.5"},
		{name: "no_metrics", header: "TEXT"},
		{name: "negative", header: "TEXT named_metrics.num_requests_running=-1"},
		{name: "not_a_number", header: "TEXT named_metrics.num_requests_running=NaN"},
		{name: "infinite", header: "TEXT named_metrics.num_requests_waiting=Inf"},
		{name: "no_value", header: "TEXT named_metrics.num_requests_running"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := parseReport(tc.header)
			require.Equal(t, tc.want != nil, ok)
			if ok {
				assert.InDelta(t, tc.want.KVCacheUsage, got.KVCacheUsage, 1e-9)
				got.KVCacheUsage = tc.want.KVCacheUsage
				assert.Equal(t, tc.want, got)
			}
		})
	}
}

func newEndpoint(name string, labels map[string]string) fwkdl.Endpoint {
	return fwkdl.NewEndpoint(&fwkdl.EndpointMetadata{
		ID: k8stypes.NamespacedName{Namespace: "default", Name: name}, Address: "10.0.0.1", Labels: labels,
	}, fwkdl.NewMetrics())
}

func newSource(t testing.TB, parameters string) *Source {
	t.Helper()
	plugin, err := Factory("", json.NewDecoder(strings.NewReader(parameters)), nil)
	require.NoError(t, err)
	return plugin.(*Source)
}

func add(t testing.TB, s *Source, endpoints ...fwkdl.Endpoint) {
	t.Helper()
	for _, endpoint := range endpoints {
		require.NoError(t, s.Extract(t.Context(), fwkdl.EndpointEvent{Type: fwkdl.EventAddOrUpdate, Endpoint: endpoint}))
	}
}

// send runs one request to endpoint through the hooks and returns the headers
// that the model server got.
func send(t testing.TB, s *Source, endpoint fwkdl.Endpoint, client map[string]string, report string) map[string]string {
	t.Helper()
	request := &fwksched.InferenceRequest{Headers: client}
	result := &fwksched.SchedulingResult{PrimaryProfileName: "default", ProfileResults: map[string]*fwksched.ProfileRunResult{
		"default": {TargetEndpoints: []fwksched.Endpoint{schedulable(endpoint)}},
	}}
	require.NoError(t, s.PreRequest(t.Context(), request, result))
	s.ResponseHeader(t.Context(), request, &fwkrh.Response{Headers: map[string]string{reportHeader: report}}, endpoint.GetMetadata())
	return request.Headers
}

func schedulable(endpoint fwkdl.Endpoint) fwksched.Endpoint {
	return fwksched.NewEndpoint(endpoint.GetMetadata(), endpoint.GetMetrics(), endpoint.GetAttributes())
}

func latest(s *Source, endpoint fwkdl.Endpoint) *attrloadsnapshot.LoadSnapshot {
	snapshot, _ := attrloadsnapshot.Peek(schedulable(endpoint), s.dataKey)
	return snapshot
}

func TestSourcePublishesTheReportOfTheEndpointThatAnswered(t *testing.T) {
	s := newSource(t, `{"stalenessTTL": "2s"}`)
	now := time.Unix(1000, 0)
	s.now = func() time.Time { return now }
	first, second := newEndpoint("first", nil), newEndpoint("second", nil)
	add(t, s, first, second)
	require.Nil(t, latest(s, first), "no report before the first response")

	headers := send(t, s, first, map[string]string{}, rustReport)
	assert.Equal(t, "TEXT", headers[formatHeader])
	assert.Equal(t, &attrloadsnapshot.LoadSnapshot{
		ObservedAt: now, StalenessTTL: 2 * time.Second, RunningReqs: 4, WaitingReqs: 3, KVCacheUsage: 0.25,
		Present: attrloadsnapshot.FieldRunningReqs | attrloadsnapshot.FieldWaitingReqs | attrloadsnapshot.FieldKVCacheUsage,
	}, latest(s, first))
	assert.Nil(t, latest(s, second))
	assert.True(t, latest(s, first).FreshAt(now.Add(2*time.Second)))
	assert.False(t, latest(s, first).FreshAt(now.Add(2*time.Second+1)))

	send(t, s, first, map[string]string{}, "")
	assert.EqualValues(t, 3, latest(s, first).WaitingReqs, "a response without a report keeps the last one")
	send(t, s, first, map[string]string{}, "TEXT named_metrics.num_requests_waiting=0")
	assert.EqualValues(t, 0, latest(s, first).WaitingReqs)
}

func TestSourceAsksOnlyWhereItReads(t *testing.T) {
	s := newSource(t, `{"podLabelSelector": "engine=vllm"}`)
	vllm, sglang := newEndpoint("vllm", map[string]string{"engine": "vllm"}), newEndpoint("sglang", map[string]string{"engine": "sglang"})
	add(t, s, vllm, sglang)

	assert.Empty(t, send(t, s, sglang, map[string]string{}, rustReport))
	assert.Nil(t, latest(s, sglang))

	headers := send(t, s, vllm, map[string]string{formatHeader: "JSON"}, `JSON {"named_metrics":{"num_requests_running":4}}`)
	assert.Equal(t, "JSON", headers[formatHeader], "a client that asks for a report keeps its format")
	assert.Nil(t, latest(s, vllm))
}

func TestSourceFollowsTheEndpoints(t *testing.T) {
	s := newSource(t, `{"podLabelSelector": "engine=vllm"}`)
	vllm := map[string]string{"engine": "vllm"}
	old, recreated := newEndpoint("pod", vllm), newEndpoint("pod", vllm)

	add(t, s, old)
	send(t, s, old, map[string]string{}, rustReport)
	add(t, s, old)
	require.NotNil(t, latest(s, old), "an update keeps the report")

	add(t, s, recreated)
	assert.Nil(t, latest(s, old))
	assert.Nil(t, latest(s, recreated), "a new endpoint starts without a report")
	send(t, s, recreated, map[string]string{}, rustReport)
	require.NoError(t, s.Extract(t.Context(), fwkdl.EndpointEvent{Type: fwkdl.EventDelete, Endpoint: old}))
	assert.NotNil(t, latest(s, recreated), "a late delete leaves the new endpoint alone")

	require.NoError(t, s.Extract(t.Context(), fwkdl.EndpointEvent{Type: fwkdl.EventDelete, Endpoint: recreated}))
	assert.Nil(t, latest(s, recreated))
	send(t, s, recreated, map[string]string{}, rustReport)
	assert.Nil(t, latest(s, recreated), "a late response does not bring the endpoint back")

	add(t, s, old)
	send(t, s, old, map[string]string{}, rustReport)
	require.NotNil(t, latest(s, old))
	old.GetMetadata().Labels = map[string]string{"engine": "other"}
	add(t, s, old)
	assert.Nil(t, latest(s, old), "an endpoint that stops matching loses its report")
}

func TestSourceConcurrentUse(t *testing.T) {
	s := newSource(t, `{}`)
	endpoint := newEndpoint("pod", nil)
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 200 {
				_ = s.Extract(t.Context(), fwkdl.EndpointEvent{Type: fwkdl.EventAddOrUpdate, Endpoint: endpoint})
				s.ResponseHeader(t.Context(), nil, &fwkrh.Response{Headers: map[string]string{reportHeader: rustReport}}, endpoint.GetMetadata())
				latest(s, endpoint)
				_ = s.Extract(t.Context(), fwkdl.EndpointEvent{Type: fwkdl.EventDelete, Endpoint: endpoint})
			}
		})
	}
	wg.Wait()
	assert.Nil(t, latest(s, endpoint))
}

func TestFactoryRejectsInvalidParameters(t *testing.T) {
	for name, parameters := range map[string]string{
		"zero_ttl":     `{"stalenessTTL": "0s"}`,
		"bad_selector": `{"podLabelSelector": "a in"}`,
		"wrong_type":   `{"podLabelSelector": 1}`,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Factory("load", json.NewDecoder(strings.NewReader(parameters)), nil)
			assert.ErrorContains(t, err, `plugin "load"`)
		})
	}
}

// BenchmarkResponseHeader measures what one response adds: reading the report
// and publishing it.
func BenchmarkResponseHeader(b *testing.B) {
	s := newSource(b, `{}`)
	endpoint := newEndpoint("pod", nil)
	add(b, s, endpoint)
	response := &fwkrh.Response{Headers: map[string]string{reportHeader: rustReport}}
	b.ReportAllocs()
	for b.Loop() {
		s.ResponseHeader(b.Context(), nil, response, endpoint.GetMetadata())
	}
}
