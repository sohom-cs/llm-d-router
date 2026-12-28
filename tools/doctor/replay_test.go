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
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	attrmetrics "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/metrics"
	"github.com/llm-d/llm-d-router/pkg/epp/scheduling/capture"
)

// p2p-syncer has no port here, so building a plugin that no profile needs fails.
const candidate = `apiVersion: llm-d.ai/v1
kind: EndpointPickerConfig
plugins:
- type: queue-scorer
- type: utilization-filter
  parameters: {conditions: [{metric: kv-cache-utilization, maxValue: 0.8}]}
- type: session-affinity-scorer
- type: token-load-scorer
- type: p2p-syncer
schedulingProfiles:
- name: default
  plugins:
  - pluginRef: utilization-filter
  - pluginRef: queue-scorer
    weight: 2
  - pluginRef: session-affinity-scorer
  - pluginRef: token-load-scorer
`

// decision returns a record whose endpoints a, b and c have 0, 2 and 4 waiting
// requests.
func decision(live string, usage ...float64) capture.Record {
	state := &capture.State{Endpoints: []string{"ns/a", "ns/b", "ns/c"}, Attributes: capture.Attributes{}}
	queue := attrmetrics.ScalarMetricDataKey("WaitingQueueSize")
	for i, u := range usage {
		state.Metrics = append(state.Metrics, capture.Metrics{Ages: [4]int64{50, 50, 50, 50}, Waiting: 2 * i, KVCacheUsage: u})
		state.Attributes[queue] = append(state.Attributes[queue], attrmetrics.ScalarMetricValue(2*i))
	}
	return capture.Record{Profile: "default", RequestID: "req", Endpoint: live, State: state}
}

func writeConfig(t *testing.T, config string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "candidate.yaml")
	require.NoError(t, os.WriteFile(path, []byte(config), 0o600))
	return path
}

func TestReplayComparesScoresWithLivePicks(t *testing.T) {
	prefill := decision("ns/a", 0.5, 0.9, 0.1)
	prefill.Profile = "prefill"
	path := writeCapture(t,
		decision("ns/a", 0.5, 0.9, 0.1),
		decision("ns/a", 0.1, 0.1, 0.1),
		decision("ns/c", 0.5, 0.9, 0.1),
		decision("ns/b", 0.5, 0.9, 0.1),
		decision("ns/a", 0.9, 0.9, 0.9),
		decision("", 0.5, 0.9, 0.1),
		prefill,
	)
	var out bytes.Buffer
	require.NoError(t, run([]string{"replay", "--config", writeConfig(t, candidate), path}, &out))
	require.Regexp(t, `^profile default: 6 decisions, p50 \d+, p99 \d+ µs each
  live pick has the top score                           2  33.3%
  live pick is removed by utilization-filter            1  16.7%
  live pick scores lower                                1  16.7%
  live run left no endpoint                             1  16.7%
  no endpoint is left after utilization-filter          1  16.7%
  lower by p50 2.000, p99 2.000
not run: plugin session-affinity-scorer: it keeps state from PreRequest, ResponseHeader
not run: plugin token-load-scorer: the capture does not hold InFlightLoadDataKey/inflight-load-producer, UncachedRequestTokensDataKey/inflight-load-producer
not run: profile prefill: the config does not have it
$`, out.String())
}

func TestReplayAddsTheSaturationDetector(t *testing.T) {
	path := writeCapture(t, decision("ns/a", 0.5, 1, 0.1), decision("ns/b", 0.5, 1, 0.1))
	for detector, flowControl := range map[string]string{
		"utilization-detector": "",
		"strict":               "- {name: strict, type: utilization-detector}\nflowControl: {saturationDetector: {pluginRef: strict}}\n",
	} {
		t.Run(detector, func(t *testing.T) {
			config := "apiVersion: llm-d.ai/v1\nkind: EndpointPickerConfig\nschedulingProfiles: [{name: default, plugins: [{pluginRef: queue-scorer}]}]\nplugins:\n- type: queue-scorer\n" + flowControl
			var out bytes.Buffer
			require.NoError(t, run([]string{"replay", "--config", writeConfig(t, config), path}, &out))
			require.Regexp(t, "live pick has the top score +1  50.0%\n  live pick is removed by "+detector+" +1  50.0%\n$", out.String())
		})
	}
}

func TestReplayNeedsEndpointState(t *testing.T) {
	path := writeCapture(t, capture.Record{Profile: "default", RequestID: "req-7"})
	err := run([]string{"replay", "--config", writeConfig(t, candidate), path}, &bytes.Buffer{})
	require.ErrorContains(t, err, "decision req-7 has no endpoint state: start the capture with endpointState=true")
}
