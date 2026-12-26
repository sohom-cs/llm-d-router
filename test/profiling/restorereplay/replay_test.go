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

// Package restorereplay replays a request trace through the router's in-flight load producer, prefix affinity
// filter and token-load score, against simulated pods with a GPU cache and a CPU cache tier. It answers how much
// a charge for restoring cached tokens from CPU memory changes routing, and what it is worth (#5421).
package restorereplay

import (
	"bufio"
	"container/list"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"k8s.io/apimachinery/pkg/types"

	fwkrequest "github.com/llm-d/llm-d-router/pkg/epp/framework/common/request"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	attrprefix "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/prefix"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/dataproducer/inflightload"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/scheduling/filter/prefixcacheaffinity"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/scheduling/scorer/tokenload"
	"github.com/llm-d/llm-d-router/pkg/kvcache"
	"github.com/llm-d/llm-d-router/test/utils"
)

const (
	blockTokens = 512 // block size of the Mooncake traces
	cpuWeight   = 0.8 // tier weight of precise-prefix-cache-producer for a CPU block
	tpot        = 20 * time.Millisecond
)

type traceRequest struct {
	Timestamp    int64    `json:"timestamp"` // ms
	InputLength  int      `json:"input_length"`
	OutputLength int      `json:"output_length"`
	HashIDs      []uint64 `json:"hash_ids"`
}

// scenario describes the pods and the load. Speeds are per token.
type scenario struct {
	pods                 int
	gpuTokens, cpuTokens int
	prefill, restore     time.Duration
	speedup              float64 // the trace runs this much faster
	threshold            float64 // affinityThreshold, or 0 for a profile without the affinity filter
}

// blockLRU is a cache tier.
type blockLRU struct {
	capacity int
	order    *list.List
	blocks   map[uint64]*list.Element
}

func newBlockLRU(capacity int) *blockLRU {
	return &blockLRU{capacity: capacity, order: list.New(), blocks: map[uint64]*list.Element{}}
}

func (c *blockLRU) has(block uint64) bool { _, ok := c.blocks[block]; return ok }

// touch makes the blocks of a prompt the most recent ones, its first block last, so that tails are evicted first.
func (c *blockLRU) touch(prompt []uint64) {
	for _, block := range slices.Backward(prompt) {
		if e, ok := c.blocks[block]; ok {
			c.order.MoveToFront(e)
			continue
		}
		c.blocks[block] = c.order.PushFront(block)
	}
	for c.order.Len() > c.capacity {
		oldest := c.order.Back()
		c.order.Remove(oldest)
		delete(c.blocks, oldest.Value.(uint64))
	}
}

// pod serves prefills one after the other. Restores of one pod share its link to CPU memory and do not block the
// prefills of other requests.
type pod struct {
	gpu, cpu            *blockLRU
	prefillAt, linkFree time.Time
}

// chains returns the leading blocks of the prompt in GPU memory, in CPU memory, and in either.
func (p *pod) chains(prompt []uint64) (gpu, cpu, cached int) {
	onGPU, onCPU := true, true
	for _, block := range prompt {
		inGPU, inCPU := p.gpu.has(block), p.cpu.has(block)
		if onGPU = onGPU && inGPU; onGPU {
			gpu++
		}
		if onCPU = onCPU && inCPU; onCPU {
			cpu++
		}
		if !inGPU && !inCPU {
			break
		}
		cached++
	}
	return gpu, cpu, cached
}

// serve queues a request and returns the time of its first token.
func (p *pod) serve(s scenario, r *traceRequest, gpu, cached int) time.Time {
	now := time.Now()
	ready := now
	if restored := (cached - gpu) * blockTokens; restored > 0 {
		start := later(now, p.linkFree)
		ready = start.Add(time.Duration(restored) * s.restore)
		p.linkFree = ready
	}
	uncached := max(1, r.InputLength-cached*blockTokens)
	first := later(ready, p.prefillAt).Add(time.Duration(uncached) * s.prefill)
	p.prefillAt = first
	p.gpu.touch(r.HashIDs)
	p.cpu.touch(r.HashIDs)
	return first
}

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

type result struct {
	ttft                         []time.Duration
	prompt, restored, recomputed int64
	flips                        int
}

func replay(t *testing.T, trace []traceRequest, s scenario, factor float64, seed uint64) *result {
	t.Helper()
	res := &result{}
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		handle := utils.NewTestHandle(ctx)
		plugin, err := inflightload.InFlightLoadProducerFactory(inflightload.InFlightLoadProducerType, nil, handle)
		if err != nil {
			t.Fatal(err)
		}
		producer := plugin.(*inflightload.InFlightLoadProducer)
		params := fmt.Sprintf(`{"affinityThreshold": %g, "peakPrefillThroughput": %g}`, max(s.threshold, 0.01), float64(time.Second)/float64(s.prefill))
		filterPlugin, err := prefixcacheaffinity.Factory(prefixcacheaffinity.PluginType, json.NewDecoder(strings.NewReader(params)), handle)
		if err != nil {
			t.Fatal(err)
		}
		filter := filterPlugin.(fwksched.Filter)
		scorerPlugin, err := tokenload.TokenLoadScorerFactory(tokenload.TokenLoadScorerType, nil, handle)
		if err != nil {
			t.Fatal(err)
		}
		scorer := scorerPlugin.(fwksched.Scorer)

		pods := make([]*pod, s.pods)
		endpoints := make([]datalayer.Endpoint, s.pods)
		index := map[types.NamespacedName]int{}
		for i := range pods {
			pods[i] = &pod{gpu: newBlockLRU(s.gpuTokens / blockTokens), cpu: newBlockLRU(s.cpuTokens / blockTokens)}
			id := types.NamespacedName{Namespace: "ns", Name: "pod-" + strconv.Itoa(i)}
			index[id] = i
			endpoints[i] = datalayer.NewEndpoint(&datalayer.EndpointMetadata{ID: id}, datalayer.NewMetrics())
			if err := producer.Extract(ctx, datalayer.EndpointEvent{Endpoint: endpoints[i], Type: datalayer.EventAddOrUpdate}); err != nil {
				t.Fatal(err)
			}
		}
		rng := rand.New(rand.NewPCG(seed, 0))
		start := time.Now()
		for n := range trace {
			r := &trace[n]
			time.Sleep(time.Until(start.Add(time.Duration(float64(r.Timestamp) / s.speedup * float64(time.Millisecond)))))

			type view struct{ gpu, cached int }
			views := make([]view, s.pods)
			candidates := make([]fwksched.Endpoint, s.pods)
			total := (r.InputLength + blockTokens - 1) / blockTokens
			for i, ep := range endpoints {
				gpu, cpu, cached := pods[i].chains(r.HashIDs)
				views[i] = view{gpu, cached}
				attrs := ep.GetAttributes().Clone()
				match := int(float64(gpu) + cpuWeight*float64(cached-gpu))
				attrs.Put(attrprefix.PrefixCacheMatchInfoDataKey, attrprefix.NewPrefixCacheMatchInfo(match, total, blockTokens).
					WithCachedBlockCount(cached).WithConfirmedCachedBlockCount(cached).
					WithCachedBlocksByTier(map[string]int{kvcache.GPUTier: gpu, "cpu": cpu}))
				candidates[i] = fwksched.NewEndpoint(ep.GetMetadata(), ep.GetMetrics(), attrs)
			}
			req := &fwksched.InferenceRequest{RequestID: strconv.Itoa(n), Body: &fwkrequest.InferenceRequestBody{
				TokenizedRequest: &fwkrequest.TokenizedRequest{Prompts: []fwkrequest.PromptTokens{{TokenIDs: make([]uint32, r.InputLength)}}}}}
			if err := producer.Produce(ctx, req, candidates); err != nil {
				t.Fatal(err)
			}

			kept := candidates
			if s.threshold > 0 {
				kept = filter.Filter(ctx, req, candidates)
			}
			chosen, flipped := pick(ctx, t, rng, scorer, kept, factor, func(e fwksched.Endpoint) int64 {
				v := views[index[e.GetMetadata().ID]]
				return int64(v.cached-v.gpu) * blockTokens
			})
			if flipped {
				res.flips++
			}
			i := index[chosen.GetMetadata().ID]
			sched := &fwksched.SchedulingResult{PrimaryProfileName: "default", ProfileResults: map[string]*fwksched.ProfileRunResult{
				"default": {TargetEndpoints: []fwksched.Endpoint{chosen}},
			}}
			req.SchedulingResult = sched
			if err := producer.PreRequest(ctx, req, sched); err != nil {
				t.Fatal(err)
			}
			v := views[i]
			first := pods[i].serve(s, r, v.gpu, v.cached)
			res.ttft = append(res.ttft, time.Until(first))
			res.prompt += int64(r.InputLength)
			res.restored += int64(v.cached-v.gpu) * blockTokens
			res.recomputed += int64(max(0, r.InputLength-v.cached*blockTokens))
			go func() {
				time.Sleep(time.Until(first))
				producer.ResponseBody(ctx, req, &fwkrh.Response{StartOfStream: true}, nil)
				time.Sleep(time.Duration(r.OutputLength) * tpot)
				producer.ResponseBody(ctx, req, &fwkrh.Response{EndOfStream: true}, nil)
			}()
		}
		synctest.Wait()
		time.Sleep(24 * time.Hour)
	})
	slices.Sort(res.ttft)
	return res
}

// pick returns the endpoint with the best token-load score after a charge of factor for each token that the
// endpoint restores, and whether the score without the charge prefers another one. Ties are broken at random.
func pick(ctx context.Context, t *testing.T, rng *rand.Rand, scorer fwksched.Scorer, kept []fwksched.Endpoint, factor float64, restore func(fwksched.Endpoint) int64) (fwksched.Endpoint, bool) {
	t.Helper()
	const threshold = 4194304 // token-load-scorer's default queueThresholdTokens
	plain := scorer.Score(ctx, nil, kept)
	best := make([]fwksched.Endpoint, 0, len(kept))
	bestScore, bestPlain := math.Inf(-1), math.Inf(-1)
	for _, e := range kept {
		bestPlain = max(bestPlain, plain[e])
		score := plain[e] - factor*float64(restore(e))/threshold
		if factor == 0 && score != plain[e] {
			t.Fatal("factor 0 changes the score")
		}
		switch {
		case score > bestScore:
			best, bestScore = append(best[:0], e), score
		case score == bestScore:
			best = append(best, e)
		}
	}
	chosen := best[rng.IntN(len(best))]
	return chosen, plain[chosen] < bestPlain
}

func loadTrace(t *testing.T, path string) []traceRequest {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var trace []traceRequest
	lines := bufio.NewScanner(f)
	lines.Buffer(nil, 1<<20)
	for lines.Scan() {
		var r traceRequest
		if err := json.Unmarshal(lines.Bytes(), &r); err != nil {
			t.Fatal(err)
		}
		trace = append(trace, r)
	}
	if err := lines.Err(); err != nil {
		t.Fatal(err)
	}
	return trace
}

func quantile(d []time.Duration, q float64) time.Duration {
	return d[min(len(d)-1, int(q*float64(len(d))))]
}

func mean(d []time.Duration) time.Duration {
	var sum time.Duration
	for _, v := range d {
		sum += v
	}
	return sum / time.Duration(len(d))
}

// TestRestoreReplay prints one line for each restore cost and factor. RESTORE_TRACE names a trace in the
// format of the Mooncake FAST'25 traces.
func TestRestoreReplay(t *testing.T) {
	path := os.Getenv("RESTORE_TRACE")
	if path == "" {
		t.Skip("RESTORE_TRACE is not set")
	}
	trace := loadTrace(t, path)
	base := scenario{pods: 8, gpuTokens: 400_000, cpuTokens: 1_600_000, prefill: 100 * time.Microsecond, speedup: 2, threshold: 0.8}
	if v := os.Getenv("RESTORE_SCENARIO"); v != "" {
		if _, err := fmt.Sscanf(v, "%d,%d,%d,%g,%g", &base.pods, &base.gpuTokens, &base.cpuTokens, &base.speedup, &base.threshold); err != nil {
			t.Fatal(err)
		}
	}
	seeds := 5
	t.Logf("%d requests, %+v, %d seeds", len(trace), base, seeds)
	costs := []float64{0.02, 0.035, 0.07, 0.3}
	if v := os.Getenv("RESTORE_COSTS"); v != "" {
		fields := strings.Split(v, ",")
		costs = make([]float64, len(fields))
		for i, field := range fields {
			var err error
			if costs[i], err = strconv.ParseFloat(field, 64); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, cost := range costs {
		s := base
		s.restore = time.Duration(cost * float64(s.prefill))
		for _, factor := range []float64{0, cost, 0.25, 1} {
			runs := make([]*result, seeds)
			for seed := range runs {
				runs[seed] = replay(t, trace, s, factor, uint64(seed)) //nolint:gosec // G115: seed is a small index.
			}
			column := func(digits int, value func(*result) float64) string {
				v := make([]float64, len(runs))
				for i, r := range runs {
					v[i] = value(r)
				}
				return spread(v, digits)
			}
			ttft := func(q float64) string {
				return column(0, func(r *result) float64 { return ms(quantile(r.ttft, q)) })
			}
			t.Logf("cost %.3f factor %.3f | changed %s%% | restored %s%% recomputed %s%% | TTFT ms mean %s p50 %s p90 %s p99 %s", cost, factor,
				column(2, func(r *result) float64 { return 100 * float64(r.flips) / float64(len(trace)) }),
				column(2, func(r *result) float64 { return 100 * float64(r.restored) / float64(r.prompt) }),
				column(2, func(r *result) float64 { return 100 * float64(r.recomputed) / float64(r.prompt) }),
				column(0, func(r *result) float64 { return ms(mean(r.ttft)) }), ttft(0.5), ttft(0.9), ttft(0.99))
		}
	}
}

// spread formats the mean of v and its range.
func spread(v []float64, digits int) string {
	var sum float64
	for _, x := range v {
		sum += x
	}
	f := func(x float64) string { return strconv.FormatFloat(x, 'f', digits, 64) }
	return f(sum/float64(len(v))) + " (" + f(slices.Min(v)) + " to " + f(slices.Max(v)) + ")"
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

// TestPodChains covers the counts that the replay charges: a copy in CPU memory counts only past the GPU chain.
func TestPodChains(t *testing.T) {
	p := &pod{gpu: newBlockLRU(2), cpu: newBlockLRU(3)}
	p.gpu.touch([]uint64{1, 2, 3})
	p.cpu.touch([]uint64{1, 2, 3})
	for _, tt := range []struct {
		prompt           []uint64
		gpu, cpu, cached int
	}{
		{[]uint64{1, 2, 3, 4}, 2, 3, 3},
		{[]uint64{1, 2}, 2, 2, 2},
		{[]uint64{4, 1}, 0, 0, 0},
	} {
		if gpu, cpu, cached := p.chains(tt.prompt); gpu != tt.gpu || cpu != tt.cpu || cached != tt.cached {
			t.Errorf("chains(%v) = %d, %d, %d, want %d, %d, %d", tt.prompt, gpu, cpu, cached, tt.gpu, tt.cpu, tt.cached)
		}
	}
}
