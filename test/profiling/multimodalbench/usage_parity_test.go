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

package multimodalbench

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
	"sigs.k8s.io/controller-runtime/pkg/log"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/llm-d/llm-d-router/pkg/coordinator/config"
	"github.com/llm-d/llm-d-router/pkg/coordinator/connectors/kv"
	"github.com/llm-d/llm-d-router/pkg/coordinator/gateway"
	"github.com/llm-d/llm-d-router/pkg/coordinator/pipeline/builder"
	"github.com/llm-d/llm-d-router/pkg/coordinator/server"
	"github.com/llm-d/llm-d-router/pkg/epp/engine"
	fwkrequest "github.com/llm-d/llm-d-router/pkg/epp/framework/common/request"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/parsers/anthropic"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/parsers/openai"
	"github.com/llm-d/llm-d-router/pkg/epp/metrics"
	"github.com/llm-d/llm-d-router/pkg/epp/proxy"
	"github.com/llm-d/llm-d-router/pkg/epp/requestcontrol"
	"github.com/llm-d/llm-d-router/pkg/epp/requestcontrol/parsing"
)

// TestUsageParity sends random SSE streams through ext_proc and through the linked proxy, and compares every
// llm_d_epp_* series that the EPP records for the request. The Coordinator reads usage from the stream in both
// modes under test: the prompt token parity check of a streaming client, and force_stream.
//
// The test runs when PARITY_STREAMS names the number of streams per mode. PARITY_FROM is the first seed. One run
// takes at most 240 streams, because the EPP keeps at most 1,000 model names apart.
//
// Not compared: streaming_itl, whose samples depend on how the bytes are cut into chunks.
func TestUsageParity(t *testing.T) {
	streams, _ := strconv.Atoi(os.Getenv("PARITY_STREAMS"))
	if streams == 0 {
		t.Skip("PARITY_STREAMS is not set")
	}
	from, _ := strconv.Atoi(os.Getenv("PARITY_FROM"))
	metrics.Register()
	log.SetLogger(logr.Discard())

	for name, forceStream := range map[string]bool{"streaming_client": false, "force_stream": true} {
		t.Run(name, func(t *testing.T) {
			topologies := map[topologyKind]*parityHarness{
				topologyExtProc: startParityHarness(t, topologyExtProc, forceStream),
				topologyLinked:  startParityHarness(t, topologyLinked, forceStream),
			}
			differ := 0
			for seed := from; seed < from+streams; seed++ {
				var stream *sseStream
				series := map[topologyKind]map[string]float64{}
				for topo, h := range topologies {
					stream = randomStream(rand.New(rand.NewPCG(uint64(seed), 0)))
					// Names of the same length, because request_size_bytes counts them.
					series[topo] = h.send(t, fmt.Sprintf("%s-%d-%c", name, seed, topo[0]), stream, !forceStream)
				}
				if diff := diffSeries(series[topologyExtProc], series[topologyLinked]); len(diff) > 0 {
					differ++
					t.Errorf("seed %d: %s\n  %s", seed, stream, strings.Join(diff, "\n  "))
				}
			}
			t.Logf("%d of %d streams differ", differ, streams)
		})
	}
}

// parityHarness is one topology with a worker that answers each model name with the stream stored under it.
type parityHarness struct {
	url     string
	streams sync.Map
}

func (h *parityHarness) send(t *testing.T, model string, stream *sseStream, streaming bool) map[string]float64 {
	t.Helper()
	h.streams.Store(model, stream)
	defer h.streams.Delete(model)
	resp, err := http.Post(h.url+stream.path, "application/json", strings.NewReader(stream.request(model, streaming)))
	require.NoError(t, err)
	_, _ = io.Copy(io.Discard, resp.Body)
	require.NoError(t, resp.Body.Close())

	// The outcome is the last series that the session records, after the client has its reply. force_stream may
	// need two calls.
	require.Eventually(t, func() bool {
		var calls, outcomes float64
		for name, value := range seriesOf(t, model) {
			switch {
			case strings.HasPrefix(name, "request_total"):
				calls += value
			case strings.HasPrefix(name, "request_outcome_total"):
				outcomes += value
			}
		}
		return calls > 0 && calls == outcomes
	}, 5*time.Second, 2*time.Millisecond)
	return seriesOf(t, model)
}

// parityDirector schedules to one pod and labels the request with the model name of its body.
type parityDirector struct{ benchDirector }

func (d *parityDirector) HandleRequest(ctx context.Context, reqCtx *requestcontrol.RequestContext, body *fwkrequest.InferenceRequestBody) (*requestcontrol.RequestContext, error) {
	reqCtx, err := d.benchDirector.HandleRequest(ctx, reqCtx, body)
	if payload, ok := body.Payload.(fwkrequest.PayloadMap); ok {
		if model, ok := payload["model"].(string); ok {
			reqCtx.IncomingModelName, reqCtx.TargetModelName = model, model
		}
	}
	return reqCtx, err
}

func startParityHarness(t *testing.T, topo topologyKind, forceStream bool) *parityHarness {
	t.Helper()
	h := &parityHarness{}
	worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct{ Model string }
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		stream, ok := h.streams.Load(body.Model)
		if !ok {
			http.Error(w, "unknown model", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		for _, chunk := range stream.(*sseStream).writes {
			_, _ = io.WriteString(w, chunk)
			w.(http.Flusher).Flush()
			time.Sleep(200 * time.Microsecond)
		}
	}))
	t.Cleanup(worker.Close)
	host, port, err := net.SplitHostPort(worker.Listener.Addr().String())
	require.NoError(t, err)

	render := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		reply := `{"token_ids":[1,2,3,4,5,6,7,8]}`
		if strings.HasSuffix(r.URL.Path, "/v1/completions/render") {
			reply = "[" + reply + "]"
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, reply)
	}))
	t.Cleanup(render.Close)

	podTransport := &http.Transport{MaxIdleConnsPerHost: 4}
	t.Cleanup(podTransport.CloseIdleConnections)
	eng := engine.NewWithDependencies(engine.Dependencies{
		Director:       &parityDirector{benchDirector{pod: &fwkdl.EndpointMetadata{Address: host, Port: port}}},
		ParserRegistry: parsing.NewParserRegistry([]fwkrh.Parser{openai.NewOpenAIParser(), anthropic.NewAnthropicParser()}, logr.Discard()),
		SpanKind:       trace.SpanKindServer,
		Config:         engine.DefaultConfig(),
	})
	var gwClient *gateway.Client
	if topo == topologyExtProc {
		gw := startExtProcGateway(t, eng, podTransport)
		gwClient = gateway.New(config.GatewayConfig{Address: gw.httpServer.URL, Timeout: benchRequestTimeout, MaxIdleConnsPerHost: 4, IdleConnTimeout: time.Minute})
	} else {
		// The engine shares the Coordinator's scan only with a trusted caller, as in cmd/router.
		const trustToken = "in-process"
		rt := proxy.NewRoundTripper(eng, proxy.Config{PodTransport: podTransport, BackendScheme: "http", HeaderTimeout: benchRequestTimeout, TrustToken: trustToken})
		gwClient = gateway.NewWithRoundTripper(rt, "http://in-process", gateway.WithInProcessTrustToken(trustToken))
	}

	cfg := &config.Config{
		Server: config.ServerConfig{MaxRequestBodySize: 1},
		Pipeline: config.PipelineConfig{
			KVConnector: kv.None,
			ForceStream: forceStream,
			Steps:       []config.StepConfig{{Type: "render", Params: map[string]any{"address": render.URL}}, {Type: "decode"}},
		},
	}
	pipeline, err := builder.Build(cfg, gwClient)
	require.NoError(t, err)
	srv, err := server.New(cfg.Server, pipeline, gwClient)
	require.NoError(t, err)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = srv.Serve(ctx, listener)
	}()
	t.Cleanup(func() {
		cancel()
		_ = srv.Shutdown(context.Background())
		<-served
	})
	h.url = "http://" + listener.Addr().String()
	return h
}

// sseStream is what the worker sends for one request.
type sseStream struct {
	api    string
	path   string
	about  string
	writes []string
}

func (s *sseStream) String() string { return s.api + ", " + s.about }

func (s *sseStream) request(model string, streaming bool) string {
	prompt := `"messages":[{"role":"user","content":"hi"}]`
	switch s.api {
	case "completions":
		prompt = `"prompt":"hi"`
	case "responses":
		prompt = `"input":"hi"`
	case "messages":
		prompt += `,"max_tokens":16`
	}
	return fmt.Sprintf(`{"model":%q,"stream":%t,%s}`, model, streaming, prompt)
}

// randomStream picks an API, what its usage looks like, whether an error event breaks in, the size of one frame, and
// how the frames are cut into writes.
func randomStream(r *rand.Rand) *sseStream {
	api := pick(r, "chat", "completions", "responses", "messages")
	u := usageFrames{
		prompt: pick(r, 8, 8, 8, 8, 11), // 8 is what render counted
		cached: pick(r, -1, 0, 4, 8),    // -1 leaves the cached tokens out
		tokens: 1 + r.IntN(5),
		when:   pick(r, "at_the_end", "at_the_end", "in_every_chunk", "null_until_the_end", "never"),
	}
	size := pick(r, 3, 3, 3, 3, 3, 3, 100<<10, 1<<20, 4<<20+100, 9<<20)
	texts := slices.Repeat([]string{"tok"}, u.tokens)
	texts[u.tokens-1] = strings.Repeat("x", size)

	var frames []string
	var errorFrame string
	s := &sseStream{api: api}
	switch api {
	case "chat":
		s.path = "/v1/chat/completions"
		frames = u.openAI("chat.completion.chunk", texts, func(text string) string { return `"delta":{"content":"` + text + `"}` })
		errorFrame = openAIError(r)
	case "completions":
		s.path = "/v1/completions"
		frames = u.openAI("text_completion", texts, func(text string) string { return `"text":"` + text + `"` })
		errorFrame = openAIError(r)
	case "responses":
		s.path = "/v1/responses"
		frames = u.responses(texts, pick(r, "completed", "completed", "incomplete", "failed"))
		errorFrame = event("error", `{"type":"error","sequence_number":2,"code":"server_error","message":"broken","param":null}`)
	case "messages":
		s.path = "/v1/messages"
		frames = u.messages(texts)
		errorFrame = event("error", `{"type":"error","error":{"type":"`+pick(r, "api_error", "overloaded_error", "rate_limit_error")+`","message":"broken"}}`)
	}

	shape := pick(r, "whole", "whole", "whole", "error_then_rest", "error_then_end")
	if shape != "whole" {
		at := 1 + r.IntN(len(frames)-1)
		rest := frames[at:]
		if shape == "error_then_end" {
			rest = nil
		}
		frames = slices.Concat(frames[:at], []string{errorFrame}, rest)
	}
	newline := pick(r, "lf", "lf", "lf", "crlf")
	body := strings.Join(frames, "")
	if newline == "crlf" {
		body = strings.ReplaceAll(body, "\n", "\r\n")
	}
	end := pick(r, "blank_line", "blank_line", "blank_line", "no_newline")
	if end == "no_newline" {
		body = strings.TrimRight(body, "\r\n")
	}
	cut := pick(r, "one_write", "random_cuts")
	for cut == "random_cuts" && len(body) > 0 {
		n := min(len(body), 1+r.IntN(max(len(body)/4, 40)))
		s.writes = append(s.writes, body[:n])
		body = body[n:]
	}
	if cut == "one_write" {
		s.writes = []string{body}
	}
	s.about = fmt.Sprintf("usage %s (prompt %d, cached %d, output %d), %s, frame of %d bytes, %s, %s, %s",
		u.when, u.prompt, u.cached, u.tokens, shape, size, newline, end, cut)
	return s
}

func pick[T any](r *rand.Rand, of ...T) T { return of[r.IntN(len(of))] }

func event(name, data string) string { return "event: " + name + "\ndata: " + data + "\n\n" }

func openAIError(r *rand.Rand) string {
	return fmt.Sprintf("data: {\"error\":{\"message\":\"broken\",\"type\":\"InternalServerError\",\"param\":null,\"code\":%d}}\n\n", pick(r, 400, 429, 500, 503))
}

type usageFrames struct {
	prompt, cached, tokens int
	when                   string
}

func (u usageFrames) openAI(object string, texts []string, choice func(string) string) []string {
	usage := func(tokens int) string {
		details := ""
		if u.cached >= 0 {
			details = fmt.Sprintf(`,"prompt_tokens_details":{"cached_tokens":%d}`, u.cached)
		}
		return fmt.Sprintf(`{"prompt_tokens":%d,"completion_tokens":%d,"total_tokens":%d%s}`, u.prompt, tokens, u.prompt+tokens, details)
	}
	frame := func(choices, suffix string) string {
		return `data: {"id":"c","object":"` + object + `","created":1,"model":"m","choices":[` + choices + `]` + suffix + "}\n\n"
	}
	var frames []string
	for i, text := range texts {
		suffix := ""
		switch u.when {
		case "in_every_chunk":
			suffix = `,"usage":` + usage(i+1)
		case "null_until_the_end":
			suffix = `,"usage":null`
		}
		frames = append(frames, frame(`{"index":0,`+choice(text)+`,"finish_reason":null}`, suffix))
	}
	frames = append(frames, frame(`{"index":0,`+choice("")+`,"finish_reason":"stop"}`, ""))
	if u.when == "at_the_end" || u.when == "null_until_the_end" {
		frames = append(frames, frame("", `,"usage":`+usage(len(texts))))
	}
	return append(frames, "data: [DONE]\n\n")
}

func (u usageFrames) responses(texts []string, status string) []string {
	frames := []string{
		event("response.created", `{"type":"response.created","sequence_number":0,"response":{"id":"r","object":"response","created_at":1,"status":"in_progress","model":"m","output":[]}}`),
		event("response.output_item.added", `{"type":"response.output_item.added","sequence_number":1,"output_index":0,"item":{"id":"i","type":"message","role":"assistant","status":"in_progress","content":[]}}`),
	}
	for i, text := range texts {
		frames = append(frames, event("response.output_text.delta", fmt.Sprintf(`{"type":"response.output_text.delta","sequence_number":%d,"item_id":"i","output_index":0,"content_index":0,"delta":"%s"}`, i+2, text)))
	}
	suffix := ""
	if status == "failed" {
		suffix = `,"error":{"code":"server_error","message":"broken"}`
	}
	if u.when != "never" {
		details := ""
		if u.cached >= 0 {
			details = fmt.Sprintf(`,"input_tokens_details":{"cached_tokens":%d}`, u.cached)
		}
		suffix += fmt.Sprintf(`,"usage":{"input_tokens":%d%s,"output_tokens":%d,"total_tokens":%d}`, u.prompt, details, len(texts), u.prompt+len(texts))
	}
	return append(frames, event("response."+status, `{"type":"response.`+status+`","sequence_number":99,"response":{"id":"r","object":"response","created_at":1,"status":"`+status+`","model":"m","output":[{"id":"i","type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":"tok","annotations":[]}]}]`+suffix+`}}`))
}

func (u usageFrames) messages(texts []string) []string {
	input := fmt.Sprintf(`"input_tokens":%d`, u.prompt)
	if u.cached >= 0 {
		input = fmt.Sprintf(`"input_tokens":%d,"cache_read_input_tokens":%d`, u.prompt-u.cached, u.cached)
	}
	frames := []string{
		event("message_start", `{"type":"message_start","message":{"id":"m","type":"message","role":"assistant","content":[],"model":"m","stop_reason":null,"stop_sequence":null,"usage":{`+input+`,"output_tokens":0}}}`),
		event("content_block_start", `{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`),
	}
	for _, text := range texts {
		frames = append(frames, event("content_block_delta", `{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"`+text+`"}}`))
	}
	usage := ""
	if u.when != "never" {
		usage = fmt.Sprintf(`,"usage":{"output_tokens":%d}`, len(texts))
	}
	return append(frames,
		event("content_block_stop", `{"type":"content_block_stop","index":0}`),
		event("message_delta", `{"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null}`+usage+`}`),
		event("message_stop", `{"type":"message_stop"}`))
}

// seriesOf returns the llm_d_epp_* series with the given model name: the value of a counter, the sample count of a
// histogram, and the sum of one that does not measure time.
func seriesOf(t *testing.T, model string) map[string]float64 {
	t.Helper()
	families, err := ctrlmetrics.Registry.Gather()
	require.NoError(t, err)
	series := map[string]float64{}
	for _, family := range families {
		name, ok := strings.CutPrefix(family.GetName(), "llm_d_epp_")
		if !ok || strings.Contains(name, "streaming_itl") {
			continue
		}
		for _, metric := range family.GetMetric() {
			var labels []string
			found := false
			for _, label := range metric.GetLabel() {
				if label.GetValue() == model {
					found = true
				} else {
					labels = append(labels, label.GetName()+"="+label.GetValue())
				}
			}
			if !found {
				continue
			}
			key := name + "{" + strings.Join(labels, ",") + "}"
			switch {
			case metric.GetCounter() != nil:
				series[key] = metric.GetCounter().GetValue()
			case metric.GetHistogram() != nil:
				series[key+" count"] = float64(metric.GetHistogram().GetSampleCount())
				if !strings.HasSuffix(name, "_seconds") {
					series[key+" sum"] = metric.GetHistogram().GetSampleSum()
				}
			}
		}
	}
	return series
}

func diffSeries(extProc, linked map[string]float64) []string {
	keys := maps.Clone(extProc)
	maps.Copy(keys, linked)
	var diff []string
	for _, key := range slices.Sorted(maps.Keys(keys)) {
		if extProc[key] != linked[key] {
			diff = append(diff, fmt.Sprintf("%s: ext_proc %v, linked %v", key, extProc[key], linked[key]))
		}
	}
	return diff
}
