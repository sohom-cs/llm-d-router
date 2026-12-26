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
	"crypto/rand"
	"crypto/tls"
	"fmt"
	"net"
	"runtime"
	"testing"
	"time"

	configPb "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	extProcPb "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	"github.com/go-logr/logr"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/protobuf/proto"

	"github.com/llm-d/llm-d-router/pkg/common/grpc/grpcframe"
	"github.com/llm-d/llm-d-router/pkg/common/grpc/vllm/gen/vllmpb"
	"github.com/llm-d/llm-d-router/pkg/epp/controller"
	"github.com/llm-d/llm-d-router/pkg/epp/engine"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/parsers/vllminference"
	"github.com/llm-d/llm-d-router/pkg/epp/requestcontrol/parsing"
	eppserver "github.com/llm-d/llm-d-router/pkg/epp/server"
)

// grpcMediaRequest returns the frame of a vllm.Inference request with 1,000 prompt tokens and one image of
// imageBytes raw bytes, as a Coordinator step sends it to a vLLM worker.
func grpcMediaRequest(b *testing.B, imageBytes int) []byte {
	b.Helper()
	image := make([]byte, imageBytes)
	if _, err := rand.Read(image); err != nil {
		b.Fatal(err)
	}
	payload, err := proto.Marshal(&vllmpb.GenerateRequest{
		RequestId: "bench",
		Model:     benchModelName,
		Prompt:    &vllmpb.GenerateRequest_TokenIds{TokenIds: &vllmpb.TokenIds{Ids: make([]uint32, 1000)}},
		Media: []*vllmpb.MediaItem{{
			Modality: vllmpb.Modality_MODALITY_IMAGE,
			Uuid:     "bench-image",
			Source:   &vllmpb.MediaItem_RawBytes{RawBytes: image},
		}},
	})
	if err != nil {
		b.Fatal(err)
	}
	frame, err := grpcframe.FramePayload(payload)
	if err != nil {
		b.Fatal(err)
	}
	return frame
}

// startGRPCExtProc serves an EPP with vllminference-parser and dials it like the ext_proc cluster of the
// standalone chart's Envoy.
func startGRPCExtProc(b *testing.B) extProcPb.ExternalProcessorClient {
	b.Helper()
	cfg := engine.DefaultConfig()
	cfg.MaxRequestBodySize = benchMaxBodyBytes
	cfg.RequestBodyMemoryLimit = benchMemoryLimit
	eng := engine.NewWithDependencies(engine.Dependencies{
		Director:       &benchDirector{pod: &fwkdl.EndpointMetadata{Address: "127.0.0.1", Port: "8000"}},
		ParserRegistry: parsing.NewParserRegistry([]fwkrh.Parser{vllminference.NewVllmInferenceParser()}, logr.Discard()),
		Config:         cfg,
	})
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	opts := eppserver.NewOptions()
	opts.RequestBodyTimeout = benchBodyTimeout
	runner := eppserver.NewExtProcServerRunner(opts, controller.NewDefaultControllerConfig(), eng)
	runner.GrpcListener = lis
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = runner.AsRunnable(logr.Discard()).Start(ctx)
	}()
	conn, err := grpc.NewClient(lis.Addr().String(),
		grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
			InsecureSkipVerify: true, //nolint:gosec // G402: loopback test server with a self-signed certificate.
			MinVersion:         tls.VersionTLS12,
		})),
		grpc.WithInitialWindowSize(envoyExtProcStreamWindow),
		grpc.WithInitialConnWindowSize(envoyExtProcConnWindow),
	)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		_ = conn.Close()
		cancel()
		<-done
	})
	return extProcPb.NewExternalProcessorClient(conn)
}

// exchangeRequest sends the request through ext_proc and returns the time until the EPP has returned its last
// byte. held runs while the stream waits for the worker's response.
func exchangeRequest(b *testing.B, client extProcPb.ExternalProcessorClient, frame []byte, held func()) time.Duration {
	b.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), benchRequestTimeout)
	defer cancel()
	start := time.Now()
	stream, err := client.Process(ctx)
	if err != nil {
		b.Fatal(err)
	}
	header := func(k, v string) *configPb.HeaderValue { return &configPb.HeaderValue{Key: k, RawValue: []byte(v)} }
	send := func(req *extProcPb.ProcessingRequest) {
		if err := stream.Send(req); err != nil {
			b.Fatal(err)
		}
	}
	send(&extProcPb.ProcessingRequest{Request: &extProcPb.ProcessingRequest_RequestHeaders{RequestHeaders: &extProcPb.HttpHeaders{
		Headers: &configPb.HeaderMap{Headers: []*configPb.HeaderValue{
			header(":method", "POST"), header(":path", vllmpb.Inference_GenerateStream_FullMethodName),
			header("content-type", "application/grpc"), header("te", "trailers"),
		}},
	}}})
	for sent := 0; sent < len(frame); sent += envoyBodyChunkBytes {
		end := min(sent+envoyBodyChunkBytes, len(frame))
		send(&extProcPb.ProcessingRequest{Request: &extProcPb.ProcessingRequest_RequestBody{
			RequestBody: &extProcPb.HttpBody{Body: frame[sent:end], EndOfStream: end == len(frame)},
		}})
	}
	for returned := false; !returned; {
		resp, err := stream.Recv()
		if err != nil {
			b.Fatal(err)
		}
		if resp.GetImmediateResponse() != nil {
			b.Fatalf("immediate response: %v", resp.GetImmediateResponse())
		}
		returned = resp.GetRequestBody().GetResponse().GetBodyMutation().GetStreamedResponse().GetEndOfStream()
	}
	elapsed := time.Since(start)
	if held != nil {
		held()
	}
	send(&extProcPb.ProcessingRequest{Request: &extProcPb.ProcessingRequest_ResponseHeaders{ResponseHeaders: &extProcPb.HttpHeaders{
		Headers:     &configPb.HeaderMap{Headers: []*configPb.HeaderValue{header(":status", "200")}},
		EndOfStream: true,
	}}})
	if _, err := stream.Recv(); err != nil {
		b.Fatal(err)
	}
	_ = stream.CloseSend()
	for {
		if _, err := stream.Recv(); err != nil {
			return elapsed
		}
	}
}

// BenchmarkGRPCMediaExchange measures what the ext_proc exchange costs a vllm.Inference call with one raw image.
// The request without image bytes is what a call costs whose body Envoy does not send to the EPP.
func BenchmarkGRPCMediaExchange(b *testing.B) {
	for _, mib := range []int{0, 1, 16, 64} {
		if testing.Short() && mib > 1 {
			break
		}
		b.Run(fmt.Sprintf("image=%dMiB", mib), func(b *testing.B) {
			frame := grpcMediaRequest(b, mib<<20)
			client := startGRPCExtProc(b)
			exchangeRequest(b, client, frame, nil)

			var total time.Duration
			b.ReportAllocs()
			cpuStart, cpuOK := processCPUTime()
			for b.Loop() {
				total += exchangeRequest(b, client, frame, nil)
			}
			cpuEnd, _ := processCPUTime()
			b.ReportMetric(float64(total.Microseconds())/1000/float64(b.N), "exchange-ms/op")
			if cpuOK {
				b.ReportMetric(float64((cpuEnd-cpuStart).Microseconds())/1000/float64(b.N), "cpu-ms/op")
			}

			var base, live runtime.MemStats
			runtime.GC()
			runtime.GC()
			runtime.ReadMemStats(&base)
			exchangeRequest(b, client, frame, func() {
				runtime.GC()
				runtime.GC()
				runtime.ReadMemStats(&live)
			})
			b.ReportMetric(float64(int64(live.HeapAlloc)-int64(base.HeapAlloc))/(1<<20), "held-MiB")
			runtime.KeepAlive(frame)
		})
	}
}
