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

package openai

import (
	"context"
	"encoding/json"
	"testing"

	fwkrequest "github.com/llm-d/llm-d-router/pkg/epp/framework/common/request"
	parserutil "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/parsers/util"
	"github.com/llm-d/llm-d-router/test/utils/openaibench"
)

// BenchmarkChatEnvelopeRead compares, for question 3 of #6175, the single-pass
// chat parser with a parser that validates only the routing envelope and decodes
// messages at the first read, once with encoding/json and once with the chat
// scanner on the sliced messages.
func BenchmarkChatEnvelopeRead(b *testing.B) {
	const shortPrompt = 1024 * openaibench.BytesPerToken
	workloads := []struct {
		name string
		body []byte
	}{
		{"Text-8K", openaibench.ChatBody(b, openaibench.Conversation(8*1024, 1), nil)},
		{"Text-32K-32turns", openaibench.ChatBody(b, openaibench.Conversation(32*1024, 32), nil)},
		{"Text-128K-64turns", openaibench.ChatBody(b, openaibench.Conversation(128*1024, 64), nil)},
		{"Agentic-32K-20tools", openaibench.AgenticChat32K(b, nil)},
		{"Image-256KiB", openaibench.ChatBody(b, []any{benchMultimodalMessage(openaibench.Text(shortPrompt), benchImageData(256*1024))}, nil)},
		{"Image-1MiBx4-8K", openaibench.ChatBody(b, []any{benchMultimodalMessage(openaibench.Text(8*1024*openaibench.BytesPerToken),
			benchImageData(1024*1024), benchImageData(1024*1024), benchImageData(1024*1024), benchImageData(1024*1024))}, nil)},
	}
	parser := NewOpenAIParser()
	headers := map[string]string{":path": "/v1/chat/completions"}
	ctx := context.Background()
	envelope := func(body []byte) json.RawMessage {
		payload, ok := parserutil.UnmarshalStrictEnvelope(body)
		if !ok {
			b.Fatal("not strict")
		}
		// The typed fields besides messages, bound from the sliced envelope.
		var chat fwkrequest.ChatCompletionsRequest
		if raw, ok := payload["tools"].(json.RawMessage); ok {
			if err := fwkrequest.UnmarshalExactCase(raw, &chat.Tools); err != nil {
				b.Fatal(err)
			}
		}
		chat.CacheSalt, _ = payload["cache_salt"].(string)
		benchmarkChatBody = &fwkrequest.InferenceRequestBody{ChatCompletions: &chat, Payload: fwkrequest.PayloadMap(payload)}
		return payload["messages"].(json.RawMessage)
	}
	stages := []struct {
		name string
		run  func(body []byte)
	}{
		{"main/parse", func(body []byte) {
			result, err := parser.ParseRequest(ctx, body, headers)
			if err != nil {
				b.Fatal(err)
			}
			benchmarkChatParseResult = result
		}},
		{"main/parse+read", func(body []byte) {
			result, err := parser.ParseRequest(ctx, body, headers)
			if err != nil {
				b.Fatal(err)
			}
			benchmarkChatMessages = result.Body.ChatCompletions.Messages()
		}},
		{"envelope/parse", func(body []byte) { _ = envelope(body) }},
		// The shape check of main, but as a second pass over the sliced messages.
		{"envelope/parse+check-slice", func(body []byte) {
			s := chatScanner{data: envelope(body)}
			if !s.scanMessages() {
				b.Fatal("scan")
			}
			benchmarkChatMessages = s.messages
		}},
		{"envelope/parse+read-json", func(body []byte) {
			var messages []fwkrequest.Message
			if err := fwkrequest.UnmarshalExactCase(envelope(body), &messages); err != nil {
				b.Fatal(err)
			}
			benchmarkChatMessages = messages
		}},
		{"envelope/parse+read-scan", func(body []byte) {
			raw := envelope(body)
			s := chatScanner{data: raw}
			if !s.scanMessages() {
				b.Fatal("scan")
			}
			finishTexts(s.messages, raw, s.texts.inline[:s.texts.n])
			finishTexts(s.messages, raw, s.texts.more)
			benchmarkChatMessages = s.messages
		}},
	}
	for _, wl := range workloads {
		for _, stage := range stages {
			b.Run(wl.name+"/"+stage.name, func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					stage.run(wl.body)
				}
			})
		}
	}
}
