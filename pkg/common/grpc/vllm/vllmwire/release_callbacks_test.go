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

package vllmwire

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestReleaseCallbacks reads the token requests that the frontend sidecar of a
// vLLM release sent for hack/engine-capture/loopback/corpus.json. Each request
// has to scan and to carry the tokens that the reference rendered for the same
// input. capture.json names the differences that are known.
func TestReleaseCallbacks(t *testing.T) {
	dirs, err := filepath.Glob(filepath.Join("testdata", "releases", "vllm", "*"))
	require.NoError(t, err)
	require.NotEmpty(t, dirs)
	for _, dir := range dirs {
		t.Run(filepath.Base(dir), func(t *testing.T) {
			raw, err := os.ReadFile(filepath.Join(dir, "capture.json"))
			require.NoError(t, err)
			var capture struct {
				KnownDifferences map[string]string `json:"known_differences"`
			}
			require.NoError(t, json.Unmarshal(raw, &capture))
			raw, err = os.ReadFile(filepath.Join(dir, "callbacks.ndjson"))
			require.NoError(t, err)

			for lines := json.NewDecoder(bytes.NewReader(raw)); ; {
				var callback struct {
					Name      string   `json:"name"`
					Request   []byte   `json:"request"`
					Reference []uint32 `json:"reference_token_ids"`
				}
				err := lines.Decode(&callback)
				if errors.Is(err, io.EOF) {
					break
				}
				require.NoError(t, err)
				t.Run(callback.Name, func(t *testing.T) {
					req, err := ScanGenerateRequest(callback.Request)
					require.NoError(t, err)
					require.Equal(t, callback.Name, req.RequestID())
					tokens, err := req.TokenIDs()
					require.NoError(t, err)
					if reason, known := capture.KnownDifferences[callback.Name]; known {
						require.NotEqual(t, callback.Reference, tokens, "no longer different, remove it from capture.json: %s", reason)
						return
					}
					require.Equal(t, callback.Reference, tokens)
				})
			}
		})
	}
}
