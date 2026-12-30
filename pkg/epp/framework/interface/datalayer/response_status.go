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

package datalayer

import (
	"time"

	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
)

const responseStatusDataType = "response-status"

// ResponseStatus records the current run of failed responses of one endpoint, as
// PollStatus does for polls. It holds what the endpoint returned, and leaves to
// its readers when a run is long enough to act on. An endpoint without a failed
// response since its last working one carries no ResponseStatus.
type ResponseStatus struct {
	// ConsecutiveFailures counts the failed responses since the endpoint last
	// returned a response that is no failure.
	ConsecutiveFailures int
	// FailingSince is when the first failed response of the run arrived.
	FailingSince time.Time
}

// Clone implements Cloneable.
func (s *ResponseStatus) Clone() Cloneable {
	if s == nil {
		return nil
	}
	clone := *s
	return &clone
}

// ResponseStatusDataKey returns the attribute key of the ResponseStatus that the
// producer with the given plugin name records.
func ResponseStatusDataKey(producerName string) fwkplugin.DataKey {
	return fwkplugin.NewDataKey(responseStatusDataType, producerName)
}
