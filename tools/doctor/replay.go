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
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/go-logr/logr"
	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/log"

	configapiv1 "github.com/llm-d/llm-d-router/apix/config/v1"
	"github.com/llm-d/llm-d-router/pkg/epp/config/loader"
	"github.com/llm-d/llm-d-router/pkg/epp/datalayer"
	"github.com/llm-d/llm-d-router/pkg/epp/engine"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	attrmetrics "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/metrics"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/flowcontrol/saturationdetector/utilization"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/dataproducer/tokenizer"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/scheduling/picker/maxscore"
	"github.com/llm-d/llm-d-router/pkg/epp/scheduling"
	"github.com/llm-d/llm-d-router/pkg/epp/scheduling/capture"
)

// replay runs the scheduling profiles of a config on the endpoint state of the
// captured decisions, and compares their scores with the live picks.
func replay(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("replay", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	config := fs.String("config", "", "EndpointPickerConfig whose scheduling profiles run")
	if err := fs.Parse(args); err != nil || fs.NArg() == 0 || *config == "" {
		return errors.Join(err, errors.New(usage))
	}
	records, err := readRecords(fs.Args())
	if err != nil {
		return err
	}
	// held is false for a key whose attributes the capture had to leave out.
	held := map[fwkplugin.DataKey]bool{}
	for _, field := range []fwkdl.ScalarField{fwkdl.ScalarFieldWaitingQueueSize, fwkdl.ScalarFieldRunningRequestsSize, fwkdl.ScalarFieldKVCacheUsagePercent} {
		held[attrmetrics.ScalarSampleDataKey(field)] = true
	}
	for _, r := range records {
		if r.State == nil || len(r.State.Endpoints) == 0 {
			return fmt.Errorf("decision %s has no endpoint state: start the capture with endpointState=true", r.RequestID)
		}
		for key := range r.State.Attributes {
			held[key] = true
		}
		for _, key := range r.State.Omitted {
			held[key] = false
		}
		if r.State.PromptTokens > 0 {
			held[tokenizer.TokenizedPromptDataKey] = true
		}
	}
	ctx := log.IntoContext(context.Background(), logr.Discard())
	profiles, notRun, err := buildProfiles(ctx, *config, held)
	if err != nil {
		return err
	}
	comparisons := map[string]*comparison{}
	for i := range records {
		r := &records[i]
		if profiles[r.Profile] == nil {
			notRun["profile "+r.Profile] = "the config does not have it"
			continue
		}
		if comparisons[r.Profile] == nil {
			comparisons[r.Profile] = &comparison{outcomes: map[string]int{topScore: 0}}
		}
		comparisons[r.Profile].add(ctx, profiles[r.Profile], r)
	}
	for _, name := range slices.Sorted(maps.Keys(comparisons)) {
		fmt.Fprintf(out, "profile %s: ", name)
		comparisons[name].write(out)
	}
	for _, name := range slices.Sorted(maps.Keys(notRun)) {
		fmt.Fprintf(out, "not run: %s: %s\n", name, notRun[name])
	}
	return nil
}

// buildProfiles builds the scheduling profiles of the config, and says which
// plugins it left out of them and why. Every profile gets the max-score picker,
// since the replay compares scores.
func buildProfiles(ctx context.Context, path string, held map[fwkplugin.DataKey]bool) (map[string]*scheduling.SchedulerProfile, map[string]string, error) {
	config, err := engine.LoadRawConfig(ctx, &engine.Config{ConfigFile: path})
	if err != nil {
		return nil, nil, err
	}
	specs := map[string]configapiv1.PluginSpec{}
	for _, spec := range config.RawConfig.Plugins {
		specs[spec.Name] = spec
	}
	// The loader adds the saturation detector to every profile.
	detector := utilization.UtilizationDetectorType
	if flowControl := config.RawConfig.FlowControl; flowControl != nil && flowControl.SaturationDetector != nil && flowControl.SaturationDetector.PluginRef != "" {
		detector = flowControl.SaturationDetector.PluginRef
	}
	if _, ok := specs[detector]; !ok {
		specs[detector] = configapiv1.PluginSpec{Name: detector, Type: detector}
	}
	handle := fwkplugin.NewEppHandle(ctx, nil, fwkplugin.WithMetricsRecorder(prometheus.NewRegistry()))
	profiles, notRun := map[string]*scheduling.SchedulerProfile{}, map[string]string{}
	for _, profile := range config.RawConfig.SchedulingProfiles {
		profiles[profile.Name] = scheduling.NewSchedulerProfile().WithName(profile.Name).WithPicker(maxscore.NewMaxScorePicker(1))
		if !slices.ContainsFunc(profile.Plugins, func(ref configapiv1.SchedulingPlugin) bool { return ref.PluginRef == detector }) {
			profile.Plugins = append(profile.Plugins, configapiv1.SchedulingPlugin{PluginRef: detector})
		}
		for _, ref := range profile.Plugins {
			spec := specs[ref.PluginRef]
			factory := fwkplugin.Registry[spec.Type]
			if factory == nil {
				return nil, nil, fmt.Errorf("profile %s: %q is not an in-tree plugin of the config", profile.Name, ref.PluginRef)
			}
			plugin, err := factory(spec.Name, fwkplugin.StrictDecoder(spec.Parameters), handle)
			if err != nil {
				notRun["plugin "+spec.Name] = err.Error()
				continue
			}
			if !implements[fwksched.Filter](plugin) && !implements[fwksched.Scorer](plugin) {
				continue
			}
			if why := cannotRun(plugin, held); why != "" {
				notRun["plugin "+spec.Name] = why
				continue
			}
			datalayer.RegisterScopeSpecs([]fwkplugin.Plugin{plugin})
			if scorer, ok := plugin.(fwksched.Scorer); ok {
				weight := loader.DefaultScorerWeight
				if ref.Weight != nil {
					weight = *ref.Weight
				}
				plugin = scheduling.NewWeightedScorer(scorer, weight)
			}
			if err := profiles[profile.Name].AddPlugins(plugin); err != nil {
				return nil, nil, err
			}
		}
	}
	return profiles, notRun, nil
}

func implements[T any](plugin fwkplugin.Plugin) bool {
	_, ok := plugin.(T)
	return ok
}

// cannotRun says why a capture can't feed the plugin, or returns "".
func cannotRun(plugin fwkplugin.Plugin, held map[fwkplugin.DataKey]bool) string {
	hooks := map[string]bool{
		"RequestHeader":  implements[fwkrh.RequestHeaderProcessor](plugin),
		"Screen":         implements[fwkrh.Screener](plugin),
		"Produce":        implements[fwkrh.DataProducer](plugin),
		"Admit":          implements[fwkrh.Admitter](plugin),
		"PreRequest":     implements[fwkrh.PreRequest](plugin),
		"Respond":        implements[fwkrh.Responder](plugin),
		"ResponseHeader": implements[fwkrh.ResponseHeaderProcessor](plugin),
		"ResponseBody":   implements[fwkrh.ResponseBodyProcessor](plugin),
	}
	maps.DeleteFunc(hooks, func(_ string, implemented bool) bool { return !implemented })
	if len(hooks) > 0 {
		return "it keeps state from " + strings.Join(slices.Sorted(maps.Keys(hooks)), ", ")
	}
	var missing []string
	if consumer, ok := plugin.(fwkplugin.ConsumerPlugin); ok {
		keys := consumer.Consumes()
		for key := range keys.Required {
			if !held[key] {
				missing = append(missing, key.String())
			}
		}
		for key := range keys.Optional {
			if has, seen := held[key]; seen && !has {
				missing = append(missing, key.String())
			}
		}
	}
	if len(missing) == 0 {
		return ""
	}
	slices.Sort(missing)
	return "the capture does not hold " + strings.Join(missing, ", ")
}

const topScore = "live pick has the top score"

// comparison sums up the decisions of one profile.
type comparison struct {
	outcomes map[string]int
	// margins are how much the live picks that scored lower are below the top.
	margins, micros []float64
}

func (c *comparison) add(ctx context.Context, profile *scheduling.SchedulerProfile, r *capture.Record) {
	request, endpoints := r.State.Restore(time.Now())
	request.RequestID = r.RequestID
	start := time.Now()
	result, err := profile.Run(ctx, request, endpoints)
	c.micros = append(c.micros, float64(time.Since(start))/float64(time.Microsecond))
	if r.Endpoint == "" {
		c.outcomes["live run left no endpoint"]++
		return
	}
	filters, _ := fwksched.ReadRequestAttribute[[]fwksched.FilterResult](request, fwksched.FilterResultsKey(r.Profile))
	if err != nil {
		c.outcomes["no endpoint is left after "+filters[len(filters)-1].Name]++
		return
	}
	for _, filter := range filters {
		if slices.ContainsFunc(filter.Removed, func(id fwkdl.ID) bool { return id.String() == r.Endpoint }) {
			c.outcomes["live pick is removed by "+filter.Name]++
			return
		}
	}
	top, live := math.Inf(-1), math.Inf(-1)
	for _, candidate := range result.ScoredCandidates {
		top = max(top, candidate.Score)
		if candidate.GetMetadata().ID.String() == r.Endpoint {
			live = candidate.Score
		}
	}
	if live == top {
		c.outcomes[topScore]++
		return
	}
	c.outcomes["live pick scores lower"]++
	c.margins = append(c.margins, top-live)
}

func (c *comparison) write(out io.Writer) {
	fmt.Fprintf(out, "%d decisions, %s µs each\n", len(c.micros), quantiles("%.0f", c.micros))
	for _, outcome := range slices.Sorted(maps.Keys(c.outcomes)) {
		fmt.Fprintf(out, "  %-48s%7d %5.1f%%\n", outcome, c.outcomes[outcome], 100*float64(c.outcomes[outcome])/float64(len(c.micros)))
	}
	if len(c.margins) > 0 {
		fmt.Fprintf(out, "  lower by %s\n", quantiles("%.3f", c.margins))
	}
}

func quantiles(format string, values []float64) string {
	slices.Sort(values)
	at := func(q float64) float64 { return values[int(q*float64(len(values)-1))] }
	return fmt.Sprintf("p50 "+format+", p99 "+format, at(0.5), at(0.99))
}
