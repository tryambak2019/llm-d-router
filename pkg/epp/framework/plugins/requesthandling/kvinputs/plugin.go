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

// Package kvinputs reports whether a selected endpoint has a usable CPU KV sample.
package kvinputs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/requestheader/agentidentity"
)

const PluginType = "kv-input-observer"

const (
	missingSession  = "missing_session"
	missingTarget   = "missing_target"
	ambiguousTarget = "ambiguous_target"
	missingSample   = "missing_sample"
	staleSample     = "stale_sample"
	invalidSample   = "invalid_sample"
	usableSample    = "usable_sample"
)

type parameters struct {
	CPUScalarKey  string  `json:"cpuScalarKey"`
	ProfileStage  string  `json:"profileStage"`
	MaxAgeSeconds float64 `json:"maxAgeSeconds"`
}

// Observer has no engine client, request writer, or action queue.
type Observer struct {
	name    plugin.TypedName
	key     string
	stage   string
	maxAge  time.Duration
	results *prometheus.CounterVec
	latency prometheus.Histogram
}

var (
	_ requesthandling.PreRequest = &Observer{}
	_ plugin.ConsumerPlugin      = &Observer{}
)

// Factory creates a read-only PreRequest observer.
func Factory(name string, raw *json.Decoder, handle plugin.Handle) (plugin.Plugin, error) {
	if raw == nil {
		return nil, fmt.Errorf("%s: parameters are required", PluginType)
	}
	var config parameters
	if err := raw.Decode(&config); err != nil {
		return nil, fmt.Errorf("%s: decode parameters: %w", PluginType, err)
	}
	if config.CPUScalarKey == "" || (config.ProfileStage != "primary" && config.ProfileStage != "prefill") ||
		math.IsNaN(config.MaxAgeSeconds) || math.IsInf(config.MaxAgeSeconds, 0) ||
		config.MaxAgeSeconds*float64(time.Second) < 1 || config.MaxAgeSeconds > 3600 {
		return nil, fmt.Errorf("%s: cpuScalarKey, primary/prefill profileStage, and maxAgeSeconds in (0,3600] are required", PluginType)
	}
	if name == "" {
		name = PluginType
	}
	o := &Observer{
		name: plugin.TypedName{Type: PluginType, Name: name},
		key:  config.CPUScalarKey, stage: config.ProfileStage,
		maxAge: time.Duration(config.MaxAgeSeconds * float64(time.Second)),
		results: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "llm_d_epp_kv_input_observations_total",
			Help: "CPU KV input observations by bounded outcome.",
		}, []string{"outcome"}),
		latency: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "llm_d_epp_kv_input_observation_seconds",
			Help: "Time spent checking a selected endpoint CPU KV sample.",
		}),
	}
	if handle != nil && handle.Metrics() != nil {
		if err := handle.Metrics().Register(o.results); err != nil {
			var duplicate prometheus.AlreadyRegisteredError
			if !errors.As(err, &duplicate) {
				return nil, fmt.Errorf("%s: register result metric: %w", PluginType, err)
			}
			var ok bool
			o.results, ok = duplicate.ExistingCollector.(*prometheus.CounterVec)
			if !ok {
				return nil, fmt.Errorf("%s: existing result metric has an incompatible type", PluginType)
			}
		}
		if err := handle.Metrics().Register(o.latency); err != nil {
			var duplicate prometheus.AlreadyRegisteredError
			if !errors.As(err, &duplicate) {
				return nil, fmt.Errorf("%s: register latency metric: %w", PluginType, err)
			}
			var ok bool
			o.latency, ok = duplicate.ExistingCollector.(prometheus.Histogram)
			if !ok {
				return nil, fmt.Errorf("%s: existing latency metric has an incompatible type", PluginType)
			}
		}
	}
	return o, nil
}

func (o *Observer) TypedName() plugin.TypedName { return o.name }

func (o *Observer) Consumes() plugin.DataDependencies {
	return plugin.DataDependencies{Optional: map[plugin.DataKey]any{agentidentity.AgentIdentityKey: ""}}
}

// PreRequest reads request identity and one endpoint scalar. It changes neither.
func (o *Observer) PreRequest(_ context.Context, req *scheduling.InferenceRequest, result *scheduling.SchedulingResult) error {
	started := time.Now()
	outcome := o.inspect(req, result, started)
	o.results.WithLabelValues(outcome).Inc()
	o.latency.Observe(time.Since(started).Seconds())
	return nil
}

func (o *Observer) inspect(req *scheduling.InferenceRequest, result *scheduling.SchedulingResult, now time.Time) string {
	if req == nil {
		return missingSession
	}
	session, ok := scheduling.ReadRequestAttribute[string](req, agentidentity.AgentIdentityKey)
	if !ok || session == "" {
		return missingSession
	}
	if result == nil {
		return missingTarget
	}
	var profile *scheduling.ProfileRunResult
	if o.stage == "prefill" {
		profile = result.PrefillProfile()
	} else if result.PrimaryProfileName != "" {
		profile = result.ProfileResults[result.PrimaryProfileName]
	}
	if profile == nil || len(profile.TargetEndpoints) == 0 {
		return missingTarget
	}
	if len(profile.TargetEndpoints) != 1 {
		return ambiguousTarget
	}
	endpoint := profile.TargetEndpoints[0]
	if endpoint == nil || endpoint.GetMetrics() == nil {
		return missingTarget
	}
	sample, ok := endpoint.GetMetrics().CustomScalarSample(o.key)
	if !ok {
		return missingSample
	}
	age := now.Sub(sample.ScrapeTime)
	if sample.ScrapeTime.IsZero() || age < 0 || age > o.maxAge {
		return staleSample
	}
	if math.IsNaN(sample.Value) || math.IsInf(sample.Value, 0) || sample.Value < 0 || sample.Value > 1 {
		return invalidSample
	}
	return usableSample
}
