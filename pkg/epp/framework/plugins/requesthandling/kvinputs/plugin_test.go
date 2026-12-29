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

package kvinputs

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/requestheader/agentidentity"
)

func observer(t *testing.T) *Observer {
	t.Helper()
	p, err := Factory("test", json.NewDecoder(strings.NewReader(`{"cpuScalarKey":"cpu","profileStage":"primary","maxAgeSeconds":5}`)), nil)
	if err != nil {
		t.Fatal(err)
	}
	return p.(*Observer)
}

func selected(value float64, at time.Time) *scheduling.SchedulingResult {
	update := datalayer.NewScalarSampleUpdate(nil, "cpu", at, 1)
	update.ObserveCustom("cpu", value)
	metrics := &datalayer.Metrics{ScalarSamples: update.Result()}
	endpoint := scheduling.NewEndpoint(&datalayer.EndpointMetadata{}, metrics, nil)
	return &scheduling.SchedulingResult{PrimaryProfileName: "p", ProfileResults: map[string]*scheduling.ProfileRunResult{
		"p": {TargetEndpoints: []scheduling.Endpoint{endpoint}},
	}}
}

func identified() *scheduling.InferenceRequest {
	req := &scheduling.InferenceRequest{RequestID: "request", Headers: map[string]string{"x-test": "unchanged"}}
	req.PutAttribute(agentidentity.AgentIdentityKey, "session")
	return req
}

func TestSampleClassification(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		name   string
		req    *scheduling.InferenceRequest
		result *scheduling.SchedulingResult
		want   string
	}{
		{"no identity", &scheduling.InferenceRequest{}, selected(.5, now), missingSession},
		{"no target", identified(), nil, missingTarget},
		{"fresh", identified(), selected(.5, now), usableSample},
		{"prefill missing", identified(), &scheduling.SchedulingResult{PrefillProfileName: "p"}, missingTarget},
		{"stale", identified(), selected(.5, now.Add(-time.Minute)), staleSample},
		{"future", identified(), selected(.5, now.Add(time.Minute)), staleSample},
		{"out of range", identified(), selected(1.5, now), invalidSample},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := observer(t).inspect(tc.req, tc.result, now); got != tc.want {
				t.Fatalf("got %s, want %s", got, tc.want)
			}
		})
	}
}

func TestAmbiguousTargetIsNotObserved(t *testing.T) {
	result := selected(.5, time.Now())
	result.ProfileResults["p"].TargetEndpoints = append(result.ProfileResults["p"].TargetEndpoints,
		result.ProfileResults["p"].TargetEndpoints[0])
	if got := observer(t).inspect(identified(), result, time.Now()); got != ambiguousTarget {
		t.Fatalf("got %s", got)
	}
}

func TestAbsentScalarIsNotObserved(t *testing.T) {
	result := selected(.5, time.Now())
	if got := (&Observer{key: "unmapped", stage: "primary", maxAge: time.Second}).inspect(identified(), result, time.Now()); got != missingSample {
		t.Fatalf("got %s", got)
	}
}

func TestPreRequestDoesNotChangeRequestOrSelection(t *testing.T) {
	req := identified()
	result := selected(.5, time.Now())
	endpoint := result.ProfileResults["p"].TargetEndpoints[0]
	if err := observer(t).PreRequest(context.Background(), req, result); err != nil {
		t.Fatal(err)
	}
	if req.Headers["x-test"] != "unchanged" || req.RequestID != "request" ||
		result.ProfileResults["p"].TargetEndpoints[0] != endpoint {
		t.Fatal("observer changed request or selected endpoint")
	}
	if sample, ok := endpoint.GetMetrics().CustomScalarSample("cpu"); !ok || sample.Value != .5 {
		t.Fatal("observer changed scalar input")
	}
}

func TestInvalidConfiguration(t *testing.T) {
	for _, config := range []string{
		`{}`, `{"cpuScalarKey":"cpu","profileStage":"other","maxAgeSeconds":5}`,
		`{"cpuScalarKey":"cpu","profileStage":"primary","maxAgeSeconds":0}`,
		`{"cpuScalarKey":"cpu","profileStage":"primary","maxAgeSeconds":0.0000000001}`,
	} {
		if _, err := Factory("test", json.NewDecoder(strings.NewReader(config)), nil); err == nil {
			t.Fatalf("accepted %s", config)
		}
	}
}

func BenchmarkPreRequest(b *testing.B) {
	o := &Observer{key: "cpu", stage: "primary", maxAge: time.Minute}
	// Factory creates the metrics used in the hot path.
	p, err := Factory("bench", json.NewDecoder(strings.NewReader(`{"cpuScalarKey":"cpu","profileStage":"primary","maxAgeSeconds":60}`)), nil)
	if err != nil {
		b.Fatal(err)
	}
	o = p.(*Observer)
	req := identified()
	result := selected(.5, time.Now())
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := o.PreRequest(context.Background(), req, result); err != nil {
			b.Fatal(err)
		}
	}
}
