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

package actorsubstrate

import (
	"errors"

	"github.com/prometheus/client_golang/prometheus"
	compbasemetrics "k8s.io/component-base/metrics"

	metricsutil "github.com/llm-d/llm-d-router/pkg/common/observability/metrics"
	eppmetrics "github.com/llm-d/llm-d-router/pkg/epp/metrics"
)

type substrateMetrics struct {
	requests        *prometheus.CounterVec
	reconciliations *prometheus.CounterVec
	signals         *prometheus.CounterVec
}

func newSubstrateMetrics() *substrateMetrics {
	return &substrateMetrics{
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Subsystem: eppmetrics.LLMDRouterEndpointPickerSubsystem,
			Name:      "agent_substrate_requests_total",
			Help:      metricsutil.HelpMsgWithStability("Authoritative Agent Substrate reads, by operation and bounded outcome.", compbasemetrics.ALPHA),
		}, []string{"operation", "outcome"}),
		reconciliations: prometheus.NewCounterVec(prometheus.CounterOpts{
			Subsystem: eppmetrics.LLMDRouterEndpointPickerSubsystem,
			Name:      "agent_substrate_reconcile_total",
			Help:      metricsutil.HelpMsgWithStability("Actor-to-session reconciliation decisions, by operation and bounded outcome.", compbasemetrics.ALPHA),
		}, []string{"operation", "outcome"}),
		signals: prometheus.NewCounterVec(prometheus.CounterOpts{
			Subsystem: eppmetrics.LLMDRouterEndpointPickerSubsystem,
			Name:      "agent_substrate_signal_total",
			Help:      metricsutil.HelpMsgWithStability("Topology-2 router observations, by bounded kind and enqueue outcome.", compbasemetrics.ALPHA),
		}, []string{"kind", "outcome"}),
	}
}

func (m *substrateMetrics) register(reg prometheus.Registerer) error {
	if reg == nil {
		return nil
	}
	return errors.Join(
		registerOrReuse(reg, &m.requests),
		registerOrReuse(reg, &m.reconciliations),
		registerOrReuse(reg, &m.signals),
	)
}

func registerOrReuse[C prometheus.Collector](reg prometheus.Registerer, target *C) error {
	err := reg.Register(*target)
	if err == nil {
		return nil
	}
	var already prometheus.AlreadyRegisteredError
	if errors.As(err, &already) {
		if existing, ok := already.ExistingCollector.(C); ok {
			*target = existing
			return nil
		}
	}
	return err
}
