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

package thunderagent

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestLifecycleAccounting(t *testing.T) {
	a := newThunderAgent("test", Config{
		FallbackCapacityTokens: 1000,
		UsableCapacityRatio:    1,
		IdleGracePeriod:        metav1.Duration{Duration: time.Hour},
		ForceAdmitTimeout:      metav1.Duration{Duration: time.Minute},
	})
	now := time.Now()

	a.mgr.mu.Lock()
	ep := a.mgr.ensureEndpointLocked("pod-a", 1000, now)
	s := a.mgr.bindLocked("session-a", ep)
	s.turnCount = 1
	s.committedTokens = 100
	s.lastResponseAt = now
	s.lastActivity = now
	a.mgr.mu.Unlock()

	require.False(t, a.mgr.reclaimableLocked(s, now), "idle grace has not elapsed")
	a.MarkIdle("session-a")
	require.True(t, a.mgr.reclaimableLocked(s, now), "authoritative idle bypasses heuristic grace")

	s.paused = true
	a.MarkActive("session-a")
	require.False(t, s.lifecycleIdle)
	require.True(t, s.paused, "actor activity must not claim paused KV is resident")

	a.Release("session-a")
	a.Release("session-a")
	a.MarkActive("missing")
	a.MarkIdle("missing")
	require.NotContains(t, a.mgr.sessions, "session-a")
	require.NotContains(t, ep.sessions, "session-a")
	require.Equal(t, float64(1), testutil.ToFloat64(
		a.metrics.lifecycleOperations.WithLabelValues("mark_idle", "applied"),
	))
	require.Equal(t, float64(1), testutil.ToFloat64(
		a.metrics.lifecycleOperations.WithLabelValues("mark_active", "applied"),
	))
	require.Equal(t, float64(1), testutil.ToFloat64(
		a.metrics.lifecycleOperations.WithLabelValues("release", "applied"),
	))
	require.Equal(t, float64(1), testutil.ToFloat64(
		a.metrics.lifecycleOperations.WithLabelValues("release", "unknown_session"),
	))
}
