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
	"context"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

func TestReconcilerMetricsDescribeAuthoritativeOperations(t *testing.T) {
	reader := &fakeReader{get: actor("uid-a", ActorStateSuspended)}
	r := newReconciler(reader, &fakeAccounting{})
	require.NoError(t, r.bind(actor("uid-a", 0).Identity, "session-a"))
	require.NoError(t, r.get(context.Background(), actor("uid-a", 0).Identity))

	require.Equal(t, float64(1), testutil.ToFloat64(
		r.metrics.requests.WithLabelValues("get_actor", "success"),
	))
	require.Equal(t, float64(1), testutil.ToFloat64(
		r.metrics.reconciliations.WithLabelValues("mark_idle", "applied"),
	))

	reader.list = []Actor{actor("uid-a", ActorStateRunning)}
	require.NoError(t, r.list(context.Background()))
	require.Equal(t, float64(1), testutil.ToFloat64(
		r.metrics.requests.WithLabelValues("list_actors", "success"),
	))
	require.Equal(t, float64(1), testutil.ToFloat64(
		r.metrics.reconciliations.WithLabelValues("mark_active", "applied"),
	))
}
