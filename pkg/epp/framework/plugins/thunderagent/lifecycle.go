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

import "time"

// SessionAccounting is the lifecycle control surface exposed by ThunderAgent.
// All operations are idempotent. They update router accounting only; they do
// not claim that a model server has physically demoted, prefetched, or released
// KV cache.
type SessionAccounting interface {
	MarkActive(sessionID string)
	MarkIdle(sessionID string)
	Release(sessionID string)
}

// Topology2Saturated reports whether every known endpoint has reached the
// same usable-capacity ceiling used by admission. An empty pool is saturated.
func (a *ThunderAgent) Topology2Saturated() bool {
	now := time.Now()
	a.mgr.mu.Lock()
	defer a.mgr.mu.Unlock()
	if len(a.mgr.endpoints) == 0 {
		return true
	}
	for _, endpoint := range a.mgr.endpoints {
		if a.roomLocked(endpoint, now) > 0 {
			return false
		}
	}
	return true
}

var _ SessionAccounting = &ThunderAgent{}

// MarkActive records that the authoritative actor is active. A paused session
// remains paused until its next turn passes ThunderAgent's normal fit check.
func (a *ThunderAgent) MarkActive(sessionID string) {
	if sessionID == "" {
		a.metrics.lifecycleOperations.WithLabelValues("mark_active", "empty").Inc()
		return
	}
	a.mgr.mu.Lock()
	defer a.mgr.mu.Unlock()
	if s := a.mgr.sessions[sessionID]; s != nil {
		s.lifecycleIdle = false
		s.lastActivity = time.Now()
		a.metrics.lifecycleOperations.WithLabelValues("mark_active", "applied").Inc()
		return
	}
	a.metrics.lifecycleOperations.WithLabelValues("mark_active", "unknown_session").Inc()
}

// MarkIdle records that the authoritative actor is suspended. A quiescent
// session then becomes reclaimable without waiting for the heuristic idle
// grace period. In-flight work and live reservations remain protected.
func (a *ThunderAgent) MarkIdle(sessionID string) {
	if sessionID == "" {
		a.metrics.lifecycleOperations.WithLabelValues("mark_idle", "empty").Inc()
		return
	}
	a.mgr.mu.Lock()
	defer a.mgr.mu.Unlock()
	if s := a.mgr.sessions[sessionID]; s != nil {
		s.lifecycleIdle = true
		s.lastActivity = time.Now()
		a.metrics.lifecycleOperations.WithLabelValues("mark_idle", "applied").Inc()
		return
	}
	a.metrics.lifecycleOperations.WithLabelValues("mark_idle", "unknown_session").Inc()
}

// Release removes a session from the ThunderAgent ledger. Releasing an
// unknown or already-released session is a no-op.
func (a *ThunderAgent) Release(sessionID string) {
	if sessionID == "" {
		a.metrics.lifecycleOperations.WithLabelValues("release", "empty").Inc()
		return
	}
	a.mgr.mu.Lock()
	defer a.mgr.mu.Unlock()
	if a.mgr.sessions[sessionID] == nil {
		a.metrics.lifecycleOperations.WithLabelValues("release", "unknown_session").Inc()
		return
	}
	a.mgr.removeLocked(sessionID)
	a.metrics.lifecycleOperations.WithLabelValues("release", "applied").Inc()
}
