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

// Package actorsubstrate reconciles router session accounting from
// authoritative Agent Substrate reads. Request headers only establish the
// actor-to-session binding; GetActor and ListActors decide lifecycle state.
package actorsubstrate

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/requestheader/agentidentity"
)

// ActorState is the lifecycle subset relevant to router accounting.
type ActorState int

const (
	ActorStateUnknown ActorState = iota
	ActorStateResuming
	ActorStateRunning
	ActorStateSuspending
	ActorStateSuspended
	ActorStateCrashed
	ActorStateDeleting
)

// Actor is one authoritative Agent Substrate actor observation.
type Actor struct {
	Identity agentidentity.AgentSubstrateIdentity
	State    ActorState
}

// Reader is the narrow authoritative Agent Substrate read/list contract.
// Implementations must return every page from ListActors.
type Reader interface {
	GetActor(context.Context, string, string) (Actor, error)
	ListActors(context.Context, string) ([]Actor, error)
}

// ErrActorNotFound tells the reconciler to release all sessions for an actor.
var ErrActorNotFound = errors.New("actor not found in Agent Substrate")

// Accounting is implemented by ThunderAgent's lifecycle control surface.
type Accounting interface {
	MarkActive(string)
	MarkIdle(string)
	Release(string)
}

type actorKey struct {
	atespace string
	name     string
	uid      string
}

type reconciler struct {
	reader     Reader
	accounting Accounting

	mu       sync.Mutex
	sessions map[actorKey]map[string]struct{}
	spaces   map[string]struct{}
	bindings int
	limit    int
	metrics  *substrateMetrics
}

func newReconciler(reader Reader, accounting Accounting, limit ...int) *reconciler {
	maxBindings := defaultMaxBindings
	if len(limit) > 0 {
		maxBindings = limit[0]
	}
	return &reconciler{
		reader:     reader,
		accounting: accounting,
		sessions:   make(map[actorKey]map[string]struct{}),
		spaces:     make(map[string]struct{}),
		limit:      maxBindings,
		metrics:    newSubstrateMetrics(),
	}
}

func keyFor(actor agentidentity.AgentSubstrateIdentity) actorKey {
	return actorKey{atespace: actor.Atespace, name: actor.ActorName, uid: actor.ActorUID}
}

func (r *reconciler) bind(actor agentidentity.AgentSubstrateIdentity, sessionID string) error {
	if actor.Atespace == "" || actor.ActorName == "" || actor.ActorUID == "" || sessionID == "" {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	k := keyFor(actor)
	if _, exists := r.sessions[k][sessionID]; exists {
		return nil
	}
	if r.limit > 0 && r.bindings >= r.limit {
		return fmt.Errorf("actor-to-session binding limit %d reached", r.limit)
	}
	if r.sessions[k] == nil {
		r.sessions[k] = make(map[string]struct{})
	}
	r.sessions[k][sessionID] = struct{}{}
	r.bindings++
	r.spaces[actor.Atespace] = struct{}{}
	return nil
}

func (r *reconciler) get(ctx context.Context, actor agentidentity.AgentSubstrateIdentity) error {
	got, err := r.reader.GetActor(ctx, actor.Atespace, actor.ActorName)
	if errors.Is(err, ErrActorNotFound) {
		r.metrics.requests.WithLabelValues("get_actor", "not_found").Inc()
		r.release(keyFor(actor))
		return nil
	}
	if err != nil {
		r.metrics.requests.WithLabelValues("get_actor", "error").Inc()
		return err
	}
	r.metrics.requests.WithLabelValues("get_actor", "success").Inc()
	if got.Identity.ActorUID != actor.ActorUID {
		r.metrics.reconciliations.WithLabelValues("uid", "mismatch").Inc()
		r.release(keyFor(actor))
		return nil
	}
	r.apply(got)
	return nil
}

func (r *reconciler) list(ctx context.Context) error {
	r.mu.Lock()
	spaces := make([]string, 0, len(r.spaces))
	for atespace := range r.spaces {
		spaces = append(spaces, atespace)
	}
	r.mu.Unlock()

	for _, atespace := range spaces {
		actors, err := r.reader.ListActors(ctx, atespace)
		if err != nil {
			r.metrics.requests.WithLabelValues("list_actors", "error").Inc()
			return fmt.Errorf("list actors in %q: %w", atespace, err)
		}
		r.metrics.requests.WithLabelValues("list_actors", "success").Inc()
		seen := make(map[actorKey]Actor, len(actors))
		for _, actor := range actors {
			seen[keyFor(actor.Identity)] = actor
			r.apply(actor)
		}
		for _, missing := range r.missing(atespace, seen) {
			identity := agentidentity.AgentSubstrateIdentity{
				Atespace: missing.atespace, ActorName: missing.name, ActorUID: missing.uid,
			}
			if err := r.get(ctx, identity); err != nil {
				return fmt.Errorf("confirm actor %s/%s omitted from list: %w", missing.atespace, missing.name, err)
			}
		}
	}
	return nil
}

func (r *reconciler) apply(actor Actor) {
	k := keyFor(actor.Identity)
	sessions := r.copySessions(k)
	for _, sessionID := range sessions {
		switch actor.State {
		case ActorStateResuming, ActorStateRunning:
			r.accounting.MarkActive(sessionID)
			r.metrics.reconciliations.WithLabelValues("mark_active", "applied").Inc()
		case ActorStateSuspended:
			r.accounting.MarkIdle(sessionID)
			r.metrics.reconciliations.WithLabelValues("mark_idle", "applied").Inc()
		case ActorStateCrashed, ActorStateDeleting:
			r.accounting.Release(sessionID)
			r.metrics.reconciliations.WithLabelValues("release", "applied").Inc()
		}
	}
	if actor.State == ActorStateCrashed || actor.State == ActorStateDeleting {
		r.forget(k)
	}
}

func (r *reconciler) missing(atespace string, seen map[actorKey]Actor) []actorKey {
	r.mu.Lock()
	defer r.mu.Unlock()
	var result []actorKey
	for k := range r.sessions {
		if k.atespace != atespace {
			continue
		}
		if _, ok := seen[k]; !ok {
			result = append(result, k)
		}
	}
	return result
}

func (r *reconciler) release(k actorKey) {
	sessions := r.copySessions(k)
	for _, sessionID := range sessions {
		r.accounting.Release(sessionID)
		r.metrics.reconciliations.WithLabelValues("release", "applied").Inc()
	}
	if len(sessions) == 0 {
		r.metrics.reconciliations.WithLabelValues("release", "unknown_actor").Inc()
	}
	r.forget(k)
}

func (r *reconciler) copySessions(k actorKey) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	result := make([]string, 0, len(r.sessions[k]))
	for sessionID := range r.sessions[k] {
		result = append(result, sessionID)
	}
	return result
}

func (r *reconciler) forget(k actorKey) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.bindings -= len(r.sessions[k])
	delete(r.sessions, k)
	for existing := range r.sessions {
		if existing.atespace == k.atespace {
			return
		}
	}
	delete(r.spaces, k.atespace)
}
