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
	"bytes"
	"crypto/ed25519"
	"encoding/json"
	"io"
	"testing"
	"time"
)

// runtimeEventV1 is a fixture contract for an authoritative actor runtime.
// There is no runtime producer or router receiver for this contract.
type runtimeEventV1 struct {
	Version         int       `json:"version"`
	Source          string    `json:"source"`
	SourceRevision  string    `json:"sourceRevision"`
	Tenant          string    `json:"tenant"`
	Actor           string    `json:"actor"`
	Model           string    `json:"model"`
	Engine          string    `json:"engine"`
	ActorGeneration uint64    `json:"actorGeneration"`
	EventRevision   uint64    `json:"eventRevision"`
	State           string    `json:"state"`
	ObservedAt      time.Time `json:"observedAt"`
	ExpiresAt       time.Time `json:"expiresAt"`
}

type runtimeScope struct {
	Source         string
	SourceRevision string
	Tenant         string
	Actor          string
	Model          string
	Engine         string
}

type runtimeCursor struct {
	ActorGeneration uint64
	EventRevision   uint64
}

type signalStatus string

const (
	signalMissing    signalStatus = "missing"
	signalUnverified signalStatus = "unverified"
	signalInvalid    signalStatus = "invalid"
	signalStale      signalStatus = "stale"
	signalWrongScope signalStatus = "wrong_scope"
	signalOutOfOrder signalStatus = "out_of_order"
	signalSuspended  signalStatus = "suspended"
	signalResuming   signalStatus = "resuming"
	signalTerminal   signalStatus = "terminal"
)

// verifyRuntimeFixture checks the versioned event contract in fixtures only.
// A future receiver must authenticate its transport and reconcile missed events.
func verifyRuntimeFixture(payload, signature []byte, key ed25519.PublicKey, scope runtimeScope, cursor runtimeCursor, now time.Time, maxAge time.Duration) signalStatus {
	if len(payload) == 0 {
		return signalMissing
	}
	if len(key) != ed25519.PublicKeySize || !ed25519.Verify(key, payload, signature) {
		return signalUnverified
	}
	if maxAge <= 0 || scope.Source == "" || scope.SourceRevision == "" ||
		scope.Tenant == "" || scope.Actor == "" || scope.Model == "" || scope.Engine == "" {
		return signalInvalid
	}
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	var event runtimeEventV1
	if decoder.Decode(&event) != nil || decoder.Decode(new(any)) != io.EOF ||
		event.Version != 1 || event.Source == "" || event.SourceRevision == "" ||
		event.Tenant == "" || event.Actor == "" || event.Model == "" || event.Engine == "" ||
		event.ActorGeneration == 0 || event.EventRevision == 0 ||
		(event.State != "suspended" && event.State != "resuming" && event.State != "terminal") ||
		event.ObservedAt.IsZero() || !event.ExpiresAt.After(event.ObservedAt) {
		return signalInvalid
	}
	if now.Before(event.ObservedAt) || now.After(event.ExpiresAt) || now.Sub(event.ObservedAt) > maxAge {
		return signalStale
	}
	if event.Source != scope.Source || event.SourceRevision != scope.SourceRevision ||
		event.Tenant != scope.Tenant || event.Actor != scope.Actor ||
		event.Model != scope.Model || event.Engine != scope.Engine {
		return signalWrongScope
	}
	if event.ActorGeneration < cursor.ActorGeneration || event.EventRevision <= cursor.EventRevision {
		return signalOutOfOrder
	}
	switch event.State {
	case "suspended":
		return signalSuspended
	case "resuming":
		return signalResuming
	default:
		return signalTerminal
	}
}

func TestRuntimeEventFixtureContract(t *testing.T) {
	privateKey := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
	publicKey := privateKey.Public().(ed25519.PublicKey)
	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	scope := runtimeScope{Source: "actor-runtime", SourceRevision: "fixture-revision",
		Tenant: "tenant-a", Actor: "actor-a", Model: "model-a", Engine: "engine-a"}
	valid := runtimeEventV1{
		Version: 1, Source: scope.Source, SourceRevision: scope.SourceRevision,
		Tenant: scope.Tenant, Actor: scope.Actor, Model: scope.Model, Engine: scope.Engine,
		ActorGeneration: 3, EventRevision: 8, State: "suspended",
		ObservedAt: now.Add(-time.Second), ExpiresAt: now.Add(time.Second),
	}
	resuming := valid
	resuming.State = "resuming"
	terminal := valid
	terminal.State = "terminal"
	wrongScope := valid
	wrongScope.Engine = "engine-b"
	unknownVersion := valid
	unknownVersion.Version = 2
	stale := valid
	stale.ExpiresAt = now.Add(-time.Nanosecond)
	future := valid
	future.ObservedAt = now.Add(time.Second)
	future.ExpiresAt = now.Add(2 * time.Second)
	invalidGeneration := valid
	invalidGeneration.ActorGeneration = 0
	toolStart := valid
	toolStart.State = "tool_started"
	for _, tc := range []struct {
		name   string
		event  runtimeEventV1
		cursor runtimeCursor
		key    ed25519.PublicKey
		tamper bool
		want   signalStatus
	}{
		{"suspended", valid, runtimeCursor{3, 7}, publicKey, false, signalSuspended},
		{"resuming", resuming, runtimeCursor{3, 7}, publicKey, false, signalResuming},
		{"terminal", terminal, runtimeCursor{3, 7}, publicKey, false, signalTerminal},
		{"wrong_scope", wrongScope, runtimeCursor{}, publicKey, false, signalWrongScope},
		{"unknown_version", unknownVersion, runtimeCursor{}, publicKey, false, signalInvalid},
		{"stale", stale, runtimeCursor{}, publicKey, false, signalStale},
		{"future", future, runtimeCursor{}, publicKey, false, signalStale},
		{"invalid_generation", invalidGeneration, runtimeCursor{}, publicKey, false, signalInvalid},
		{"tool_start_is_not_actor_suspend", toolStart, runtimeCursor{}, publicKey, false, signalInvalid},
		{"duplicate_revision", valid, runtimeCursor{3, 8}, publicKey, false, signalOutOfOrder},
		{"older_generation", valid, runtimeCursor{4, 7}, publicKey, false, signalOutOfOrder},
		{"missing_key", valid, runtimeCursor{}, nil, false, signalUnverified},
		{"bad_signature", valid, runtimeCursor{}, publicKey, true, signalUnverified},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := json.Marshal(tc.event)
			if err != nil {
				t.Fatal(err)
			}
			signature := ed25519.Sign(privateKey, raw)
			if tc.tamper {
				signature[0] ^= 1
			}
			got := verifyRuntimeFixture(raw, signature, tc.key, scope, tc.cursor, now, 5*time.Second)
			if got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
	raw, err := json.Marshal(valid)
	if err != nil {
		t.Fatal(err)
	}
	missingOwner := scope
	missingOwner.Engine = ""
	if got := verifyRuntimeFixture(raw, ed25519.Sign(privateKey, raw), publicKey, missingOwner, runtimeCursor{}, now, 5*time.Second); got != signalInvalid {
		t.Fatalf("missing engine ownership: got %q", got)
	}
	if got := verifyRuntimeFixture(nil, nil, publicKey, scope, runtimeCursor{}, now, 5*time.Second); got != signalMissing {
		t.Fatalf("missing payload: got %q", got)
	}
}
