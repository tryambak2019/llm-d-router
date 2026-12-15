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
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/requestheader/agentidentity"
)

type fakeReader struct {
	get    Actor
	getErr error
	list   []Actor
	gets   int
}

func (f *fakeReader) GetActor(context.Context, string, string) (Actor, error) {
	f.gets++
	return f.get, f.getErr
}

func (f *fakeReader) ListActors(context.Context, string) ([]Actor, error) {
	return f.list, nil
}

type accountingCall struct{ op, session string }
type fakeAccounting struct{ calls []accountingCall }

func (f *fakeAccounting) MarkActive(id string) {
	f.calls = append(f.calls, accountingCall{"active", id})
}
func (f *fakeAccounting) MarkIdle(id string) { f.calls = append(f.calls, accountingCall{"idle", id}) }
func (f *fakeAccounting) Release(id string)  { f.calls = append(f.calls, accountingCall{"release", id}) }

type kvCall struct{ op, session string }
type fakeKVPlacement struct {
	calls []kvCall
	err   error
}

func (f *fakeKVPlacement) Demote(_ context.Context, session string) error {
	f.calls = append(f.calls, kvCall{"demote", session})
	return f.err
}

func (f *fakeKVPlacement) Prefetch(_ context.Context, session string) error {
	f.calls = append(f.calls, kvCall{"prefetch", session})
	return f.err
}

func (f *fakeKVPlacement) Release(_ context.Context, session string) error {
	f.calls = append(f.calls, kvCall{"release", session})
	return f.err
}

func actor(uid string, state ActorState) Actor {
	return Actor{Identity: agentidentity.AgentSubstrateIdentity{
		Atespace: "tenant-a", ActorName: "actor-a", ActorUID: uid,
	}, State: state}
}

func TestGetUsesAuthoritativeStateAndUID(t *testing.T) {
	reader := &fakeReader{get: actor("uid-a", ActorStateSuspended)}
	accounting := &fakeAccounting{}
	r := newReconciler(reader, accounting)
	require.NoError(t, r.bind(actor("uid-a", 0).Identity, "session-a"))

	require.NoError(t, r.get(context.Background(), actor("uid-a", 0).Identity))
	require.Equal(t, []accountingCall{{"idle", "session-a"}}, accounting.calls)

	accounting.calls = nil
	reader.get = actor("replacement-uid", ActorStateRunning)
	require.NoError(t, r.get(context.Background(), actor("uid-a", 0).Identity))
	require.Equal(t, []accountingCall{{"release", "session-a"}}, accounting.calls)
}

func TestMissingAndReplacedActorReleaseSessionKV(t *testing.T) {
	for _, test := range []struct {
		name   string
		get    Actor
		getErr error
	}{
		{name: "missing", getErr: ErrActorNotFound},
		{name: "replaced_uid", get: actor("replacement-uid", ActorStateRunning)},
	} {
		t.Run(test.name, func(t *testing.T) {
			reader := &fakeReader{get: test.get, getErr: test.getErr}
			kv := &fakeKVPlacement{}
			r := newReconciler(reader, &fakeAccounting{})
			r.kv = kv
			requested := actor("uid-a", ActorStateUnknown).Identity
			require.NoError(t, r.bind(requested, "session-a"))

			require.NoError(t, r.get(t.Context(), requested))
			require.Equal(t, []kvCall{{"release", "session-a"}}, kv.calls)
			require.Empty(t, r.copySessions(keyFor(requested)))
		})
	}
}

func TestMissingActorKVFailureIsRetried(t *testing.T) {
	reader := &fakeReader{getErr: ErrActorNotFound}
	kv := &fakeKVPlacement{err: errors.New("controller unavailable")}
	r := newReconciler(reader, &fakeAccounting{})
	r.kv = kv
	requested := actor("uid-a", ActorStateUnknown).Identity
	require.NoError(t, r.bind(requested, "session-a"))

	require.ErrorContains(t, r.get(t.Context(), requested), "controller unavailable")
	kv.err = nil
	require.NoError(t, r.get(t.Context(), requested))
	require.Len(t, kv.calls, 2)
}

func TestListReconcilesStateAndReleasesMissingActors(t *testing.T) {
	reader := &fakeReader{list: []Actor{
		actor("uid-running", ActorStateRunning),
		{Identity: agentidentity.AgentSubstrateIdentity{Atespace: "tenant-a", ActorName: "actor-idle", ActorUID: "uid-idle"}, State: ActorStateSuspended},
		{Identity: agentidentity.AgentSubstrateIdentity{Atespace: "tenant-a", ActorName: "actor-crashed", ActorUID: "uid-crashed"}, State: ActorStateCrashed},
	}, getErr: ErrActorNotFound}
	accounting := &fakeAccounting{}
	r := newReconciler(reader, accounting)
	require.NoError(t, r.bind(actor("uid-running", 0).Identity, "running-session"))
	require.NoError(t, r.bind(agentidentity.AgentSubstrateIdentity{Atespace: "tenant-a", ActorName: "actor-idle", ActorUID: "uid-idle"}, "idle-session"))
	require.NoError(t, r.bind(agentidentity.AgentSubstrateIdentity{Atespace: "tenant-a", ActorName: "actor-crashed", ActorUID: "uid-crashed"}, "crashed-session"))
	require.NoError(t, r.bind(agentidentity.AgentSubstrateIdentity{Atespace: "tenant-a", ActorName: "actor-deleted", ActorUID: "uid-deleted"}, "deleted-session"))

	require.NoError(t, r.list(context.Background()))
	require.ElementsMatch(t, []accountingCall{
		{"active", "running-session"},
		{"idle", "idle-session"},
		{"release", "crashed-session"},
		{"release", "deleted-session"},
	}, accounting.calls)
	require.Equal(t, 1, reader.gets, "list absence must be confirmed by GetActor")
}

func TestListDoesNotReleaseActorOmittedFromSoftPageWhenGetFindsIt(t *testing.T) {
	omitted := actor("uid-a", ActorStateRunning)
	reader := &fakeReader{get: omitted}
	accounting := &fakeAccounting{}
	r := newReconciler(reader, accounting)
	require.NoError(t, r.bind(omitted.Identity, "session-a"))

	require.NoError(t, r.list(context.Background()))
	require.Equal(t, 1, reader.gets)
	require.Equal(t, []accountingCall{{"active", "session-a"}}, accounting.calls)
}

func TestTransitionalSuspendingStateDoesNotFalsifyAccounting(t *testing.T) {
	reader := &fakeReader{get: actor("uid-a", ActorStateSuspending)}
	accounting := &fakeAccounting{}
	r := newReconciler(reader, accounting)
	require.NoError(t, r.bind(actor("uid-a", 0).Identity, "session-a"))

	require.NoError(t, r.get(context.Background(), actor("uid-a", 0).Identity))
	require.Empty(t, accounting.calls)
}

func TestLifecycleStateDirectsSessionKVPlacementOnce(t *testing.T) {
	reader := &fakeReader{get: actor("uid-a", ActorStateSuspended)}
	accounting := &fakeAccounting{}
	kv := &fakeKVPlacement{}
	r := newReconciler(reader, accounting)
	r.kv = kv
	require.NoError(t, r.bind(actor("uid-a", 0).Identity, "session-a"))

	require.NoError(t, r.get(context.Background(), actor("uid-a", 0).Identity))
	require.NoError(t, r.get(context.Background(), actor("uid-a", 0).Identity))
	reader.get = actor("uid-a", ActorStateResuming)
	require.NoError(t, r.get(context.Background(), actor("uid-a", 0).Identity))
	reader.get = actor("uid-a", ActorStateDeleting)
	require.NoError(t, r.get(context.Background(), actor("uid-a", 0).Identity))

	require.Equal(t, []kvCall{
		{"demote", "session-a"},
		{"prefetch", "session-a"},
		{"release", "session-a"},
	}, kv.calls)
}

func TestKVFailureLeavesStateRetryable(t *testing.T) {
	reader := &fakeReader{get: actor("uid-a", ActorStateSuspended)}
	kv := &fakeKVPlacement{err: errors.New("controller unavailable")}
	r := newReconciler(reader, &fakeAccounting{})
	r.kv = kv
	require.NoError(t, r.bind(actor("uid-a", 0).Identity, "session-a"))

	require.ErrorContains(t, r.get(context.Background(), actor("uid-a", 0).Identity), "controller unavailable")
	kv.err = nil
	require.NoError(t, r.get(context.Background(), actor("uid-a", 0).Identity))
	require.Len(t, kv.calls, 2)
}

func TestBindRejectsNewSessionAtConfiguredBound(t *testing.T) {
	r := newReconciler(&fakeReader{}, &fakeAccounting{}, 1)
	first := actor("uid-a", 0).Identity
	second := agentidentity.AgentSubstrateIdentity{
		Atespace: "tenant-b", ActorName: "actor-b", ActorUID: "uid-b",
	}

	require.NoError(t, r.bind(first, "session-a"))
	require.NoError(t, r.bind(first, "session-a"), "an existing binding remains admissible")
	require.ErrorContains(t, r.bind(second, "session-b"), "binding limit 1 reached")
	require.NotContains(t, r.spaces, "tenant-b")
}

func TestReleaseForgetsUnusedAtespace(t *testing.T) {
	r := newReconciler(&fakeReader{}, &fakeAccounting{}, 10)
	identity := actor("uid-a", 0).Identity
	require.NoError(t, r.bind(identity, "session-a"))

	require.NoError(t, r.release(t.Context(), keyFor(identity)))

	require.NotContains(t, r.spaces, identity.Atespace)
}
