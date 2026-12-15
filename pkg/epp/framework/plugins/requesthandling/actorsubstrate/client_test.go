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

	ateapi "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/stretchr/testify/require"
)

type fakeControlReader struct {
	get      *ateapi.Actor
	getErr   error
	pages    map[string]*ateapi.ListActorsResponse
	requests []*ateapi.ListActorsRequest
}

func (f *fakeControlReader) GetActor(context.Context, *ateapi.GetActorRequest, ...grpc.CallOption) (*ateapi.Actor, error) {
	return f.get, f.getErr
}

func (f *fakeControlReader) ListActors(_ context.Context, req *ateapi.ListActorsRequest, _ ...grpc.CallOption) (*ateapi.ListActorsResponse, error) {
	f.requests = append(f.requests, req)
	return f.pages[req.GetOptions().GetPageToken()], nil
}

func protoActor(name, uid string, state ateapi.ActorState) *ateapi.Actor {
	return &ateapi.Actor{
		Metadata: &ateapi.ResourceMetadata{Atespace: "tenant-a", Name: name, Uid: uid},
		Status:   &ateapi.ActorStatus{State: state},
	}
}

func TestSubstrateReaderGetActorMapsNotFound(t *testing.T) {
	control := &fakeControlReader{getErr: status.Error(codes.NotFound, "gone")}
	r := &substrateReader{client: control}
	_, err := r.GetActor(context.Background(), "tenant-a", "actor-a")
	require.ErrorIs(t, err, ErrActorNotFound)
}

func TestSubstrateReaderListsEveryPageAndMapsState(t *testing.T) {
	control := &fakeControlReader{pages: map[string]*ateapi.ListActorsResponse{
		"": {
			Actors:        []*ateapi.Actor{protoActor("actor-a", "uid-a", ateapi.ActorState_ACTOR_STATE_RUNNING)},
			NextPageToken: "page-2",
		},
		"page-2": {
			Actors: []*ateapi.Actor{protoActor("actor-b", "uid-b", ateapi.ActorState_ACTOR_STATE_SUSPENDED)},
		},
	}}
	r := &substrateReader{client: control}
	actors, err := r.ListActors(context.Background(), "tenant-a")
	require.NoError(t, err)
	require.Len(t, actors, 2)
	require.Equal(t, ActorStateRunning, actors[0].State)
	require.Equal(t, ActorStateSuspended, actors[1].State)
	require.Equal(t, "page-2", control.requests[1].GetOptions().GetPageToken())
	require.EqualValues(t, listPageSize, control.requests[0].GetOptions().GetPageSize())
}

func TestSubstrateReaderRejectsRepeatedPageToken(t *testing.T) {
	control := &fakeControlReader{pages: map[string]*ateapi.ListActorsResponse{
		"":     {NextPageToken: "same"},
		"same": {NextPageToken: "same"},
	}}
	r := &substrateReader{client: control}
	_, err := r.ListActors(context.Background(), "tenant-a")
	require.ErrorContains(t, err, "repeated page token")
}
