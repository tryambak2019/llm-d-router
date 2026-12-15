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
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	applyTopology2SignalMethod = "/substrate.ateapi.v1.Control/ApplyTopology2Signal"
	signalRetryInitial         = 100 * time.Millisecond
	signalRetryMaximum         = 5 * time.Second
)

type signalTransport interface {
	Publish(context.Context, *Topology2SignalRequest) (*Topology2SignalResponse, error)
}

type grpcSignalTransport struct {
	conn *grpc.ClientConn
}

func (t *grpcSignalTransport) Publish(ctx context.Context, signal *Topology2SignalRequest) (*Topology2SignalResponse, error) {
	response := new(Topology2SignalResponse)
	if err := t.conn.Invoke(ctx, applyTopology2SignalMethod, signal, response); err != nil {
		return nil, fmt.Errorf("apply topology-2 signal %q: %w", signal.GetId(), err)
	}
	return response, nil
}

type signalSequencer struct {
	epoch string
	next  atomic.Uint64
}

func newSignalSequencer() (*signalSequencer, error) {
	var random [16]byte
	if _, err := rand.Read(random[:]); err != nil {
		return nil, fmt.Errorf("create topology-2 publisher epoch: %w", err)
	}
	return &signalSequencer{epoch: hex.EncodeToString(random[:])}, nil
}

func (s *signalSequencer) signal(kind string, actor actorSignalIdentity) *Topology2SignalRequest {
	sequence := s.next.Add(1)
	return &Topology2SignalRequest{
		Version:        1,
		Id:             fmt.Sprintf("%s-%d", s.epoch, sequence),
		PublisherEpoch: s.epoch,
		Sequence:       sequence,
		Kind:           kind,
		Atespace:       actor.atespace,
		ActorName:      actor.name,
		ActorUid:       actor.uid,
		SessionKey:     actor.session,
	}
}

type queuedSignalTransport struct {
	transport signalTransport
	timeout   time.Duration
	queue     chan *Topology2SignalRequest
	retryMin  time.Duration
	retryMax  time.Duration
}

func newQueuedSignalTransport(transport signalTransport, timeout time.Duration) *queuedSignalTransport {
	return &queuedSignalTransport{
		transport: transport,
		timeout:   timeout,
		queue:     make(chan *Topology2SignalRequest, triggerBufferSize),
		retryMin:  signalRetryInitial,
		retryMax:  signalRetryMaximum,
	}
}

func (q *queuedSignalTransport) enqueue(signal *Topology2SignalRequest) bool {
	select {
	case q.queue <- signal:
		return true
	default:
		return false
	}
}

func (q *queuedSignalTransport) run(ctx context.Context, onError func(error)) {
	for {
		select {
		case <-ctx.Done():
			return
		case signal := <-q.queue:
			retry := q.retryMin
			for {
				callCtx, cancel := context.WithTimeout(ctx, q.timeout)
				response, err := q.transport.Publish(callCtx, signal)
				cancel()
				if err == nil && !response.GetGap() {
					break
				}
				if err != nil {
					onError(err)
				} else {
					onError(fmt.Errorf("topology-2 acknowledgement gap: expected sequence %d", response.GetExpectedSequence()))
				}
				// Authentication and authorization failures can be repaired by
				// certificate or policy rotation, so retain the ordered signal.
				// Start those permanent-looking failures at the capped interval;
				// transient failures back off exponentially to the same cap.
				if isPermanentSignalError(err) {
					retry = q.retryMax
				}
				timer := time.NewTimer(retry)
				select {
				case <-ctx.Done():
					timer.Stop()
					return
				case <-timer.C:
				}
				if retry < q.retryMax {
					retry *= 2
					if retry > q.retryMax {
						retry = q.retryMax
					}
				}
			}
		}
	}
}

func isPermanentSignalError(err error) bool {
	switch status.Code(err) {
	case codes.InvalidArgument, codes.NotFound, codes.AlreadyExists, codes.PermissionDenied,
		codes.Unauthenticated, codes.FailedPrecondition, codes.Unimplemented:
		return true
	default:
		return false
	}
}

type actorSignalIdentity struct {
	atespace string
	name     string
	uid      string
	session  string
}
