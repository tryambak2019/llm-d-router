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
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"

	ateapi "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"

	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/requestheader/agentidentity"
)

const listPageSize = 1000

type controlReader interface {
	GetActor(context.Context, *ateapi.GetActorRequest, ...grpc.CallOption) (*ateapi.Actor, error)
	ListActors(context.Context, *ateapi.ListActorsRequest, ...grpc.CallOption) (*ateapi.ListActorsResponse, error)
}

type substrateReader struct {
	client controlReader
	conn   *grpc.ClientConn
}

func newSubstrateReader(cfg Config) (*substrateReader, error) {
	tlsConfig, err := clientTLSConfig(cfg.CAFile, cfg.ServerName, cfg.ClientCredentialBundleFile)
	if err != nil {
		return nil, err
	}
	conn, err := grpc.NewClient(cfg.Address, grpc.WithTransportCredentials(credentials.NewTLS(tlsConfig)))
	if err != nil {
		return nil, fmt.Errorf("agent-substrate-lifecycle: create gRPC client: %w", err)
	}
	return &substrateReader{client: ateapi.NewControlClient(conn), conn: conn}, nil
}

func clientTLSConfig(caFile, serverName, credentialBundleFile string) (*tls.Config, error) {
	if caFile == "" {
		return nil, errors.New("agent-substrate-lifecycle: caFile is required")
	}
	if serverName == "" {
		return nil, errors.New("agent-substrate-lifecycle: serverName is required")
	}
	if credentialBundleFile == "" {
		return nil, errors.New("agent-substrate-lifecycle: clientCredentialBundleFile is required")
	}
	if _, err := loadCertPool(caFile); err != nil {
		return nil, err
	}
	if _, err := loadClientCertificate(credentialBundleFile); err != nil {
		return nil, err
	}

	return &tls.Config{
		MinVersion:         tls.VersionTLS13,
		ServerName:         serverName,
		InsecureSkipVerify: true, //nolint:gosec // VerifyConnection uses the rotating CA file below.
		VerifyConnection: func(cs tls.ConnectionState) error {
			roots, err := loadCertPool(caFile)
			if err != nil {
				return err
			}
			if len(cs.PeerCertificates) == 0 {
				return errors.New("agent-substrate-lifecycle: server presented no certificate")
			}
			intermediates := x509.NewCertPool()
			for _, cert := range cs.PeerCertificates[1:] {
				intermediates.AddCert(cert)
			}
			_, err = cs.PeerCertificates[0].Verify(x509.VerifyOptions{
				Roots:         roots,
				Intermediates: intermediates,
				DNSName:       serverName,
			})
			return err
		},
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			cert, err := loadClientCertificate(credentialBundleFile)
			return &cert, err
		},
	}, nil
}

func loadCertPool(path string) (*x509.CertPool, error) {
	pem, err := os.ReadFile(path) //nolint:gosec // Path is operator-controlled plugin configuration, not request input.
	if err != nil {
		return nil, fmt.Errorf("agent-substrate-lifecycle: read CA file %q: %w", path, err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("agent-substrate-lifecycle: CA file %q contains no certificates", path)
	}
	return pool, nil
}

func loadClientCertificate(path string) (tls.Certificate, error) {
	pem, err := os.ReadFile(path) //nolint:gosec // Path is operator-controlled plugin configuration, not request input.
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("agent-substrate-lifecycle: read client credential bundle %q: %w", path, err)
	}
	cert, err := tls.X509KeyPair(pem, pem)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("agent-substrate-lifecycle: parse client credential bundle %q: %w", path, err)
	}
	return cert, nil
}

func (r *substrateReader) Close() error {
	if r.conn == nil {
		return nil
	}
	return r.conn.Close()
}

func (r *substrateReader) GetActor(ctx context.Context, atespace, name string) (Actor, error) {
	actor, err := r.client.GetActor(ctx, &ateapi.GetActorRequest{Actor: &ateapi.ObjectRef{Atespace: atespace, Name: name}})
	if status.Code(err) == codes.NotFound {
		return Actor{}, ErrActorNotFound
	}
	if err != nil {
		return Actor{}, fmt.Errorf("get actor %s/%s: %w", atespace, name, err)
	}
	return actorFromProto(actor), nil
}

func (r *substrateReader) ListActors(ctx context.Context, atespace string) ([]Actor, error) {
	var actors []Actor
	pageToken := ""
	for {
		resp, err := r.client.ListActors(ctx, &ateapi.ListActorsRequest{
			Atespace: atespace,
			Options:  &ateapi.ListOptions{PageSize: listPageSize, PageToken: pageToken},
		})
		if err != nil {
			return nil, fmt.Errorf("list actors in %q: %w", atespace, err)
		}
		for _, actor := range resp.GetActors() {
			actors = append(actors, actorFromProto(actor))
		}
		next := resp.GetNextPageToken()
		if next == "" {
			return actors, nil
		}
		if next == pageToken {
			return nil, fmt.Errorf("list actors in %q: server repeated page token", atespace)
		}
		pageToken = next
	}
}

func actorFromProto(actor *ateapi.Actor) Actor {
	if actor == nil {
		return Actor{}
	}
	metadata := actor.GetMetadata()
	return Actor{
		Identity: agentidentity.AgentSubstrateIdentity{
			Atespace: metadata.GetAtespace(), ActorName: metadata.GetName(), ActorUID: metadata.GetUid(),
		},
		State: actorStateFromProto(actor.GetStatus().GetState()),
	}
}

func actorStateFromProto(state ateapi.ActorState) ActorState {
	switch state {
	case ateapi.ActorState_ACTOR_STATE_RESUMING:
		return ActorStateResuming
	case ateapi.ActorState_ACTOR_STATE_RUNNING:
		return ActorStateRunning
	case ateapi.ActorState_ACTOR_STATE_SUSPENDING:
		return ActorStateSuspending
	case ateapi.ActorState_ACTOR_STATE_SUSPENDED:
		return ActorStateSuspended
	case ateapi.ActorState_ACTOR_STATE_CRASHED:
		return ActorStateCrashed
	case ateapi.ActorState_ACTOR_STATE_DELETING:
		return ActorStateDeleting
	default:
		return ActorStateUnknown
	}
}
