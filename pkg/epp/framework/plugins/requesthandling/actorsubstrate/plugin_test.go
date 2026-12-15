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
	"time"

	"github.com/stretchr/testify/require"

	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/requestheader/agentidentity"
)

type closeFakeReader struct{ fakeReader }

func (*closeFakeReader) Close() error { return nil }

func TestRequestHeaderBindsDerivedSessionAndTriggersRead(t *testing.T) {
	reader := &closeFakeReader{}
	accounting := &fakeAccounting{}
	p := newPlugin("lifecycle", reader, accounting, nil, time.Second, time.Second, defaultMaxBindings)
	actor := agentidentity.AgentSubstrateIdentity{Atespace: "tenant-a", ActorName: "actor-a", ActorUID: "uid-a"}
	req := &fwksched.InferenceRequest{}
	req.PutAttribute(agentidentity.AgentIdentityKey, "derived-session")
	req.PutAttribute(agentidentity.AgentSubstrateIdentityKey, actor)

	require.NoError(t, p.RequestHeader(context.Background(), req))
	require.Contains(t, p.reconciler.sessions[keyFor(actor)], "derived-session")
	require.Equal(t, actor, <-p.triggers)
}

func TestConfigDefaultsAndValidation(t *testing.T) {
	cfg := Config{
		Address: "ate-api:443", ServerName: "ate-api.ate-system.svc",
		CAFile: "/ca", ClientCredentialBundleFile: "/identity", AccountingPlugin: "thunder",
		KVControllerAddress: "https://session-kv.test",
	}
	cfg.defaults()
	require.NoError(t, cfg.validate())
	require.Equal(t, defaultReconciliationInterval, cfg.ReconciliationInterval.Duration)
	require.Equal(t, defaultRequestTimeout, cfg.RequestTimeout.Duration)
	require.Equal(t, defaultMaxBindings, cfg.MaxBindings)
}

func TestRequestHeaderFailsClosedWhenBindingLimitReached(t *testing.T) {
	p := newPlugin("lifecycle", &closeFakeReader{}, &fakeAccounting{}, nil, time.Second, time.Second, 1)
	request := func(identity agentidentity.AgentSubstrateIdentity, session string) *fwksched.InferenceRequest {
		req := &fwksched.InferenceRequest{}
		req.PutAttribute(agentidentity.AgentIdentityKey, session)
		req.PutAttribute(agentidentity.AgentSubstrateIdentityKey, identity)
		return req
	}

	require.NoError(t, p.RequestHeader(context.Background(), request(actor("uid-a", 0).Identity, "session-a")))
	err := p.RequestHeader(context.Background(), request(actor("uid-b", 0).Identity, "session-b"))
	require.ErrorContains(t, err, "binding limit 1 reached")
}
