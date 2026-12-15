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
	"encoding/json"
	"errors"
	"fmt"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/log"

	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/requestheader/agentidentity"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/thunderagent"
)

const (
	// PluginType is the framework registration name.
	PluginType                    = "agent-substrate-lifecycle"
	defaultReconciliationInterval = 5 * time.Second
	defaultRequestTimeout         = 3 * time.Second
	// defaultMaxBindings matches the established session-state bound. At the
	// limit, new lifecycle bindings fail closed rather than growing memory.
	defaultMaxBindings = 100000
	triggerBufferSize  = 256
)

// Config contains non-secret connection and reconciliation settings. CA and
// credential values are projected files; only their paths belong here.
type Config struct {
	Address                    string          `json:"address"`
	ServerName                 string          `json:"serverName"`
	CAFile                     string          `json:"caFile"`
	ClientCredentialBundleFile string          `json:"clientCredentialBundleFile"`
	AccountingPlugin           string          `json:"accountingPlugin"`
	KVControllerAddress        string          `json:"kvControllerAddress"`
	KVControllerAllowInsecure  bool            `json:"kvControllerAllowInsecureHTTP"`
	ReconciliationInterval     metav1.Duration `json:"reconciliationInterval"`
	RequestTimeout             metav1.Duration `json:"requestTimeout"`
	MaxBindings                int             `json:"maxBindings"`
}

func (c *Config) defaults() {
	if c.ReconciliationInterval.Duration == 0 {
		c.ReconciliationInterval.Duration = defaultReconciliationInterval
	}
	if c.RequestTimeout.Duration == 0 {
		c.RequestTimeout.Duration = defaultRequestTimeout
	}
	if c.MaxBindings == 0 {
		c.MaxBindings = defaultMaxBindings
	}
}

func (c Config) validate() error {
	switch {
	case c.Address == "":
		return errors.New("address is required")
	case c.ServerName == "":
		return errors.New("serverName is required")
	case c.CAFile == "":
		return errors.New("caFile is required")
	case c.ClientCredentialBundleFile == "":
		return errors.New("clientCredentialBundleFile is required")
	case c.AccountingPlugin == "":
		return errors.New("accountingPlugin is required")
	case c.ReconciliationInterval.Duration <= 0:
		return errors.New("reconciliationInterval must be greater than zero")
	case c.RequestTimeout.Duration <= 0:
		return errors.New("requestTimeout must be greater than zero")
	case c.MaxBindings < 0:
		return errors.New("maxBindings must be greater than zero")
	}
	return nil
}

var (
	_ fwkplugin.ConsumerPlugin     = &Plugin{}
	_ fwkrh.RequestHeaderProcessor = &Plugin{}
)

type accountingPlugin interface {
	fwkplugin.Plugin
	thunderagent.SessionAccounting
}

type closeReader interface {
	Reader
	Close() error
}

// Plugin binds authenticated request sessions to actors and reconciles their
// accounting from authoritative Agent Substrate reads.
type Plugin struct {
	typedName  fwkplugin.TypedName
	reconciler *reconciler
	reader     closeReader
	interval   time.Duration
	timeout    time.Duration
	triggers   chan agentidentity.AgentSubstrateIdentity
	metrics    *substrateMetrics
}

// Factory builds the production mTLS client and starts reconciliation for the
// EPP lifetime. The named accounting plugin must be a ThunderAgent instance.
func Factory(name string, rawParameters *json.Decoder, handle fwkplugin.Handle) (fwkplugin.Plugin, error) {
	var cfg Config
	if rawParameters != nil {
		if err := rawParameters.Decode(&cfg); err != nil {
			return nil, fmt.Errorf("%s: decode parameters: %w", PluginType, err)
		}
	}
	cfg.defaults()
	if err := cfg.validate(); err != nil {
		return nil, fmt.Errorf("%s: invalid parameters: %w", PluginType, err)
	}
	if handle == nil {
		return nil, fmt.Errorf("%s: plugin handle is required", PluginType)
	}
	accounting, err := fwkplugin.PluginByType[accountingPlugin](handle, cfg.AccountingPlugin)
	if err != nil {
		return nil, fmt.Errorf("%s: accountingPlugin: %w", PluginType, err)
	}
	reader, err := newSubstrateReader(cfg)
	if err != nil {
		return nil, err
	}
	var kv KVPlacement
	if cfg.KVControllerAddress != "" {
		kv, err = newHTTPKVController(cfg.KVControllerAddress, cfg.RequestTimeout.Duration, cfg.KVControllerAllowInsecure)
		if err != nil {
			_ = reader.Close()
			return nil, fmt.Errorf("%s: KV controller: %w", PluginType, err)
		}
	}
	p := newPlugin(name, reader, accounting, kv, cfg.ReconciliationInterval.Duration, cfg.RequestTimeout.Duration, cfg.MaxBindings)
	if err := p.metrics.register(handle.Metrics()); err != nil {
		_ = reader.Close()
		return nil, fmt.Errorf("%s: register metrics: %w", PluginType, err)
	}
	go p.run(handle.Context())
	return p, nil
}

func newPlugin(name string, reader closeReader, accounting Accounting, kv KVPlacement, interval, timeout time.Duration, maxBindings int) *Plugin {
	pluginMetrics := newSubstrateMetrics()
	r := newReconciler(reader, accounting, maxBindings)
	r.kv = kv
	r.metrics = pluginMetrics
	return &Plugin{
		typedName:  fwkplugin.TypedName{Type: PluginType, Name: name},
		reconciler: r,
		reader:     reader,
		interval:   interval,
		timeout:    timeout,
		triggers:   make(chan agentidentity.AgentSubstrateIdentity, triggerBufferSize),
		metrics:    pluginMetrics,
	}
}

func (p *Plugin) TypedName() fwkplugin.TypedName { return p.typedName }

func (p *Plugin) Consumes() fwkplugin.DataDependencies {
	return fwkplugin.DataDependencies{Required: map[fwkplugin.DataKey]any{
		agentidentity.AgentIdentityKey:          "",
		agentidentity.AgentSubstrateIdentityKey: agentidentity.AgentSubstrateIdentity{},
	}}
}

// RequestHeader records the authenticated binding and asks the background
// reconciler for an immediate authoritative GetActor. A full trigger buffer
// never blocks inference; the periodic ListActors pass remains the fallback.
func (p *Plugin) RequestHeader(_ context.Context, request *fwksched.InferenceRequest) error {
	sessionID, ok := fwksched.ReadRequestAttribute[string](request, agentidentity.AgentIdentityKey)
	if !ok || sessionID == "" {
		p.metrics.reconciliations.WithLabelValues("bind", "missing_session").Inc()
		return nil
	}
	actor, ok := fwksched.ReadRequestAttribute[agentidentity.AgentSubstrateIdentity](request, agentidentity.AgentSubstrateIdentityKey)
	if !ok {
		p.metrics.reconciliations.WithLabelValues("bind", "missing_actor").Inc()
		return nil
	}
	if err := p.reconciler.bind(actor, sessionID); err != nil {
		p.metrics.reconciliations.WithLabelValues("bind", "rejected").Inc()
		return fmt.Errorf("%s: bind actor lifecycle: %w", PluginType, err)
	}
	p.metrics.reconciliations.WithLabelValues("bind", "accepted").Inc()
	select {
	case p.triggers <- actor:
	default:
		p.metrics.reconciliations.WithLabelValues("trigger", "dropped").Inc()
	}
	return nil
}

func (p *Plugin) run(ctx context.Context) {
	defer func() {
		if err := p.reader.Close(); err != nil {
			log.FromContext(ctx).Error(err, "Failed to close Agent Substrate connection")
		}
	}()
	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case actor := <-p.triggers:
			callCtx, cancel := context.WithTimeout(ctx, p.timeout)
			err := p.reconciler.get(callCtx, actor)
			cancel()
			if err != nil {
				log.FromContext(ctx).Error(err, "Failed to reconcile Agent Substrate actor", "atespace", actor.Atespace, "actor", actor.ActorName)
			}
		case <-ticker.C:
			callCtx, cancel := context.WithTimeout(ctx, p.timeout)
			err := p.reconciler.list(callCtx)
			cancel()
			if err != nil {
				log.FromContext(ctx).Error(err, "Failed to list Agent Substrate actors")
			}
		}
	}
}
