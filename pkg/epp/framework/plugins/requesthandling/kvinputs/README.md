# KV input observer for issue 5331

`kv-input-observer` is an opt-in PreRequest plugin. It checks whether the
selected primary or prefill endpoint has a fresh CPU KV residency scalar for
an identified session. It records a bounded outcome and local observation
duration. It does not compute pressure, predict pause duration, choose a tier
action, attach KV hints, change the selected endpoint, or contact an engine.

Configure `agent-identity` before this plugin and map the deployed engine's
CPU residency gauge to a custom scalar key through the core metrics extractor.
The pinned vLLM source used in the #5330 CPU screen exposes
`vllm:kv_offload_cpu_cache_resident_perc` as a 0-to-1 gauge. Confirm the
metric on the deployed build before configuring it. Example parameters:

```json
{"cpuScalarKey":"cpu_kv_resident_fraction","profileStage":"prefill","maxAgeSeconds":5}
```

The observer reports missing identity, target, sample, stale or invalid sample,
and usable sample. The result label comes from that fixed set. No session ID,
tenant, prompt, or endpoint identifier is exported. A fresh occupancy sample
does not establish eviction pressure. The current #5330 CPU comparison was
inconclusive and nominated no mutating policy. No would-act or live KV action
is implemented here.

Run `go test ./pkg/epp/framework/plugins/requesthandling/kvinputs` and its
benchmark for local cost. These tests exercise in-process behavior. A deployed
gateway comparison requires a real KV metric source and representative traffic;
no deployed overhead bound is claimed here.

## Actor lifecycle fixture contract

[LIFECYCLE-SOURCE.md](LIFECYCLE-SOURCE.md) identifies Agent Substrate `ateapi`
as a candidate authoritative producer of committed actor state transitions.
Its documented OTLP event is not the signed JSON fixture below. The source
assessment records the identity, version, delivery, authentication, ownership,
and reconciliation gaps that remain before a router receiver can be added.

`runtime_signal_test.go` defines a version 1 **test-only** event for a future
authoritative runtime. The fixture fields are source and source revision,
tenant, actor, target model, engine, actor generation, ordered event revision,
state (`suspended`, `resuming`, or `terminal`), observation time, and expiry.
Tests verify an Ed25519 signature over the exact JSON payload and reject absent
keys, wrong scope, stale events, duplicate revisions, older generations, and
unsupported versions.

This fixture does not add a receiver, producer, request attribute, action
decision, or runtime integration. The observer continues to classify CPU
samples only. A future delivery contract must specify producer authentication,
transport, missed-event reconciliation, session ownership, and how an actor
maps to the selected engine. Every proposed KV action remains suppressed while
that contract is absent. [Agent Substrate issue #3175](https://github.com/llm-d/llm-d/issues/3175)
proposes actor lifecycle states but has not supplied this router event path.
An actor suspension is a distinct claim from tool start or inference-request
completion.
