# Topology 2 one-EPP kind gate

This overlay validates one EPP with authenticated Agent Substrate actor
identity, authoritative `GetActor`/`ListActors` reconciliation, ThunderAgent
accounting, and vLLM's automatic 24 GiB CPU KV tier.

## Fixed inputs

- Router image: `localhost/llm-d-router-epp:topology2`, built from this checkout.
- vLLM image: `docker.io/vllm/vllm-openai:v0.26.0`, matching the llm-d
  tiered-prefix-cache release precedent.
- Model: `Qwen/Qwen3-0.6B` on one NVIDIA GPU.
- Namespace and atespace: `topology2`.
- One EPP and one model-server replica.

The EPP configuration is committed in `values.yaml`. Credentials are not:
Kubernetes projects a rotating pod-identity credential bundle and the live
service-DNS trust bundle into read-only volumes.
The actor-to-session lifecycle index is explicitly bounded at 100,000
bindings; a new binding fails closed at that limit.

## Preconditions

1. A kind cluster whose worker exposes one NVIDIA GPU and at least 48 GiB RAM.
2. Agent Substrate installed in `ate-system`, including its pod-certificate
   signers and `ate-api` Service.
3. Gateway API Inference Extension CRDs installed.
4. `kubectl ate` installed and an operator principal able to manage the test
   atespace access policy.
5. A trusted ingress that strips the three
   `x-llm-d-agent-substrate-*` headers, verifies the actor JWT, and injects the
   verified atespace, actor name, and actor UID. Direct callers must never be
   permitted to assert those headers.

## Install

```sh
kubectl create namespace topology2
kubectl label namespace topology2 ate.dev/api-access=true
kubectl ate create atespace topology2
kubectl ate create access-policy --atespace topology2 \
  --filename test/e2e/topology2-kind/access-policy.yaml

docker build -f Dockerfile.epp \
  -t localhost/llm-d-router-epp:topology2 .
kind load docker-image localhost/llm-d-router-epp:topology2

kubectl apply -n topology2 \
  -f test/e2e/topology2-kind/modelserver.yaml
helm dependency build --skip-refresh \
  config/charts/llm-d-router-standalone
helm upgrade --install topology2 \
  config/charts/llm-d-router-standalone \
  --namespace topology2 \
  --values test/e2e/topology2-kind/values.yaml \
  --wait --timeout 20m
```

## Gate assertions

The gate passes only when all of the following are observed:

1. Exactly one EPP and one vLLM pod are Ready.
2. A verified actor request creates one derived Thunder session; equal client
   session IDs from different actor UIDs produce different derived keys.
3. `RUNNING` or `RESUMING` marks the session active.
4. `SUSPENDED` marks a quiescent session immediately reclaimable without
   bypassing in-flight protection.
5. `CRASHED`, `DELETING`, `NotFound`, or actor-name reuse with a different UID
   releases the old accounting entry.
6. A soft `ListActors` omission is confirmed through `GetActor` and does not
   release a still-existing actor.
7. EPP restart reconnects and resumes authoritative reconciliation after the
   next authenticated request.
8. `vllm:kv_offload_config_info` reports a nonzero CPU tier, and repeated
   pressure produces nonzero CPU store/load byte counters.
9. Requests with partial actor identity headers fail closed; the trusted
   ingress rejects or overwrites caller-supplied complete identity headers.

Do not use this overlay on a CPU-only kind cluster: such a run can validate
the control-plane sequence with a simulator, but it cannot validate vLLM's
GPU-to-CPU `OffloadingConnector`.

