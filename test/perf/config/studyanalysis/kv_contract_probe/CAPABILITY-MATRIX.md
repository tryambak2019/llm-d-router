# Issue 5331 serving capability matrix

Version: 1
Router probe branch: `issue-5331-independent-engine`
Router base: `9af672e29aaf9f2d3d56ee301cadd74a8bdd1b14`
Candidate vLLM source commit: `770a0d5eab903ce8c34f7fd24334cb190dabae94`

No serving image digest, model/tokenizer revisions, connector configuration, GPU fixture, or reset procedure is pinned. Every serving capability is **unrun**. The candidate source commit identifies code to inspect; it is not a tested build. The [fixture probe](probe.py) sends loopback HTTP JSON. The [AsyncLLM driver](async_llm_probe.py) constructs request-bound hints for `AsyncLLM.generate`; its fake-engine tests establish argument delivery only. No real engine run or action observation exists.

| Capability | Required transport and timing | Required evidence | Status |
| --- | --- | --- | --- |
| Request-bound retain | `AsyncLLM.generate` or gRPC `GenerateRequest`; hint accompanies inference | Lease creation, expiry, request output, tier counters | Unrun |
| Request-bound invalidate | Same inference transport; hint arrives with a request | Exact lease target, idempotency, sibling lease behavior | Unrun |
| Idle demotion | Authenticated control action while the session has no inference request | Live lease, durable storage copy before action, CPU invalidation completion, storage reload bytes and correct resumed output | Unrun |
| Shared and partial prefixes | Exact tested action transport, multiple sessions and chunk boundaries | Sibling hit safety, partial/multichunk correctness, tier source | Unrun |
| Duplicate, expired, and return-race actions | Exact tested action transport with controlled ordering | Defined response and lease state for duplicate/expired control; correct output when return overlaps action | Unrun |
| Pre-return promotion | Authenticated request-free control before the returning inference request exists | Storage-to-CPU bytes and completion before return, CPU hit on return, competing-request latency | Unrun |

A request-bound hint cannot establish idle demotion. A hint carried by the returning request cannot establish pre-return promotion. The open generic connector RPC supplies transport only if the pinned connector build implements the action. Record unsupported on a tested build with a missing route; keep unrun until that build and route are actually probed.

## Fixture record required for a live run

Pin the engine source and patch commits, image digest, connector configuration SHA-256, model and tokenizer revisions, platform, endpoint route and payload schema, synthetic prompts, case manifest SHA-256, reset script SHA-256, and output report SHA-256. Save the full control/inference transcript, tier counters, lease state, storage-copy observation, output checksums, and action ordering. Use a separate deployed gateway target for p99 overhead or policy measurements.
