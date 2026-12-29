# Issue 5331 actor lifecycle source assessment

Assessment date: 2026-12-29. This is a source and contract assessment, not a
router receiver or a production event stream.

## Candidate authoritative producer

Agent Substrate `ateapi` owns the actor state machine. Its documented
`ate.actor.state_changed` OTLP log is emitted after a committed state transition
and carries `ate.atespace`, `ate.actor.name`, `ate.actor.uid`,
`ate.actor.operation.name`, and `ate.actor.state`. A separate
`ate.actor.crashed` event reports a committed crash. The actor UID identifies
one actor incarnation even if an atespace and actor name are reused.

Sources:

- [Agent Substrate observability guide](https://github.com/agent-substrate/substrate/blob/main/docs/guides/observability.md)
- [Agent Substrate actor identity and state guide](https://learn.agentsubstrate.dev/concepts/actor/)
- [llm-d lifecycle proposal #3175](https://github.com/llm-d/llm-d/issues/3175)

The documented log is evidence of committed state. It is not the signed JSON
event in `runtime_signal_test.go`. The observability guide says records can be
lost and directs consumers to query the control plane for current state. OTLP
resource attributes alone do not authenticate a producer to the router.

## Mapping to the test-only fixture

| Fixture field or rule | Candidate source | Contract work required |
| --- | --- | --- |
| `tenant`, `actor` | `ate.atespace`, `ate.actor.name` | Verify the authenticated request identity uses the same session root. |
| `actorGeneration` | `ate.actor.uid` | Change the fixture's numeric generation or define a stable mapping. A UID is not an ordered integer generation. |
| `eventRevision` | ateapi actor record version | Prove the committed version is available on each delivered event; the documented log example does not include it. |
| `suspended` | Committed `ACTOR_STATE_SUSPENDED` | Distinguish create from suspend with `ate.actor.operation.name`; a new actor is born suspended. |
| `resuming` | Committed `ACTOR_STATE_RESUMING` | Define the earliest safe prefetch window and expiry. |
| `terminal` | Completed delete event | Decide whether crash is terminal; Agent Substrate also supports revert from `CRASHED`. Do not equate every crash with final deletion. |
| `model`, `engine` | llm-d session placement | Prove the actor maps to the same model and live engine before any action. These fields are not supplied by actor state logs. |
| `sourceRevision`, `observedAt`, `expiresAt` | Source build, commit time, delivery policy | Pin the producer build and specify clock, age bound, and expiry. |
| Ed25519 signature | Test fixture only | Define an authenticated transport or a trusted bridge that signs exactly the versioned payload. |

## Receiver prerequisites

1. Pin the Agent Substrate build and show the committed state and version in a
   captured producer event. Define delivery from ateapi or a trusted bridge to
   the router, with authentication, tenant authorization, replay behavior, and
   an explicit source revision. A log collector subscription alone does not
   establish these guarantees.
2. Define a current-state query keyed by atespace, actor name, and UID. Query
   on startup, after a stream gap, and before acting on stale state. Define how
   deletion is reconciled when the actor record no longer exists.
3. Define a router-owned mapping from authenticated actor identity to the
   selected model, session, and engine instance. Reject mismatches, old UIDs,
   old revisions, duplicates, and events past their age bound.
4. Demonstrate create, suspend, resume, delete, recreation under the same name,
   duplicate delivery, a lost event, and consumer restart against the real
   producer and reconciliation query. Measure delivery age and deployed-gateway
   p99 separately from the local observer benchmark.

Until these are verified, the production observer remains read-only and every
proposed engine action remains suppressed. Tool start and inference-request
completion do not establish an actor state transition.
