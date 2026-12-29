# #5330 official CPU-tier reproducibility screen

## Result

The [frozen protocol](protocol.json) completed 24 paired CPU-tier cells and 5,103 simulated turns across B0, B1, and C, with zero runner errors. The [decision](decision.json) is **inconclusive**: ordinary LRU recorded zero storage reads in two of four Weka draws, and C took no invalidate actions in any Weka draw. The action's benefit and harm cannot be estimated from this screen. No Phase 2 trial is nominated.

| Weka draw | LRU read bytes | LRU evictions | Lease-only read bytes | C actions |
| --- | ---: | ---: | ---: | ---: |
| 0 | 278,528 | 563 | 299,008 | 0 |
| 1 | 0 | 259 | 0 | 0 |
| 2 | 0 | 167 | 0 | 0 |
| 3 | 815,104 | 1,915 | 1,142,784 | 0 |

These eight Weka traces and eight TraceLab sessions were used in an earlier local screen. This run verifies the self-contained implementation and reproduces its measured fields; it is **not an independent validation draw**. The [audit](audit.json) pins the branch's source, selection, protocol, and output checksums. Raw [aggregates](aggregates.jsonl), [actions](actions.jsonl), and [compressed per-turn rows](turns.jsonl.gz) are retained. Decompress the per-turn file with `gzip -dc` for the analyzer.

## Independent followup

The [source-only followup selection](followup/selection.json) excluded all inspected traces and sessions before its paired comparison. Its [protocol](followup/protocol.json) fixed a decision-time pressure rule, capacity, and margins after exploratory qualification. The [followup result](followup/README.md) completed 24 cells and 3,441 simulated turns with zero runner errors. C acted in two Weka draws and increased storage reads versus both B0 and B1 in each. The other two Weka draws lacked the required pressure or action coverage. The frozen decision is **inconclusive** and nominates no live trial.

## Inputs and rule

The primary [Weka manifest](weka_selection.json) selects whole traces from [SemiAnalysis CC Traces - Weka](https://huggingface.co/datasets/semianalysisai/cc-traces-weka-062126-256k), revision `8fecd2fc56694469f758f0afbbb6335ad3043740`, source SHA-256 `e39cd2ff3eba21d4a3664be51da743ac3d2149a1933898cafc7bfeac8147eeef`, Apache-2.0. The source-only [selector](public_selection.py) requires 20–1,000 model requests, a maximum prompt of at least 100,000 tokens, and last completion by 360,000 source seconds. The [TraceLab manifest](tracelab_selection.json) uses v0.0.2, source SHA-256 `11ce51ec0a25e3d1d95b025bca2f7d1647e47571eb7cc968acd5fc64d4b4fb65`. Credit: [TraceLab, SyFI Lab, University of Washington](https://tracelab.cs.washington.edu), under its [dataset license](https://github.com/uw-syfi/TraceLab/blob/main/LICENSE-DATASET.md).

The [ID-only exclusion input](exclusion_ids.json) contains all previously inspected or selected Weka IDs and pseudonymized TraceLab session hashes. It has no dependency on earlier manifests or protocols. The selector code commit is `be810272c`; selection commit `037366631`; corrected protocol commit `1882f4b00`. Each preceded this completed run. The protocol pins exact selected IDs through manifest hashes, native arrival and prefix schedules, source revisions and checksums, the official `vllm-project/vllm` commit `32a5b8bc8b30fc18d3874560309a08ce29b8eaa0` and manager file hashes, capacity, empty initial state, code hashes, and decision margins.

The [runner](paired_cpu_screen.py) uses the pinned official CPU and filesystem-tier managers under identical arrivals and fresh empty tiers per arm. B0 is ordinary LRU. B1 issues a 60-second retain lease with no invalidate. C issues the same lease and schedules an invalidate five source seconds after completion only if there has been no return and each of the preceding two 30-second windows contains at least 4,096 completed tier-read bytes and one CPU eviction. The action also requires a live lease, durable filesystem copy, and budget. Weka capacity is 128 synthetic 4,096-byte chunks; TraceLab uses 1,024. These experiment units do not represent deployed GLM-5.2 KV bytes. No policy threshold was changed after inspecting the selected traces.

## Scope

Weka request completion is a park proxy. The manager-level completion event does not establish a runtime park signal or live request-free action route. GPU movement, routing, device-level NVMe bytes, and resumed-turn TTFT were not measured. Neither selection reproduces Cong and Capri's R12 configuration or exact sessions. A new policy decision requires independent baseline storage pressure and candidate action coverage. A live trial also requires the verified signal, action route, engine, deployment, reset procedure, and numeric thresholds.
