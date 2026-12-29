# #5330 independent CPU-tier followup

## Decision

The [frozen protocol](protocol.json) completed 24 paired cells and 3,441 simulated turns with zero runner errors. The [decision](decision.json) is **inconclusive** because Weka draws 2 and 3 did not meet the pressure and action coverage gate. C increased storage reads versus B0 and B1 in both draws where it acted. No live trial is nominated.

| Weka draw | B0 read bytes | B1 read bytes | C read bytes | C actions |
| --- | ---: | ---: | ---: | ---: |
| 0 | 409,600 | 1,110,016 | 2,805,760 | 8 |
| 1 | 372,736 | 372,736 | 1,572,864 | 4 |
| 2 | 0 | 0 | 0 | 0 |
| 3 | 208,896 | 208,896 | 208,896 | 0 |

The four TraceLab control draws had zero storage reads and zero actions in every arm. First returns within one second of an action accumulated 454,656 additional read bytes versus B1; this is a descriptive harm measure. The [audit](audit.json) pins the selection, protocol, source code, and output checksums. The [aggregates](aggregates.jsonl), [actions](actions.jsonl), and [compressed per-turn rows](turns.jsonl.gz) support review of the measured fields. Scheduler wait and recommit counts can vary with asynchronous I/O completion; the storage-byte totals, eviction totals, action counts, and decision were reproduced with the portable runner.

## Selection and rule

The [source-only selector](freeze_holdout.py) excludes every inspected or selected whole Weka trace and pseudonymized TraceLab session in [exposure.json](exposure.json). The three exploratory Weka traces are included in that exclusion. The [selection](selection.json) uses the pinned public source files, source metadata, and a fixed SHA-256 ordering seed. Its eight Weka traces and eight TraceLab sessions were not used for exploratory policy qualification. The selector chose complete traces and sessions without inspecting their tier outcomes.

The exploratory qualification found that LRU reads and evictions can occur without a parked session having recent pressure at its decision timer. A separate exploratory trace produced 98,304 B0 read bytes and 319 evictions. Two decision timers had a read and eviction in the preceding 60 seconds, while none met the two-half-window rule. A one-window rule caused two manager-level actions and 565,248 C read bytes on that exploratory trace. That input was excluded from the holdout.

The protocol fixes 128 synthetic 4,096-byte CPU chunks for Weka, 1,024 for TraceLab, a 60-second retain lease, a five-second decision delay, and a single 60-second pressure window requiring at least 4,096 completed tier-read bytes and one CPU eviction. An action also requires no return, a live lease, a durable filesystem copy, and budget. The frozen coverage gate requires reads and evictions in every Weka B0 draw and an action in every Weka C draw. The read-reduction margin is five percent versus both B0 and B1, with write and other-session read guards in the protocol. The protocol pins the official `vllm-project/vllm` source commit `32a5b8bc8b30fc18d3874560309a08ce29b8eaa0` through the manager driver and file hashes.

The [runner](run_screen.py) accepts the Weka source, TraceLab source, and pinned vLLM source as command-line inputs. The [analyzer](analyze_screen.py) checks paired requests and applies the frozen coverage gate. The public Weka and TraceLab source identities, checksums, licenses, and attribution are recorded in the parent [study README](../README.md).

## Scope

Weka completion is a park proxy. The CPU manager screen does not verify a live park signal, a request-free action route, deployed NVMe bytes, or resumed-turn TTFT. Its synthetic chunk size does not represent deployed model KV bytes. This selection does not reproduce the R12 configuration or exact sessions. A live trial requires a CPU nominee, observed park signal, verified action route, pinned engine and deployment, trace inputs, reset procedure, and numeric thresholds.
