# #5330 CPU-tier architecture protocol

## Question

Can a decision-time parked-session signal plus observed storage contention reduce CPU-tier storage reads compared with ordinary LRU, without unacceptable read cost for returning or competing sessions?

## Reference evidence

[Cong and Capri's T2.1 report](https://docs.google.com/document/d/1fJss0imaufgK-rHB7bwx5btyCK3jflFUx6km85H5JgA) reports a single-run 31.7% reduction in R12 tiering reads with sequential arms. The [reference configuration](t21_r12_reference.json) records the reported 240 sessions, 220 concurrent sessions, eight-round limit, 110,000-token prompt limit, pause scale 2, 120-second pause cap, and configured 300 GiB CPU tier. Its SHA-256 is `667351f3f653c4c1501620144bde1085373f2c32b4c1d68438710edd08b39563`. Exact R12 IDs, preparation code, run artifacts, and experimental engine source remain unavailable to this study. A new public selection must not be called an R12 reproduction.

The report tested unconditional demotion. Its suggested 85–90% occupancy gate has no direct paired result in that report. R6 reached 100% peak residency despite 80% mean residency, so the CPU study must measure completed storage reads and evictions over time rather than treat a fullness sample as proof of sustained contention.

## Evidence gate

Freeze a complete-trace Weka high-pressure selection and a TraceLab v0.0.2 low-pressure control from pinned public sources before policy comparison. Record exact selected IDs, exclusion of previously inspected IDs, source and selector checksums, native arrivals and subagent timing, prefix mapping, capacities, initial tier state, and seeds. TraceLab data is credited to the [SyFI Lab, University of Washington](https://tracelab.cs.washington.edu) under its [dataset license](https://github.com/uw-syfi/TraceLab/blob/main/LICENSE-DATASET.md).

Compare ordinary LRU, an identical lease without invalidate, and that lease plus a candidate action under identical arrivals and empty initial tiers. The candidate may use only observations available at its decision timestamp. Weka request completion is a documented park proxy, not a runtime park signal. Record completed filesystem-tier read and write bytes, evictions, action eligibility, return and competing-session read harm, lease and shared-prefix correctness, completed turns, and errors. A CPU screen may reject or nominate a candidate for a separate live trial; it cannot establish NVMe device bytes, GPU movement, routing impact, or resumed-turn TTFT.

A live trial remains blocked until a candidate clears its frozen CPU gate and an observed park signal, request-free action route, exact engine build, deployment, trace schedule, reset procedure, and numeric thresholds are confirmed.
