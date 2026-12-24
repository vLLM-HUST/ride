# R12 round 13 · Private device trials

Hold release. These are opt-in diagnostics on the same two Ascend 910B2 cards with TP2 and MTP2. No runtime default changes. The prior frozen candidate still has six formal blockers. Only 9B 4.1 is deferred.

## Intern-S2

The original replay observer reproduced all 600 final sequences across three repetitions of 200 requests. It made disjoint per-request KV copies for second-pass FIA. On rows with excess positions the unmodified copies reproduced live outputs exactly. Perturbing V on the copies changed at least one rank at 16,824 of 16,830 positions, including all 611 with a recorded writer from another request. Capping the natural KV length changed 8,496 of 11,553 extended rows, including 5,458 with a retained second draft. Neither effect measures task accuracy. The original length planes fail canonical draft closure.

Two separate interventions used the same case plan, with all timing and baseline credit disabled.

* Selected prefix plus two fixed the second-pass logical extent. Physical ownership failed for 85, 85 and 270 prefix positions. There were 354 occurrences on necessary full-query paths. Incomplete prefills sent discarded draft writes across a page boundary at position 1024.
* A private fork of the eager MTP cache gave discarded, page-crossing writes dedicated scratch blocks. Each rank allocated 1,910,505,472 additional bytes for this probe. Eighteen rows across three rounds used those blocks. All 177,762,360 observed causal prefix positions matched their recorded writer and position. The same case plan produced 599/600 identical sequences compared with the length-only run. In repetition three the first changed draft was on wave 388 after the cross-request write on wave 379. Retained output differed on wave 389. Both interventions reproduced only 152/600 original final sequences.

Independent matrix counts for the corrected MTP subgraph agreed with the third-party source calculation. They cannot certify the original B0 or supply full-model work, calibrated synchronized reference execution, held-out whole-chain validation or independent review. No 4.1 percentage is issued. The private cache fork has no deployment authorization.

## HLE screening

All three candidates are rejected for accuracy. Completed tokens per second include drain. B1 is the matched solver control.

| Model | Cases | B1 to trial tokens/s | Correct | Trial unresolved |
|---|---:|---:|---:|---:|
| 35B | 48 | 935.24 to 959.47 | 13 to 11 | 1 |
| 9B | 48 | 954.02 to 878.61 | 6 to 4 | 0 |
| Intern-S2 | 200 | 868.31 to 868.20 | 27 to 23 | 0 |

The two MoE trials used a BF16 replicated gate before FP32 routing. The dense trial gathered per-shard winners along the leading dimension. Each retained the original rejection sampler. Intern-S2 scored 23 against 35 correct and two unresolved on the regraded original B0. Its measured 1.924824× ratio also missed 2×.

## 9B

The 32K burst policy prioritized a resident prefill in one of six steps while preserving decode and short-tail priority. The peak first-window TTFT fell from 24.576 to 23.956 seconds. The worst/best TTFT P95 and P99 ratios were 2.312 and 2.666, both above 2. Hold this policy.

With six FIFO prefill credits growing by one per active decode to twelve under a 24-stream limit, utilization averaged 80.95% and 81.01%. The initial windows were 79.28% and 79.74%. MMLU scores were 148 and 145 out of 200 against 145. Output throughput improved by 1.76% and 1.56%, with P95 time per token up 2.13% and 1.21%. Keep the profile experimental.

The private evidence manifest SHA-256 is `44def6ac0faef61c47ddea6bec24cfe87f4697fd49fdfa9e5fa4bd871ffbe1b9`. Both cards returned idle. No new freeze, release install, formal sequence or rollback occurred.
