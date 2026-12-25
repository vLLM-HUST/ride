# R12 joint trial 15

**Hold release.** The original six blockers remain. Only 9B section 4.1 is deferred. These private screens ran serially on the same pair of Ascend 910B2 devices. No change to production defaults, the immutable archive, service installation, thresholds or release permissions.

## HLE

TP2, MTP2 and 16 concurrent requests. Rates include drain and each arm's own output count. Compare Qwen candidates with the corresponding B1 control on the fixed first 48. Intern-S2 uses 200 cases with both arms graded by the same running judge.

| Trial | Output tokens/s | Correct | Gained / lost | Truncated |
|---|---:|---:|---:|---:|
| 35B bounded draft and native greedy rows | 935.24 → 950.61 | 13 → 9 | 2 / 6 | 25 → 25 |
| 9B draft selector and native greedy rows | 968.99 → 928.98 | 9 → 4 | 1 / 6 | 17 → 15 |
| Intern-S2 isolated draft KV with FP32 expert reduction vs B0 | 451.06 → 872.81 | 37 → 31 | 9 / 15 | 15 → 14 |

All three candidates fail quality. The 35B bounded gather was observed on both ranks. Both Qwen pilots matched greedy token IDs at sampled identical-input checks. These checks cannot guarantee identical generations. Intern-S2 received FP32 weights directly on both ranks. The supplemental BF16 renormalization did not activate. Both isolation markers were present. The observed ratio is 1.93504 and both arms had two unresolved grades. Twelve losses occurred with neither arm truncated. B0 scores changed from 35 to 37 on a new judge pass. The solver and judge both logged EngineDeadError during shutdown after their engine managers stopped. Retain both records. See the separate [entry analysis](r12_origins15.md) for the independent arithmetic and timing limits.

## 9B

Only grant early completion to a resident prompt if it fits after all decode obligations, at most once per three steps. The first 32K window had 19 vs 21 requests. Peak latency fell from 24.576 to 23.846 s. Among 19 matched first-window requests, nine improved and the largest increase was 7.620 s. P95 and P99 max/min ratios of 2.651 and 2.805 both fail.

C24 kept 24 FIFO streams, six initial prefill credits, one credit per active decode, and a cap of eleven. Mean utilization reached 81.38% with all five windows above 80%. P95 first token fell from 9.956 to 4.484 s. P99 first token and P99 per-token latency rose 2.58% and 3.14%. Retain this experimental schedule for follow-up only. The independent MMLU phase preceded C24 warmup in both runs. All 200 requests matched, 23 answers gained a correct grade and 25 lost one. This violates the quality requirement without establishing a causal effect of the later intervention.

The offline verifier checked 169 experiment files, 77 origin files, pre-C24 pairs and prior controls. The manifest digests are `a23e3b9ab9299485964d14ecc79ca42a2a23c39247a1b5d193fc720a3255b405` and `bf7872a0c88bef66b0cdf1352390299f764a89c04e4c7105d289484ce969b0f4`. No new freeze, clean installation, full acceptance campaign or rollback.
