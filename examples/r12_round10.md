# R12 joint screens, round 10

Experimental only. Hold all three profiles. RIDE selected isolated actions for a private engine launch. No change to production defaults or the original B0 path. Use the same TP2 and MTP2 geometry, BF16, and a 16-request HLE limit on two 910B2 devices. Only 9B section 4.1 is deferred. No cross-run promotion or release approval.

## HLE

Pack the TP2 draft score and token ID in a single FP32 collective with a fixed two-rank selection. Keep target verification in place. Two initial 35B attempts failed with device error 507035, including the revision without a dynamic index. The next revision bounds masked addresses before the input-reuse gather. Both ranks passed 11 shapes with 24 comparisons each. The revised 35B and Intern runs logged the bounded path and finished. The 9B logs establish draft selection only. These results do not prove a cause for the earlier failures.

| Model | Requests per arm | B1 to candidate output tokens/s | Estimated pre-drain change | Correct | Truncated |
|---|---:|---:|---:|---:|---:|
| 35B | 48 | 935.24 to 1001.29 | +0.003% | 13 to 11 | 25 to 29 |
| 9B | 48 | 878.89 to 938.19 | +1.79% | 8 to 8 | 10 to 13 |
| Intern-S2 | 200 | 868.31 to 874.44 | +1.27% | 27 to 30 | 11 to 13 |

Use completed output tokens including drain for rates. Retokenized pre-drain estimates and graph intervals are diagnostics. Rank 0 mean steady intervals in ms moved from 41.271 to 41.162, 32.357 to 32.306 and 42.036 to 41.740. Control and candidate output volumes differ by +13.50%, +15.73% and +4.12%. The first two pilots cannot establish a formal B0 ratio.

On 35B all four losses reached the candidate output limit. Three were newly truncated. On 9B three gains offset three losses. Intern-S2 reached 1.93864 times the original B0 rate, below 2. In a paired review of 200 responses B0 had 34 correct and the candidate 30. Five verdicts changed when rescoring the same B0 responses, including four previously unresolved cases. Keep the earlier results. Truncation overlap alone does not establish causality.

## 9B

The second seed for the 4096-row attention projection missed the 3% kernel screen. The 48-row FFN missed equality. Exclude both. In the mixed pilot use the separately checked 4096-row FFN path only, allowing the single running long prefill to use remaining budget while preserving decode. Retain all five 60-second windows.

* First-window TTFT P95 went from 24.576 to 21.302 s. With 19 versus 21 requests, the nearest rank changed from the maximum to the second slowest. P99 went from 24.576 to 24.071 s. P95 and P99 window ratios were 2.327 and 2.629, both above 2.
* 40 of 91 shared requests improved. Mean paired TTFT went from 6.476 to 7.086 s. The largest increase was 16.787 s. Only 32 shared outputs matched exactly. Full throughput rose from 77.73 to 78.81 tokens/s.
* The C24 FIFO action raised prefill credits from four to ten after first output. Keep the warmup, 300-second request window and drain. Mean AI Core went from 79.70% to 80.53%. First two windows were 76.37% and 79.87%. P95 TTFT fell 61.08% but P99 TPOT increased 5.54% and throughput fell 0.81%. The accompanying MMLU-Pro checks were 145 and 144 correct out of 200. Retain as experimental.

## Intern-S2

Three 200-request observations at 256 tokens per request after synchronized admission yielded 188, 174 and 173 pairwise exact repeats, yet only 27, 29 and 24 records matched the corresponding clean outputs. Restoring free-block order separately yielded 38, 46 and 42 repeats with 27, 26 and 26 clean matches. Declared attention blocks matched until and including the first input mismatch in the order trial. Actual device reads remain unverified. Neither observation is eligible for timing. Leave the independent end-to-end denominator unset.

## Reproduction scope

Use the companion RIDE examples and engine experiment directory on the same branch. The engine check_tail.review function binds grade receipts to clock and flow checks. RIDE r12_tail.paired_latency keeps full-window statistics separate from matched-request diagnostics. Private records remain outside the repositories. All comparisons are screens. A candidate still needs paired quality checks and full single-version qualification before promotion.
