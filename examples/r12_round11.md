# R12 joint experiment 11

**Hold release.** These are private opt-in profiles on a single TP2 pair of 910B2 devices. The SDK selects an explicit action with pinned inputs. No default or frozen build changed. The last full run still has three HLE failures, two 9B stability and utilization failures and no certified Intern-S2 4.1 reference. Only 9B 4.1 is deferred.

## HLE

At concurrency 16 and MTP2 the engine can reduce all 48 eligible greedy rows once in FP32, then gather target and bonus IDs while retaining native rejection. Unsupported metadata takes the original path. Sampled checks on both ranks detected no mismatch on identical logits. Different executions can generate different sequences. The checks ran inside the measurement interval.

| Model | Requests per arm | Completed tokens/s, B1 to trial | Estimated flow change before drain | First rank replay interval in ms | Correct | Capped |
|---|---:|---:|---:|---:|---:|---:|
| 35B | 48 | 935.24 → 963.52 | −0.16% | 41.271 → 41.166 | 13 → 12 | 25 → 22 |
| 9B | 48 | 934.20 → 978.90 | +1.54% | 32.079 → 30.928 | 7 → 7 | 17 → 13 |
| Intern-S2 | 200 | 868.31 → 890.48 | +1.22% | 42.036 → 42.160 | 27 → 27 | 11 → 17 |

35B and Intern-S2 use pinned controls. 9B ran both arms. Each completion rate includes drain and uses its own output count. Stream text re-tokenization is an estimate. Host launch intervals are not kernel times. The small screens cannot establish a twofold B0 speedup.

* 35B lost four cases and gained three. Two losses ended at the cap and both were also capped in the control. Long periodic suffixes fell from 24 to 21. The detector never stops generation.
* 9B gained and lost four cases each. The draft-to-target leg fell from 18.763 to 17.915 ms on rank zero.
* Intern-S2 reached 1.974216 times original B0. Regrading original B0 alongside the trial gave 36 versus 27 correct and two versus one unresolved. Eleven of sixteen losses were uncapped on both sides. The paired screen blocks throughput, accuracy and incomplete grading. The legacy tolerance flag is retained for audit only.

## 9B long contexts and C24

The 4096-row layout profile overlaps read-only key layout work with preprocessing and joins before state mutation. Retain all five windows. Throughput rose 1.99%. The slowest first-window TTFT fell from 24.576 to 23.889 s. Window sizes changed from 19 to 21, and the 19 common requests averaged 9.579 versus 10.509 s. P95 and P99 window ratios were 3.158 and 3.393, above two. Only 32 of 92 common outputs matched exactly.

A separate C24 FIFO prefill ramp raised mean core use from 79.70% to 80.48%. Its first window was 77.24%. P95 TTFT fell 48.22% while P99 time per output token rose 5.42%. The accompanying quality check changed from 145 to 143 correct out of 200. Neither profile is ready for promotion.

## Intern-S2 independent reference

Binding only the initial two admission counts in each observation restored 600 of 600 final sequences against the corresponding clean runs. No answer tokens were injected. The three native runs remain different from one another. Two emissions in the second run distributed the same final tokens differently. One post-stop launch in the third run had three scheduled rows and one padding row with no retained work. All physical waves remain accounted for.

Across 2,610 physical waves, 2,609 had retained rows. The new calibration covers 1,077 tensor-parallel cases, 2,143 attention geometries, 2,513 dense pairs and 171,600 grouped expert pairs. KV address checks found no out-of-range access in declared indices. They do not prove what payload the kernels read. The independent chain still needs state dependencies, physical KV reads and transfers, draft operations, exact collective ordering and overlap, nonlinear and sampling work, host delivery and end-to-end validation. No efficiency value is certified.
