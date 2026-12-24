# R12 joint trials, round 12

**Hold.** The last frozen build still has six open items. Only 9B 4.1 is deferred. These are controlled experiments on the same two devices. No candidate is enabled by default or qualified for release.

## Sustained generation

RIDE selects a private TP2 profile for greedy MTP2 with 16 active requests. For eligible 48-row batches the engine exchanges the local maximum and exact vocabulary index per row and resolves ties by rank. Native rejection stays in place. Unsupported shapes or sampling policies use the original path. Both ranks checked the winners and accepted IDs against the native computation on the same logits. These samples are inside the timed interval. They do not establish identical sequences between runs.

| Model | Requests per arm | Completed tokens/s from B1 to trial | Estimated flow before drain | Rank 0 replay interval in ms | Correct | Length cap |
|---|---:|---:|---:|---:|---:|---:|
| 35B | 48 | 935.24 → 880.10 | +1.86% | 41.27 → 40.50 | 13 → 13 | 25 → 19 |
| 9B | 48 | 907.83 → 877.72 | −7.88% | 31.08 → 33.16 | 6 → 5 | 16 → 11 |
| Intern-S2 | 200 | 868.31 → 903.48 | +4.14% | 42.04 → 40.94 | 27 → 27 | 11 → 15 |

Rates use completed output tokens over the whole phase. Flow before drain uses re-tokenized text. Intervals come from host replay records. The 48-case screens do not establish B0 speedups. The 35B trial gained three correct answers and lost three. One loss was newly capped and one additional grade was unresolved. The 9B trial lost one net correct answer. Reject both profiles for promotion.

Intern-S2 reached 2.003018× against the preserved 451.057 tokens/s B0. The shared judge scored B0 at 36 correct with two unresolved and the trial at 27 with none unresolved. Of 17 losses, 13 were uncapped on both sides. The throughput screen alone passed. Keep the accuracy and incomplete grading blocks. The initial runner rejected an interleaved two-worker line after grading. Both check markers at step 8 were recovered from the original paired line and independently checked at 1024, 5120 and 7168. New workers emit single-write records.

## Dense context and admission

A first attempt targeted a gated RMS operation restricted to MoE. All 96 requests remain a failed activation. The next attempt rejected the generic SDK source hash before serving. The final trial binds the model overlay shared with the control. It routes the owned 4096-row dense restore into the contiguous custom-op destination while preserving zero initialization and normalization. The mixed prefill schedule and FFN path remain enabled.

All five 60-second windows were retained. Output rate rose from 77.73 to 79.79 tokens/s. First-window maximum fell from 24.576 to 23.837 seconds. The first windows contained 19 and 21 requests. Only 10 of the 19 common requests improved and mean TTFT increased from 9.579 to 10.750 seconds. P95 and P99 window ratios were 2.851 and 2.927 against a limit of 2. Only 32 of 92 common output digests matched. This does not establish accuracy. The API handler reported an engine shutdown error after the completed workload. The process group exited and both devices were idle.

The separate C24 repeat preserved the admission cap and allowed 4 to 12 prefill credits. Successful requests went from 393 to 388 with zero failures. P95 TTFT fell from 9.956 to 4.808 seconds, but P95 time per output token increased 8.69% and throughput fell 0.73%. Mean utilization was 79.90%, with 75.07% in the first window. MMLU rose from 145 to 148 correct out of 200. The prior utilization improvement did not repeat reliably.

## Reference accounting

The retained GDN audit linked 170,499 state dependencies including 474 page transitions. Two independent diagnostic captures each reproduced 600 of 600 original final B0 sequences. A first reconstruction linked 56,774 verification rows and 96,624 retained draft tokens. It checked 148,777,476 logical prefix positions. The matrix counts are provisional and omit scalar work, physical traffic and synchronization.

A second capture bound the actual host length lists before and after each merged call and checked the fused attention parameters on both ranks. In 11,553 of 57,794 producer rows the second step's length exceeded the selected prefix by one or two positions. The second draft was retained on 7,471 affected rows. Of 16,830 excess positions, 10,942 had no observed prior write, 5,277 belonged to a first-step suffix and 611 last belonged to another request. Of the latter, 409 were associated with retained second drafts. These are address history and length observations. They do not prove consumption of any prior value or a causal effect on accuracy. The independent closure rejected all three rounds. No B0 changes, certified end-to-end reference, efficiency percentage or new rollback claim.

The experiment records preserve unsuccessful launches and the host resource tracker warning. The final software suite passed 182 tests with one skip, both CLI checks and the package build. Software validation is separate from device acceptance.
