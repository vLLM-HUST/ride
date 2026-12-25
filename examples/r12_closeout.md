# R12 control-plane closeout and replica preflight

Use stable R11 for the [next test](https://github.com/vLLM-HUST/vllm-hust-engine/issues/124). R12 remains held. The scripts here have no production defaults or release authority.

## Single-instance limits

The current 9B C16 BF16 TP2 MTP2 comparison used 200 requests per arm. Completion rates were 824.06 and 1304.29 tokens/s. The target is 1648.13. For the same B1 output, save 271.77 seconds out of 1302.66. The previous pair measured 1.53749×, the new pair 1.58275×. Each ratio uses its own B0. The latter lost two correct answers and had four fewer length stops.

[Capacity screening](r12_capacity.py) uses three separate counterfactuals.

* Holding each observed request service time fixed while filling every vacant slot yields at most 1.69834×.
* At the observed mean 30.52 ms between steady full-width target replays, even 16 × 3 tokens per cycle implies about 1.91×. The empirical acceptance length is 2.700 tokens. At that length the mean cycle would have to reach 26.21 ms before allowing for drain.
* These bounds depend on measured behavior. Changing the engine can move them. Stop occupancy-only tuning on this workload.

Retain the 6-to-11 prefill budget from [trial 15](r12_round15.md) as an opt-in C24 experiment. Time-weighted utilization improved from 79.70% to 81.38% and TTFT P95 fell from 9.956 to 4.484 seconds. Both TTFT and TPOT P99 regressed. Keep all five windows. The 32K P95/P99 ratios of 2.651 and 2.805 exceed 2. No credit transfers across versions or workloads.

## Offline exercise

Set PYTHONPATH to the repository's src directory. Run `python -B examples/r12_replica_check.py trace.json` with 200 unique [opaque ID, start, end, prompt token count] rows. The replay tests two CPU child processes, using the original enqueue and completion order. At a tie it consults the local Inflight guard. It does not start Ray, load weights or measure inference.

On the fresh B1 trace all 200 requests completed in each scenario. The steady split was 96 / 104. When B stopped taking work after 50 admissions, emptied and resumed after 100 admissions, the split was 117 / 83. Neither run triggered a guard override. A separate synthetic skew test exercises that branch. The next test needs four reserved devices for two independent TP2 replicas. Measure real queue delays, failure recovery, precision and throughput there.
