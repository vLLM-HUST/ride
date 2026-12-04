# Production release checkpoint

Contract commit 35d7005. Candidate Core 0.3.5rc1. Resume in this checkout. Check ACCEPTANCE.sha256 and candidate-lock.json before new measurements.

| Gate | Work in progress / next independent check |
| --- | --- |
| P1 | Authenticated conditional management and durable action replay. Revalidate identities, conflict refusal and crash recovery on the release candidate. |
| P2 | Check owner/workspace/runtime identity, install locked release, run persistent lifecycle, upgrade and rollback, scoped cleanup. |
| P3 | Single HTTP ingress, baseline versus routing candidate, dual model stream and cancellation probes, calibrated 1/2/4 capacity. |
| P4 | Real Program admission, bounded KV effect with source/destination readback or exclusive invalidation, capacity actions and external package lifecycle. |
| P5 | Capture mixed open-loop trace and non-empty traffic around each injected fault, reconcile all requests and resource state. |
| P6 | Freeze numeric load manifest from independent calibration before formal runs. Run identical arms three times in interleaved order. |
| P7 | Verify scoped read-only diagnostics and alerts on failure and recovery. |
| P8 | Build external wheel from public SDK in clean environment, validate package/actor and genuine model response. |
| P9 | Independent full chain from clean install to fresh authorized persistent endpoint. Tag only after all mandatory checks pass. |

Historical formal input, raw requests and replica logs reside in acceptance/framework-v01. Preserve failed attempts. Append commands, exit codes, digests and gate-specific limitations to EVIDENCE.json. Do not reuse old run IDs or rebind token files from a prior run.
