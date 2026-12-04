# RIDE internal production profile

The supported release target is one team-owned Linux x86_64 workspace, Ray 2.60.0, the locked vLLM-HUST integration, NVIDIA RTX A6000 and local Qwen model files. The engineering preview ran Qwen2.5-0.5B-Instruct. Two model identities, four GPUs and an isolated failure-injection allocation are required for release qualification. Candidate package hashes are in candidate-lock.json. The earlier GPU trial hashes remain in ../acceptance/framework-v01/release.json. Technical support for other hardware and the original NPU qualification remain unverified.

Serve owns inference, replicas and request-level draining. RIDE owns programmable actions and Mod Jobs. Model service must be usable with optimization policies off. Active cache invalidation is destructive and requires an exclusive quiescent target. Cross-replica KV migration and Program-safe downscaling remain experimental. Multi-tenant billing and unrestricted administrative clients are outside this trusted-workspace profile.

The immutable protocol is ACCEPTANCE.yaml. Historical trials demonstrate mechanisms. A production claim requires one clean candidate, the separate formal performance matrix, a continuous dynamic-load trial, independent developer validation and a live authorized service after teardown.
