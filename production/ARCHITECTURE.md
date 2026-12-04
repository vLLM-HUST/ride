# Runtime ownership and interfaces

Clients use an OpenAI-compatible Serve HTTP ingress. Ordinary Chat reaches the model directly by default. A Program configured for the Request Mod enters its queue and is forwarded on release. Serve selects a ready LLMServer replica; vLLM-HUST executes the model. A client must never select a replica in a single-ingress capacity test.

The separate RIDE management endpoint owns Runtime state and submits model and Mod Jobs through Ray Jobs. An entry point in the ride.controllers group constructs the adapter. A Mod may run its service in its driver or own a named Ray Actor. Resource snapshots bind kind, name, UID, owner and resource version. Typed action receipts distinguish accepted external intent from observed engine effect. The Instance Mod submits desired capacity to the Serve management endpoint, then observes deployment state. The KV Mod controls an engine method through a deployment handle. Neither constructs model replicas.

Source entry points: src/ride/runtime.py, src/ride/registry.py, src/ride/sdk/external_actions.py, src/ride/sdk/serve_capacity.py, mods/serve-kv/ride_serve_kv. The Request Mod and Instance Mod are independent packages pinned in acceptance/framework-v01/release.json. See ../acceptance/framework-v01/architecture.svg for the four-GPU topology. Production trust is bounded by the workspace. A Ray administrator can act outside the SDK.

## Candidate control and evidence paths

| Path | Owning component | Interface and proof |
| --- | --- | --- |
| Model inference | Ray Serve OpenAI ingress → selected LLMServer → vLLM | One model URL per application. Capacity qualification joins each request ID to a real model replica. |
| Program control | Managed Request Mod Job | Public model-facing request path, scoped observer/writer credentials, persistent release receipts. |
| Physical capacity | Instance Mod Actor → Serve management API | Exact application and deployment, observed generation and resource version. Compare desired and Ready replicas plus GPU UUIDs. |
| KV maintenance | KV Mod Actor → guarded LLMServer | Replica ID and token bind destructive clears. An interrupted request disables further clears on that replica. LMCache prefix copy requires an explicit backend and independent source and target readbacks. |
| Operator writes | RIDE management API → Runtime → Ray Jobs | Private management credential plus exact Job precondition for targeted stop. Removing a plugin preserves resource identity and status. |
| Release operations | Outer Ray reservation → isolated Ray 2.60 runtime | One maintenance generation owns the model and Mod Jobs. The operator and an independent observer compare the live workload, GPU and process inventory before and after removal. |

An operator who can submit arbitrary Ray Jobs is inside the trusted workspace boundary. Co-resident untrusted tenants require a different isolation design. For the current candidate, cross-node throughput, Program-level safe migration, engine cancellation and the final persistent service await hardware qualification.
