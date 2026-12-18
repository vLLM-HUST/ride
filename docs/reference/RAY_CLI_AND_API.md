# Ray CLI and management API reference

```sh
python -m pip install '.[ray]'
ride start --ray-address http://127.0.0.1:8265

# In another terminal with the same environment activated

ride start model-service vllm --name model-main \
  --model /models/Qwen --endpoint http://model-host:8000 \
  --port 8000 --num-gpus 1

ride start controller request-throttling --name throttle-main \
  --backend http://model-host:8000 --endpoint http://controller-host:9000 \
  --port 9000 --executor ray

ride get model-services
ride get controllers
ride describe controller throttle-main
ride logs model-service model-main
ride stop controller throttle-main
ride start controller throttle-main
```

The endpoints must be reachable from the management process and clients;
`localhost` does not address another Ray node. GPU reservation uses
`--num-gpus`; Ascend custom resources use e.g.
`--resources '{"NPU": 1}'`, according to the actual Ray resource names.
CPU/GPU requirements and `--runtime-env` must match the deployed environment.
Model weights and pinned Controller dependencies must already exist in that
runtime. RIDE does not download weights or assume accelerator compatibility.

Names identify instances; `request-throttling` and `vllm` identify types.
Same-name same-configuration start is idempotent; different configuration is
rejected. YAML is not required. Optional `--config` currently reads JSON;
YAML parsing is not implemented. `ride serve --config examples/ride.json`
remains compatible. `ride start` runs the management process in the foreground.
Clients use `--address` or `RIDE_ADDRESS` to reach it.

Use `--model-service model-main` on Controller creation to require an owned
model service to be Ready and its endpoint to match the Controller backend.
Without that option, an external model backend is allowed. Stopping a
Controller leaves both owned and external model services running.

## Management API / UI

- `GET /healthz`: management process health.
- `GET /api/v1/status`: workspace identity, independent model and Controller states.
- `GET /api/v1/{controllers|model-services}`: list instances.
- `GET /api/v1/{kind}/{name}`: inspect an instance.
- `GET /api/v1/{kind}/{name}/logs`: owned Ray job logs.
- `POST /api/v1/{kind}/{name}/start`: create/start; JSON spec optional for existing instance.
- `POST /api/v1/{kind}/{name}/stop`: stop only that persisted owned job.

UI and CLI use the same API. Ray Running and service Ready are distinct; neither
proves effective control or performance improvement. Submission outcomes that
are uncertain retain the exact Job ID; a failed lookup does not create another
Job. Persistent `.ride/state.json` supports management restart/adoption.

## Current boundaries

Ray execution manages both Controller and model Jobs. The local executor manages
owned Controller processes only; model lifecycle remains external in that mode.
Third-party discovery and the public health/identity/configuration contract are
implemented. Policy algorithms and their state remain in the independent packages.
High availability, authentication inside the management listener, and a general
cross-Controller policy arbiter are not implemented. Restrict the listener to the
workspace and use owner-only Coder access. A trusted owner can provide runtime
environments and model arguments. Generic stop can interrupt in-flight requests;
the Instance Controller explicitly coordinates request/KV drain before model stop.

The unvalidated extension-manager Bundle draft remains excluded from the wheel.
See [design](../reference/FRAMEWORK_SPEC.md), [refactor acceptance](../archive/PLATFORM_ENTRY_REFACTOR_20261010.md)
and [historical workspace acceptance](../archive/WORKSPACE_E2E_ACCEPTANCE_20261010.md).

Standardized acceptance is built in: `ride verify --controller <instance> --model-service <instance> --output evidence.json`. Add `--lifecycle` to explicitly test stop/restore, `--model <served-name>` for a real inference, and `--baseline <before-restart.json>` to verify management restart adoption. See [acceptance contract](../reference/ACCEPTANCE_CONTRACT.md). PASS only covers executed checks; NOT_RUN and performance scope remain explicit.

Coding agents and reviewers: follow [mandatory acceptance procedure](../reference/ACCEPTANCE_PROCEDURE.md), using the plan and action templates in acceptance/.
