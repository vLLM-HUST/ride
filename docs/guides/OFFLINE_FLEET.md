# One ingress for a dedicated allocation

Run the following command as the task command on every allocated host, once per host, using the same trusted site bundle. RIDE does not allocate hardware. The platform sets JOB_COMPLETION_INDEX to the unique zero-based rank. The local directory must be private, writable and new on each machine.

```sh
ride fleet /work/experiment
```

The profile defines the finite workload. The service listens for clients on rank zero's loopback interface at POST /v1/tasks. The coordinator chooses the host with the fewest in-flight calls, rotating ties. Each host uses its own Ray Serve service to select a local replica. One client can exercise every host without splitting a dataset ahead of time. This mode does not create a shared RayCluster, expose a public endpoint, or implement controller recovery.

## Profile contract

Start with the [offline bundle](OFFLINE_SERVE.md). Include the matching scripts/offline_serve.py from this revision and an engine environment with aiohttp. The CLI supplies ride_fleet.py. The following additional files are trusted executable or configuration inputs. Verify the full bundle against a separately pinned release digest before running it.

- fleet.json pins a nonempty run identifier, ports, concurrency and deadlines. Example configuration follows.
- bootstrap.py prepares the offline archive and members.json, a JSON array of distinct private IPv4 addresses in rank order. Use preassigned addresses or an authenticated site registry. Stage model files in parallel with installation when possible. The application.stage hook must verify staged files before loading the model.
- application.probe must return one valid warmup receipt per local replica. The service mode in profile.json selects a single application. Its local port must equal backend_port. The driver waits for application identity and checks every warmup before opening the peer listener.
- fleet_client.py exports async exercise(url) on rank zero. Generate requests at the provided URL, validate returned bodies and X-Ride-Rank, persist measurements, and raise on any missing or invalid result. Return only after all requests finish. application.verify_results checks fleet.result and the local receipts. Each host prints RIDE_FLEET_COMPLETE after the driver's final shutdown.

```json
{"run":"example01","port":17511,"ingress":17512,"backend_port":8000,
 "per_node":16,"deadline_seconds":1390,"join_seconds":330,
 "request_seconds":130,"runtime_seconds":220}
```

Use only a trusted, isolated allocation. Peers allow requests from the coordinator address with the matching run ID. These checks are not cryptographic authentication. Use a private network with workload isolation, no public port or NAT between peers. Only JSON POST requests are forwarded. The router does not replay model requests. Failure to join, a failed exercise or missing shutdown acknowledgement fails the run. Reserve a separate platform deadline and a zero retry budget to contain crashes and pending tasks. Never reuse a failed working directory. Archive receipts first and release the owned allocation on exit.

## Matched scheduling controls

For closed-loop experiments set `allow_static` to true in fleet.json. Requests with an unsigned decimal `X-Ride-Index` (up to 12 digits) wait for capacity on host index modulo host count. Omit this header for least-in-flight dispatch. Both policies share the same per-host concurrency ceiling. Run separate waves and drain each before the next. Keep input order, seeds, verification work, and client concurrency fixed. Report the whole-wave makespan including verification separately from HTTP latency.

Successful forwarded responses carry integer header values. `X-Ride-Order` counts admissions starting at one, `X-Ride-Active` includes this call on the selected host, and `X-Ride-Queue-Us` measures admission wait. `X-Ride-Forward-Us` measures the coordinator's upstream round trip and includes `X-Ride-Backend-Us`, the peer's local HTTP round trip. Each duration uses a local monotonic clock. The difference includes proxy work and transport. None of these values measures kernel time. Invalid media types are rejected before admission.
