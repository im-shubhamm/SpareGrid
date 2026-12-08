# SpareGrid

[Open the interactive demo](https://im-shubhamm.github.io/SpareGrid/)

SpareGrid is a private compute pool for opted-in computers. Pair workers,
submit a batch, watch the 3D map show task assignments, and download the
finished outputs together.

Supported tasks include image thumbnails, checksums, file compression,
and Docker-isolated builds of single C files or small C project ZIPs.
Independent files and projects can run in parallel across compatible
workers. A project builds on one worker.

## How it works

```mermaid
flowchart LR
    Owner["Pool owner and 3D dashboard"] -->|Submit batches and download results| Coordinator["HTTPS coordinator"]
    Coordinator -->|Persist jobs, leases, and events| Store[("SQLite")]
    WorkerA["Image worker"] <-->|Claim tasks and return outputs| Coordinator
    WorkerB["Docker compiler worker"] <-->|Claim tasks and return outputs| Coordinator
    WorkerN["More opted-in workers"] <-->|Claim tasks and return outputs| Coordinator
```

Workers pull only task types they have opted into. If compatible workers are
busy, tasks wait in the queue. If a lease expires, the next compatible
worker can take over. The activity log records who claimed the task, any
handoff, and whose result was accepted.

## Run locally

```sh
export SPAREGRID_OWNER_TOKEN="$(python3 -c 'import secrets; print(secrets.token_urlsafe(32))')"
docker compose -f compose.compute.yaml up --build -d
printf '%s\n' "$SPAREGRID_OWNER_TOKEN"
```

Open [the dashboard](http://localhost:8099/) and use the token printed in
your terminal. Create a one-time invite for each worker. Share only the
invite with each worker owner.

On macOS, download the worker ZIP from the dashboard and use
**Start SpareGrid.command** to pair. Use **Start with C Builds.command**
to opt into builds with Docker. The launchers require Python 3.10 or newer.
Pillow is optional for image tasks. While sharing, the owner can pause
new claims or stop the worker completely.

The CLI works with a paired worker too:

```sh
export SPAREGRID_URL=http://127.0.0.1:8099
python3 compute_api.py pair my-laptop
python3 compute_api.py work
```

For separate machines, deploy the coordinator behind HTTPS and use its
reachable HTTPS URL when pairing. The bundled Compose file publishes only
to localhost. Store the owner token outside Git. A deployment can configure
`SPAREGRID_OWNER_TOKEN_SHA256` instead to store only a verifier.

## Task recovery

The coordinator persists jobs and task assignments in SQLite. Workers pull
compatible tasks and receive a lease. When a lease expires, another worker
can claim the task. A late completion from the expired lease cannot replace
the accepted output. The dashboard records assignments and handoffs.

Use **Cancel unfinished tasks** to cancel a batch while preserving completed
outputs. **Retry failed files** creates a new batch containing only the
failed tasks. **Unpair selected worker** revokes its credential and returns
its unfinished task to the queue.

## Recorded AWS demo

Click **Replay the worker handoff** in the
[public demo](https://im-shubhamm.github.io/SpareGrid/). One worker stopped
reporting after claiming a task. A second worker completed it after the
lease expired, and the coordinator rejected the original worker's late
result. All twelve checksum outputs in the batch were verified.

The [saved run](/evidence/compute/aws-worker-handoff.json) used three worker
processes on one Mac and an AWS-hosted coordinator. It verifies task
recovery across the network. A benchmark across multiple physical worker
machines has yet to be run.

## Local lease recovery drill

The isolated Docker drill started two worker identities against a fresh local
coordinator. Worker A claimed a synthetic checksum task and stopped. After its
20-second lease expired, Worker B reclaimed the same task, computed the
expected checksum, and completed it. A late completion using Worker A's old
lease received HTTP 409, leaving exactly one accepted result. The temporary
containers and volume were removed after the run.

See the [drill evidence](/evidence/compute/local-lease-recovery.json). This
validates local lease recovery and stale-result rejection; it does not measure
performance across separate physical computers.

```sh
python3 tools/build_compute_replay.py dist/index.html
```

Open the generated HTML to replay the handoff without a backend or token.
To publish it, configure GitHub Pages to use GitHub Actions, then run
**Publish SpareGrid replay** from the Actions tab.
