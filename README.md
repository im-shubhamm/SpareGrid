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

The stock worker renews its lease while computing, up to five minutes from
assignment. An expired
submission receives HTTP 409 even if no other worker has claimed the task.
A task can execute more than once after expiry. The coordinator stores at
most one terminal outcome and records one terminal event. See the
[failure model](docs/DESIGN.md).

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
processes on one Mac and an AWS-hosted coordinator. The worker processes shared one physical worker machine.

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

## Recorded cross-host GitHub Actions drill

The [successful GitHub Actions run](/evidence/compute/github-actions-cross-host-recovery.json)
used a synthetic checksum task. A Mac worker held the first lease; after it
expired, a GitHub-hosted Linux runner completed attempt 2. The dashboard
recorded the batch as complete with no queued or running task. The pool owner
token stayed on the Mac, and the runner received only a one-time pairing invite.

This verifies handoff between one Mac and a hosted Linux VM. The linked evidence covers this handoff. The separate local drill above
records stale lease rejection.

To repeat the drill:

1. Confirm the coordinator is reachable over HTTPS. Pause other workers and
   finish or cancel unrelated queued and running tasks in the pool. The setup
   helper can reuse the single synthetic fixture batch from an interrupted run.
2. In a Mac terminal, set `SPAREGRID_URL` to the coordinator URL. Enter the
   owner token without echoing it, then prepare the fixture:

   ```sh
   export SPAREGRID_URL=https://your-coordinator.example
   read -s -r 'SPAREGRID_OWNER_TOKEN?Pool owner token (hidden): '
   printf '\n'
   python3 tools/prepare_cross_host_drill.py
   unset SPAREGRID_OWNER_TOKEN
   ```

3. Copy the printed one-time invite directly into the repository's
   **Settings → Secrets and variables → Actions** as
   `SPAREGRID_DRILL_INVITE`. Never put the owner token in a GitHub secret.
4. In **Actions**, run **SpareGrid cross-host recovery**. Use the printed
   coordinator URL and expected job ID as workflow inputs, and start within ten
   minutes while the pairing invite remains valid. The runner waits for the
   20-second Mac lease to expire, completes the checksum, and fails if the
   coordinator rejects the result.
5. Confirm the completed batch and handoff in the dashboard. Delete the
   `SPAREGRID_DRILL_INVITE` repository secret and unpair the offline
   **Mac recovery drill worker** when finished.
6. To verify stale-lease fencing, enter the owner token again without echoing
   it and run the verifier. It first confirms the Linux attempt is complete,
   then submits a late result using the saved Mac lease and requires HTTP 409:

   ```sh
   read -s -r 'SPAREGRID_OWNER_TOKEN?Pool owner token (hidden): '
   printf '\n'
   export SPAREGRID_OWNER_TOKEN
   python3 tools/verify_cross_host_fencing.py
   unset SPAREGRID_OWNER_TOKEN
   ```

   The helper stores the Mac worker credential and lease in the ignored
   `.sparegrid-local` directory with owner-only permissions. The verifier
   deletes that local file after an HTTP 409. If the check cannot complete,
   keep the file private and do not commit it.

If preparation stops after creating a batch, cancel the unfinished batch
labelled **synthetic recovery fixture** in the dashboard before trying again.

The one-time pairing code is consumed by the workflow. The temporary Linux
worker credential exists only in the runner process. This drill demonstrates
recovery across a Mac and a hosted Linux VM; it is not a benchmark across
multiple physical laptops.

```sh
python3 tools/build_compute_replay.py dist/index.html
```

Open the generated HTML to replay the handoff without a backend or token.
To publish it, configure GitHub Pages to use GitHub Actions, then run
**Publish SpareGrid replay** from the Actions tab.
