"""Normalize per-run evidence and summarize disjoint wasted-compute categories."""
from collections import Counter, defaultdict
import argparse
import json
from pathlib import Path
import statistics

from smoke import jsonlines


def spread(values):
    return [min(values), statistics.median(values), max(values)] if values else []


def measure(run, folder):
    final = jsonlines(folder / "history.jsonl")[-1]["tasks"]
    original = json.loads((folder / "pre-restart.json").read_text())
    expired = {(row["id"], row["lease"]) for row in original
               if run["outage"] == "long" and row["state"] == "running"}
    accepted = {(job, state["lease"]) for job, state in final.items()}
    executions = defaultdict(list)
    backoff = []
    for path in sorted(folder.glob("worker-*.jsonl")):
        active = {}
        foreground = []
        for event in jsonlines(path):
            if "computed" in event:
                job = event["computed"]
                key = (job["id"], job["lease"])
                active[key] = []
                executions[key].append(active[key])
            if event.get("path") in ("/claim", "/finish"):
                foreground.append(event)
            if event.get("path") == "/finish":
                body = event["body"]
                key = (body["id"], body["lease"])
                active[key].append(event)
        for error, following in zip(foreground, foreground[1:]):
            if error.get("error") and error.get("status") is None:
                backoff.append(following["start"] - error["at"])
    assert accepted <= executions.keys()
    metrics = dict(same_lease_repeats=0, expired_without_finish=0, finish_409=0,
                   other_unaccepted=0)
    for key, attempts in executions.items():
        if key in accepted:
            # One computation produced the terminal outcome. Any additional
            # computes under this same accepted lease were redundant.
            metrics["same_lease_repeats"] += len(attempts) - 1
            continue
        for sends in attempts:
            if any(request.get("status") == 409 for request in sends):
                metrics["finish_409"] += 1
            elif key in expired and not sends:
                metrics["expired_without_finish"] += 1
            else:
                metrics["other_unaccepted"] += 1
    computed = sum(map(len, executions.values()))
    assert sum(metrics.values()) == computed - len(accepted)
    driver = jsonlines(folder / "driver.jsonl")
    ready = next(row["at"] for row in driver if row.get("ready") == "restarted")
    killed = run["kills"][-1]["kill_at"]
    server = jsonlines(folder / "restarted.accepted.jsonl")
    return dict(metrics, computed=computed, wasted=sum(metrics.values()),
                kill_to_listening_s=ready - killed,
                kill_to_first_coordinator_accepted_s=server[0]["at"] - killed if server else None,
                worker_transport_to_next_request_s=backoff)


def summarize(rows):
    cohorts = defaultdict(list)
    for run in rows:
        cohorts[run["outage"]].append(run)
    keys = ("same_lease_repeats", "expired_without_finish", "finish_409", "other_unaccepted")
    return dict(cohorts={
        name: dict(n=len(runs), seeds=[row["seed"] for row in runs],
                   wasted=sum(row["wasted"] for row in runs),
                   categories={key: sum(row[key] for row in runs) for key in keys},
                   wasted_min_median_max=spread([row["wasted"] for row in runs]),
                   kill_to_listening_min_median_max_s=spread([row["kill_to_listening_s"] for row in runs]),
                   kill_to_first_coordinator_accepted_min_median_max_s=spread([
                       row["kill_to_first_coordinator_accepted_s"] for row in runs
                       if row["kill_to_first_coordinator_accepted_s"] is not None]),
                   worker_transport_n=sum(len(row["worker_transport_to_next_request_s"]) for row in runs),
                   worker_transport_min_median_max_s=spread([
                       value for row in runs for value in row["worker_transport_to_next_request_s"]]))
        for name, runs in cohorts.items()})


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("root", type=Path)
    parser.add_argument("--normalize", action="store_true")
    args = parser.parse_args()
    raw = args.root / "runs.jsonl"
    rows = jsonlines(raw)
    if args.normalize:
        rows = [dict(row, **measure(row, args.root / str(row["seed"]))) for row in rows]
        raw.write_text("".join(json.dumps(row) + "\n" for row in rows))
    print(json.dumps(summarize(rows), indent=2))


if __name__ == "__main__":
    main()
