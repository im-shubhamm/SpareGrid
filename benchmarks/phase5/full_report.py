"""Produce reproducible full-campaign tables from raw measurements."""
import argparse
from collections import Counter
import json
import math
from pathlib import Path
import statistics

from smoke import jsonlines


def spread(values):
    values = sorted(values)
    if not values:
        return None
    return dict(n=len(values), min=values[0], median=statistics.median(values),
                p95=values[math.ceil(.95*len(values))-1], max=values[-1])


def report(full, sanity):
    rows = jsonlines(full / "runs.jsonl")
    patched = [row for row in rows if row["arm"] == "patched"]
    kill_counts = Counter((kill["point"], row["outage"], row["lease_s"])
                          for row in patched for kill in row["kills"])
    stock_lease = [row for row in patched if row["lease_s"] == 20]
    finish = {}
    for arm in ("stock", "patched"):
        cohort = [r for r in rows if r["arm"] == arm and r["boundary"] == "/finish:after"]
        finish[arm] = dict(seeds=[r["seed"] for r in cohort], metrics={
            key: spread([r[key] for r in cohort]) for key in (
                "in_flight", "disconnected", "waste_per_disconnected_finish",
                "identical_retries", "retry_200", "retry_409")})
    kills = []
    for row in patched:
        last = row["kills"][-1]["kill_at"]
        for kill in row["kills"]:
            gap = last - kill["kill_at"]
            accepted = row["kill_to_first_coordinator_accepted_s"]
            kills.append(dict(seed=row["seed"], boundary=kill["point"], outage=row["outage"],
                              lease_s=row["lease_s"], listening_s=gap+row["kill_to_listening_s"],
                              accepted_s=gap+accepted if accepted is not None else None))
    windows = jsonlines(sanity / "runs.jsonl")
    return dict(
        machine=json.loads((full/"machine.json").read_text()),
        patched_runs=len(patched), seeds=[r["seed"] for r in patched],
        tasks=sum(r["tasks"] for r in patched), controls=len(rows),
        repeated_kill_runs=sum(len(r["kills"])>1 for r in patched),
        kills_by_boundary_outage_lease=[dict(boundary=k[0],outage=k[1],lease_s=k[2],kills=n)
                                        for k,n in sorted(kill_counts.items())],
        per_kill=kills,
        kill_to_listening_s=spread([k["listening_s"] for k in kills]),
        kill_to_first_coordinator_request_s=spread([k["accepted_s"] for k in kills if k["accepted_s"] is not None]),
        paired_completion_delay_s=spread([r["paired_completion_delay_s"] for r in patched]),
        last_kill_to_listening_s=spread([r["kill_to_listening_s"] for r in patched]),
        last_kill_to_first_coordinator_request_s=spread([
            r["kill_to_first_coordinator_accepted_s"] for r in patched
            if r["kill_to_first_coordinator_accepted_s"] is not None]),
        worker_transport_gap_s=spread([gap for r in patched for gap in r["worker_transport_to_next_request_s"]]),
        stock_20_s_subset=dict(seeds=[r["seed"] for r in stock_lease], delay_s=spread([
            r["paired_completion_delay_s"] for r in stock_lease])),
        finish_after=finish, mutations=jsonlines(full / "mutations.jsonl"),
        hooks_off={f"{r}-{n}":spread([w["tasks_per_second"] for w in windows
                       if w["arm"]==r and w["workers"]==n])
                   for n in (1,8) for r in ("main","patched")})


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("full", type=Path)
    parser.add_argument("sanity", type=Path)
    args = parser.parse_args()
    print(json.dumps(report(args.full,args.sanity),indent=2))
