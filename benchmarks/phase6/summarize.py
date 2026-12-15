"""Summarize Phase 6 trial files while preserving fault scopes."""
import argparse
from collections import defaultdict
import json
from pathlib import Path
from statistics import median, quantiles


def records(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def spread(samples):
    if not samples:
        return None
    p95 = quantiles(samples, n=100, method="inclusive")[94] if len(samples) > 1 else samples[0]
    return dict(n=len(samples), min=min(samples), median=median(samples), p95=p95, max=max(samples))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("evidence", type=Path)
    args = parser.parse_args()
    cohorts = defaultdict(list)
    scaling = records(args.evidence / "thumbnail-runs.jsonl")
    for row in scaling:
        if not row["warmup"]:
            cohorts[row["workers"]].append(row)
    lookup = {(row["seed"], row["workers"]): row for row in scaling if not row["warmup"]}
    assert len(lookup) == 15 and {len(v) for v in cohorts.values()} == {5}
    summary = {
        "thumbnail": {workers: dict(
            samples=len(rows), verified=sum(row["verified"] for row in rows),
            elapsed_s=spread([row["seconds"] for row in rows]),
            throughput=spread([row["tasks_per_second"] for row in rows]),
            paired_speedup=spread([lookup[row["seed"],1]["seconds"]/row["seconds"] for row in rows]),
        ) for workers, rows in sorted(cohorts.items())},
        "recovery": {},
        "tcp_connect_ms": {worker:spread(samples) for worker, samples in
                           json.loads((args.evidence/"rtt.json").read_text()).items()},
    }
    for name in ("lease-expiry", "vm-stop", "partition"):
        rows = records(args.evidence/f"{name}.jsonl")
        assert all(row["stale_status"]==409 and row["terminal_events"]==1 for row in rows)
        summary["recovery"][name] = dict(
            seeds=[row["seed"] for row in rows],
            checked=len(rows),
            durations={key:spread([row[key] for row in rows])
                       for key in rows[0] if key.endswith("_s") and key!="lease_s"},
        )
    controls = {row["seed"]: row for row in records(args.evidence / "matched-controls.jsonl")}
    summary["matched_controls"] = {}
    for name, prefix in (("vm-stop", "stop_request"), ("partition", "isolation")):
        differences = []
        for row in records(args.evidence / f"{name}.jsonl"):
            control = controls[row["seed"]]
            assert control["checksum"] == row["checksum"]
            assert control["terminal_events"] == 1
            elapsed = (row["claim_reply_to_reclaim_reply_s"] - row[f"{prefix}_to_reclaim_reply_s"]
                       + row[f"{prefix}_to_completion_reply_s"])
            differences.append(elapsed - control["claim_reply_to_completion_reply_s"])
        baseline = [controls[seed]["claim_reply_to_completion_reply_s"] for seed in summary["recovery"][name]["seeds"]]
        summary["matched_controls"][name] = dict(
            control_claim_to_completion_s=spread(baseline), paired_completion_delay_s=spread(differences))
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
