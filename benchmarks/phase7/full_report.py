"""Verify the complete paired Phase 7 evidence and summarize measured distributions."""
import argparse
from collections import Counter, defaultdict
import json
import math
from pathlib import Path
from statistics import median
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from tools.check_history import check


def read_jsonl(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def spread(values):
    ordered = sorted(value for value in values if value is not None)
    if not ordered:
        return None
    return dict(n=len(ordered), min=ordered[0], median=median(ordered),
                p95=ordered[math.ceil(0.95 * len(ordered)) - 1], max=ordered[-1])


def summarize(directory):
    machine = json.loads((directory / "machine.json").read_text())
    rows = read_jsonl(directory / "pairs.jsonl")
    expected = [tuple(item) for item in machine["schedule"]]
    if [tuple(row[k] for k in ("seed", "operation", "boundary")) for row in rows] != expected:
        raise ValueError("Missing, repeated or reordered pairs")
    cells = defaultdict(list)
    totals = Counter()
    for row in rows:
        for arm in ("control", "fault"):
            data = row[arm]
            folder = directory / str(row["seed"]) / arm
            verdict = check(read_jsonl(folder / "history.jsonl"), require_terminal=True)
            if verdict != dict(tasks=data["checksums"], terminal=data["acknowledged"]) or data["verdict"] != "pass":
                raise ValueError(f"Manifest/checker discrepancy in {folder}")
            totals[arm + "_tasks"] += verdict["tasks"]
            totals[arm + "_waste"] += data["wasted_computations"]
            totals["histories"] += 1
        cells[row["operation"], row["boundary"]].append(row)
        totals["coordinator_kills"] += row["fault"]["coordinator_kills"]
        totals["stale_rejections"] += sum(obs.get("status") == 409 for obs in row["fault"]["observations"])
        totals["explicit_503s"] += sum(obs.get("status") == 503 for obs in row["fault"]["observations"])
        totals["finish_retries_200"] += row["fault"]["retry_results"].count(200)
    return dict(machine=machine, pairs=len(rows), totals=dict(totals), cells=[
        dict(operation=op, boundary=boundary, n=len(group), seeds=[r["seed"] for r in group],
             kill_to_first_success_s=spread([r["fault"]["kill_to_first_success_s"] for r in group]),
             paired_target_delay_s=spread([r["paired_target_delay_s"] for r in group]),
             paired_completion_delay_s=spread([r["paired_completion_delay_s"] for r in group]),
             after_kill_request_attempts=spread([r["fault"]["after_kill_request_attempts"] for r in group]),
             waste_fault=sum(r["fault"]["wasted_computations"] for r in group),
             waste_control=sum(r["control"]["wasted_computations"] for r in group),
             finish_200=sum(r["fault"]["retry_results"].count(200) for r in group),
             finish_identical_retry_attempts=sum(o.get("identical", 0) for r in group
                                                for o in r["fault"]["observations"]))
        for (op, boundary), group in sorted(cells.items())
    ])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    print(json.dumps(summarize(args.directory), indent=2))


if __name__ == "__main__":
    main()
