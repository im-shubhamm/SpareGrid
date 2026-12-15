"""Summarize completed Phase 4 pairs without hiding incomplete cells."""
import argparse
from collections import Counter, defaultdict
from contextlib import closing
import json
from pathlib import Path
from statistics import median, quantiles
import sqlite3


def records(path):
    return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []


def spread(values):
    if not values:
        return None
    p95 = quantiles(values, n=100, method="inclusive")[94] if len(values) > 1 else values[0]
    return dict(n=len(values), min=min(values), median=median(values), p95=p95, max=max(values))


def measure(root, row):
    folder = root / f"{row['seed']}-{row['audit']}-{'control' if row['control'] else 'fault'}"
    fault = records(folder / "fault.jsonl")
    gate = next(event for event in fault if event["event"] == "start")
    start = next(event for event in fault if event["event"] == "heal")["start"]
    end = start + row["duration_s"]
    proxy = records(folder / "proxy.jsonl")
    selected = next((event for event in proxy if event["request"] == gate["request"]), None)
    target = gate["task"] or (selected or {}).get("task")
    with closing(sqlite3.connect(folder / "queue.db")) as db:
        accepted = {(job, attempt) for job, attempt in db.execute(
            "SELECT id, attempts FROM jobs WHERE state='complete'")}
    traffic, during, bins = defaultdict(Counter), Counter(), Counter()
    computations = Counter()
    dropped_finish = Counter()
    for path in folder.glob("worker-*.jsonl"):
        worker = int(path.stem.split("-")[-1])
        pending = 0
        active = None
        for event in records(path):
            op = event["event"]
            if op == "heartbeat-start":
                active = (event["task"], event["attempt"])
                computations[active] += pending
                pending = 0
            elif op == "computed":
                if active is None:
                    pending += 1
                else:
                    computations[active] += 1
            elif op == "send":
                at = event["start"]
                route = event["path"]
                if route == "/claim":
                    active = None
                    assert pending == 0, (folder.name, path.name)
                if start <= at < end:
                    during[worker, route] += 1
                if end <= at < end + 1:
                    bins[int((at - end) * 10)] += 1
                if route == "/finish":
                    key = (event["task"], event["attempt"])
                    traffic[key]["sent"] += 1
    terminal_bounds = {}
    for event in proxy:
        if event["endpoint"] == "/finish":
            key = (event["task"], event["attempt"])
            if event["upstream"] == 200 and key in accepted:
                # The proxy sees an upstream finish reply after commit. A post-submit
                # response hold is armed only after reading that upstream reply.
                lower = event["start"]
                upper = gate["start"] if event is selected and row["variant"] in (
                    "latency-jitter", "lost-reply", "duplicate-reordered", "empty", "partial",
                    "wrong-shape", "html-502", "html-504", "truncated", "empty-object",
                    "missing-field", "wrong-type") else event["at"]
                old = terminal_bounds.get(event["task"], (float("inf"), float("inf")))
                terminal_bounds[event["task"]] = (min(lower, old[0]), min(upper, old[1]))
            if event["upstream"] == 409:
                traffic[key]["409"] += 1
            if event["status"] is None:
                dropped_finish[key] += 1
    waste = Counter(same_lease_repeats=0, expired_without_finish=0, finish_409=0,
                    disconnected_and_unaccepted=0, residual=0)
    for key, count in computations.items():
        if key in accepted:
            waste["same_lease_repeats"] += count - 1
        elif traffic[key]["409"]:
            waste["finish_409"] += count
        elif (key[0], key[1] + 1) in accepted and not traffic[key]["sent"]:
            waste["expired_without_finish"] += count
        elif dropped_finish[key]:
            waste["disconnected_and_unaccepted"] += count
        else:
            waste["residual"] += count
    # Keep racey trace attribution visible instead of omitting the run.
    result = dict(computed=sum(computations.values()), accepted=len(accepted), waste=dict(waste),
                  waste_reconciliation=sum(computations.values())-len(accepted)-sum(waste.values()))
    deliveries = [
        event for event in proxy if start <= event["start"] < end and event["upstream"] is not None
    ]
    routes = ("/claim", "/renew", "/finish")
    peer_latencies = [event["at"] - event["start"] for event in proxy
                      if event["worker"] != 0 and event["status"] == 200
                      and end <= event["start"] < end + 1]
    post_heal_503 = sum(event["upstream"] == 503 for event in proxy
                       if end <= event["start"] < end + 1)
    scope = "target" if target in terminal_bounds else "batch"
    bounds = terminal_bounds.get(target)
    if bounds is None and len(terminal_bounds) == len(accepted):
        bounds = tuple(max(x) for x in zip(*terminal_bounds.values()))
    result.update(recovery_scope=scope, peer_p95_s=(spread(peer_latencies) or {}).get("p95"),
                  post_heal_503=post_heal_503)
    if bounds:
        lower, upper = bounds
        result.update(completion_before_heal=upper <= end,
                      recovery_time_bounds_s=[max(0, lower-end), max(0, upper-end)])
        if lower > end:
            result["post_heal_completion_upper_s"] = upper-end
    result.update(during_rps={str(worker): {
        route: during[worker, route] / max(end-start, .001) for route in routes}
        for worker in range(row["workers"])},
        during_upstream_deliveries=dict(Counter(event["endpoint"] for event in deliveries)),
        first_second=sum(bins.values()), busiest_100ms=max(bins.values(), default=0),
        fault_seconds=end-start, classifications_agree=row["arm"] == row["realized"],
        errors=dict(Counter(str(event["status"]) for event in proxy
                            if event["status"] in (409, 503) or event["status"] is None)))
    if row["scenario"] == 3 and row["endpoint"] == "/claim":
        hit = next((event for event in proxy if event["request"] == gate["request"]), {})
        follow = [event for event in proxy if event["endpoint"] == "/claim"
                  and event["request"] != gate["request"] and event["start"] > start
                  and event["task"] == hit.get("task") and event["status"] == 200]
        if follow:
            first = min(follow, key=lambda event: event["at"])
            result["claim_stall_s"] = first["at"] - start
            result["same_grant"] = (first["attempt"], first["lease"]) == (hit["attempt"], hit["lease"])
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("campaign", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("--segment", type=Path, action="append", default=[],
                        help="Include another checkpoint while retaining its commit")
    args = parser.parse_args()
    roots = [args.campaign, *args.segment]
    machines = {root: json.loads((root / "machine.json").read_text()) for root in roots}
    rows = [(root, row) for root in roots for row in records(root / "runs.jsonl")]
    by_pair = defaultdict(dict)
    for root, row in rows:
        arms = by_pair[row["seed"], row["audit"], row["lease_s"]]
        control = bool(row["control"])
        if control in arms:
            raise ValueError(f"duplicate arm in report: {row['seed']} {row['audit']} {control}")
        arms[control] = (root, row)
    grouped = defaultdict(list)
    pairs = []
    for _, arms in sorted(by_pair.items()):
        if set(arms) != {True, False}:
            continue
        fault_root, fault = arms[False]
        control_root, control = arms[True]
        key = (fault["scenario"], fault["endpoint"], fault["variant"], fault["lease_s"],
               fault["realized"], fault["audit"])
        pair = dict(case=fault, fault=measure(fault_root, fault),
                    fault_commit=machines[fault_root]["commit"],
                    control=measure(control_root, control), control_commit=machines[control_root]["commit"],
                    paired_completion_delay_s=fault["elapsed_s"]-control["elapsed_s"])
        grouped[key].append(pair)
        pairs.append(pair)
    cells = []
    tuning_candidates = []
    for key, trials in sorted(grouped.items()):
        delayed_peers = []
        extra_503 = []
        for trial in trials:
            fault, control = trial["fault"], trial["control"]
            baseline = control["peer_p95_s"]
            measured = fault["peer_p95_s"]
            if baseline is not None and measured is not None and measured > 2*baseline and measured > baseline+.05:
                delayed_peers.append(trial["case"]["seed"])
            if fault["post_heal_503"] > control["post_heal_503"]:
                extra_503.append(trial["case"]["seed"])
        if len(delayed_peers) >= 2 or extra_503:
            tuning_candidates.append(dict(cell=key, slow_peer_seeds=delayed_peers,
                                          extra_503_seeds=extra_503))
        cells.append(dict(cell=key, n=len(trials), seeds=[pair["case"]["seed"] for pair in trials],
                          delay_s=spread([pair["paired_completion_delay_s"] for pair in trials]),
                          missed_gates=sum(pair["case"]["missed_gates"] for pair in trials),
                          metrics={arm: {field: spread([trial[arm][field] for trial in trials
                                                        if trial[arm].get(field) is not None])
                                         for field in ("first_second", "busiest_100ms", "fault_seconds",
                                                       "claim_stall_s", "post_heal_completion_upper_s", "peer_p95_s")}
                                   for arm in ("fault", "control")}))
    args.out.write_text(json.dumps(dict(
        segments={str(root): machine for root, machine in machines.items()},
        stopped=[row for root in roots for row in records(root / "stopped.jsonl")], completed_executions=len(rows),
        complete_pairs=len(pairs), tuning_candidates=tuning_candidates, cells=cells, pairs=pairs), indent=2) + "\n")


if __name__ == "__main__":
    main()
