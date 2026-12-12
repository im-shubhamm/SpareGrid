"""Render reviewed Phase 5 tables using saved run records and driver traces."""
from collections import Counter
from pathlib import Path
import argparse
import json
import re
import tarfile

from full_report import spread
from smoke import jsonlines

KEYS = ("disconnected", "wasted", "waste_per_disconnected_finish",
        "identical_retries", "retry_200", "retry_409")
CATEGORIES = ("same_lease_repeats", "expired_without_finish",
              "finish_409", "other_unaccepted")


def timing(row, archive):
    path = f"{row['seed']}-patched/crash/"
    with archive.extractfile(path + "driver.jsonl") as stream:
        trace = [json.loads(line) for line in stream]
    with archive.extractfile(path + "restarted.accepted.jsonl") as stream:
        accepted = min(json.loads(line)["at"] for line in stream)
    final_kill = row["kills"][-1]["kill_at"]
    spawn = next(item["at"] for item in trace if item.get("started") == "restarted")
    ready = next(item["at"] for item in trace if item.get("ready") == "restarted")
    earlier = [next(item["at"] for item in trace if item.get("started") == "interrupted-startup")
               - kill["kill_at"] for kill in row["kills"][:-1]]
    assert final_kill <= spawn <= ready
    assert spawn <= accepted
    return dict(kill_to_spawn=spawn-final_kill, spawn_to_listening=ready-spawn,
                spawn_to_first_accepted=accepted-spawn,
                kill_to_interrupted_spawn=earlier)


def fmt(values, quantile=False):
    stats = spread(values)
    keys = ("min", "median", "p95", "max") if quantile else ("min", "median", "max")
    return " / ".join(f"{stats[key]:.3f}" for key in keys)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("evidence", type=Path)
    parser.add_argument("report", type=Path)
    args = parser.parse_args()
    rows = jsonlines(args.evidence / "runs.jsonl")
    patched = [row for row in rows if row["arm"] == "patched"]
    original = [row for row in patched if 76000 <= row["seed"] <= 76099]
    assert len(original) == 100 and len(patched) == 106
    kills = Counter((kill["point"], row["outage"], row["lease_s"])
                    for row in patched for kill in row["kills"])
    coverage = [
        f"Patched seeds 76000–76099 and 76400–76405 covered {len(patched)} crash trials, "
        f"{sum(kills.values())} kills and {sum(r['tasks'] for r in patched):,} verified checksum tasks. "
        f"The experiment includes {len(rows)} uninterrupted controls, counting the stock comparison. "
        "Every task ended with one terminal outcome and one terminal event. "
        "No duplicate, lost, corrupted or double-accepted result was observed.",
        "", "| Boundary | Short kills | Long kills | Long kills at 20 s, included |",
        "|---|---:|---:|---:|",
    ]
    for boundary in sorted({key[0] for key in kills}):
        short = sum(n for (b, o, _), n in kills.items() if b == boundary and o == "short")
        long = sum(n for (b, o, _), n in kills.items() if b == boundary and o == "long")
        coverage.append(f"| {boundary} | {short} | {long} | {kills[boundary, 'long', 20]} |")
    coverage += ["", "Supplemental seeds 76400–76405 use the stock 20 s lease with the patched worker and matched uninterrupted controls."]
    with tarfile.open(args.evidence / "histories.tar.gz") as base, \
         tarfile.open(args.evidence / "supplemental-histories.tar.gz") as extra:
        times = [dict(seed=r["seed"], outage=r["outage"], lease_s=r["lease_s"],
                      **timing(r, base if r in original else extra)) for r in patched]
    (args.evidence / "restart-timing.json").write_text(json.dumps(times, indent=2)+"\n")
    timing_text = [
        "The chosen outage length dominates paired completion delay. Kill to spawn is",
        "the harness wait up to its pre-launch marker. Spawn to listening runs from",
        "that marker to the first successful socket probe. Spawn to first accepted",
        "request uses the first successful worker endpoint decision, which can be",
        "an empty claim. Repeated-kill trials use the final kill for successful",
        "restart timings and report the interrupted launch separately.",
        "", "| Measurement | n | Min / median / p95 / max (s) |", "|---|---:|---|",
    ]
    for lease, outage in ((4, "short"), (4, "long"), (20, "long")):
        cohort = [r for r in patched if r["lease_s"] == lease and r["outage"] == outage]
        values = [r["paired_completion_delay_s"] for r in cohort]
        timing_text.append(f"| Paired completion delay, {lease} s {outage} | {len(values)} | {fmt(values, True)} |")
        selected = [t for t in times if t["lease_s"] == lease and t["outage"] == outage]
        for key in ("kill_to_spawn", "spawn_to_listening", "spawn_to_first_accepted"):
            values = [t[key] for t in selected]
            timing_text.append(f"| {key.replace('_', ' ').capitalize()}, {lease} s {outage} | {len(values)} | {fmt(values, True)} |")
    earlier = [v for t in times for v in t["kill_to_interrupted_spawn"]]
    timing_text.append(f"| Kill to interrupted spawn | {len(earlier)} | {fmt(earlier, True)} |")

    comparison = [
        "The matched stock-versus-patched comparison uses the original ten 4 s",
        "finish-after seeds, five per outage type. An identical retry stays within",
        "the same finish loop. A long outage exceeds the lease budget, so retries",
        "cannot help during that outage. The two additional 20 s finish-after",
        "trials have uninterrupted controls and are outside this comparison.",
        "", "Total ratio is total wasted computations divided by total disconnected",
        "finishes. The per-kill ratio uses the counts from that kill's trial.",
    ]
    for outage in ("short", "long"):
        comparison += ["", f"### {outage.capitalize()} outage (n=5 per arm)", "",
                       "| Metric | Stock total | Stock min / median / max | Patched total | Patched min / median / max |",
                       "|---|---:|---|---:|---|"]
        cohorts = [[r for r in rows if r["arm"] == arm and r["boundary"] == "/finish:after"
                    and r["outage"] == outage and r["lease_s"] == 4]
                   for arm in ("stock", "patched")]
        assert [r["seed"] for r in cohorts[0]] == [r["seed"] for r in cohorts[1]]
        for key in KEYS:
            cells = []
            for cohort in cohorts:
                values = [r[key] for r in cohort]
                total = (f"{sum(r['wasted'] for r in cohort)/sum(r['disconnected'] for r in cohort):.3f}"
                         if key == "waste_per_disconnected_finish" else str(sum(values)))
                cells += [total, fmt(values)]
            comparison.append("| " + " | ".join([key.replace("_", " "), *cells]) + " |")

    waste = [
        "The breakdown covers the original 100 patched trials. Categories are",
        "disjoint. Disconnected and unaccepted executions sent a finish but",
        "received a transport error, and their lease supplied no terminal result.",
        "", "| Boundary | Outage | Runs | Same-lease repeats | Expired without finish | Rejected | Disconnected and unaccepted | Completed computations | Accepted results | Waste |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    groups = [(boundary, outage, [r for r in original if (r["boundary"],r["outage"]) == (boundary,outage)])
              for boundary, outage in sorted({(r["boundary"],r["outage"]) for r in original})]
    for boundary, outage, cohort in [*groups, ("Total", "Both", original)]:
        totals = [sum(r[k] for r in cohort) for k in (*CATEGORIES, "computed", "tasks", "wasted")]
        assert sum(totals[:4]) == totals[4]-totals[5] == totals[6]
        waste.append("| " + " | ".join(map(str, [boundary, outage, len(cohort), *totals])) + " |")
    report = args.report.read_text()
    for section, body in (("Coverage", coverage), ("Timing", timing_text),
                          ("Finish-after comparison", comparison)):
        report = re.sub(r"(## " + section + r"\n\n).*?(?=\n## [^#])",
                        lambda match: match[1] + "\n".join(body) + "\n",
                        report, count=1, flags=re.S)
    report = re.sub(r"\n## Wasted computations\n.*?(?=\n## Mutation checks)", "\n", report, flags=re.S)
    report = report.replace("\n## Mutation checks", "\n## Wasted computations\n\n"
                            + "\n".join(waste) + "\n\n## Mutation checks")
    args.report.write_text(report)


if __name__ == "__main__":
    main()
