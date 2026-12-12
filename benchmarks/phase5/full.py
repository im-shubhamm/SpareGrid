"""Sequential paired Phase 5 runs, with an independent negative-probe phase."""
import argparse
import json
import os
from pathlib import Path
import platform
import sqlite3
import subprocess

from launch import ROOT, append
from smoke import GATES, jsonfile, jsonlines, one
from summarize import measure
from tools.check_history import Violation, check
from transaction_history import export

STOCK = "c1098038d6127020ae2335801c365d8d65cfd70c"
PATCHED = "dba97f62f3068682c393f1da1646b7ca02e87dfb"


def schedule():
    for boundary_index, boundary in enumerate(GATES):
        for rep in range(10):
            lease = 20 if boundary_index < 5 and rep >= 8 else 4
            yield 76000 + boundary_index * 10 + rep, boundary, "short" if rep < 5 else "long", lease


def comparison(folder, row):
    kill_at = row["kills"][0]["kill_at"]
    metrics = dict(in_flight=0, disconnected=0, identical_retries=0, retry_200=0, retry_409=0)
    for path in sorted(folder.glob("worker-*.jsonl")):
        events = jsonlines(path)
        for index, request in enumerate(events):
            if request.get("path") != "/finish" or not request["start"] <= kill_at <= request["at"]:
                continue
            metrics["in_flight"] += 1
            if not request.get("error") or request.get("status") is not None:
                continue
            metrics["disconnected"] += 1
            for retry in events[index+1:]:
                # A new claim or computation ends the finish retry loop.
                # Recomputed checksums can produce byte-identical payloads.
                if retry.get("path") == "/claim" or "computed" in retry:
                    break
                if retry.get("path") != "/finish" or retry["body"] != request["body"]:
                    continue
                metrics["identical_retries"] += 1
                metrics["retry_200"] += retry.get("reply") == {"accepted": True}
                metrics["retry_409"] += retry.get("status") == 409
    assert metrics["disconnected"], "No in-flight finish disconnected at the target kill"
    metrics["waste_per_disconnected_finish"] = row["wasted"] / metrics["disconnected"]
    return metrics


def preserve_failure(folder):
    if not (folder / "queue.db").exists():
        return
    path = folder / "history.jsonl"
    try:
        records = jsonlines(path) if path.exists() else export(folder / "queue.db", path)
        check(records, require_terminal=True)
    except Violation as error:
        (folder / "first-invalid-prefix.jsonl").write_text("".join(
            json.dumps(row) + "\n" for row in records[:error.line]))
    except (sqlite3.Error, OSError) as error:
        jsonfile(folder / "evidence-error.json", {"error": repr(error)})


def trial(out, seed, gate, outage, lease, stock, arm):
    folder = out / f"{seed}-{arm}"
    folder.mkdir()
    pair = {}
    for is_control in (bool(seed % 2), not bool(seed % 2)):
        name = "control" if is_control else "crash"
        case = folder / name
        print(f"arm={arm} seed={seed} case={name} outage={outage} lease_s={lease}", flush=True)
        try:
            record = one(case, seed, gate, outage=outage, lease=lease,
                         control=is_control, stock=stock)
            if not is_control:
                record.update(measure(record, case))
                if gate == "/finish:after":
                    record.update(comparison(case, record))
            pair[name] = record
            append(out / "observations.jsonl", arm=arm, **record)
        except Exception as error:
            append(out / "failures.jsonl", seed=seed, arm=arm, case=name, gate=gate, error=repr(error))
            preserve_failure(case)
            raise
    assert (pair["control"]["tasks"],pair["control"]["workers"]) == (
        pair["crash"]["tasks"],pair["crash"]["workers"])
    record = dict(pair["crash"], arm=arm, control_s=pair["control"]["completion_s"],
                  paired_completion_delay_s=pair["crash"]["completion_s"]-pair["control"]["completion_s"])
    append(out / "runs.jsonl", **record)
    print(json.dumps(record), flush=True)


def mutants(out):
    checks = [(76200, "early-finish", "", "acknowledged_finish_missing"),
              (76201, "/claim:after", "omit-terminal", "terminal"),
              (76202, "/claim:after", "reset-attempt", "attempt"),
              (76203, "/claim:after", "live-reassign", "expiry")]
    for seed, gate, mutation, expected in checks:
        print(f"mutation={mutation or gate} seed={seed}", flush=True)
        folder = out / f"{seed}-mutant"
        try:
            result = one(folder, seed, gate, outage="short", mutation=mutation)
        except (AssertionError, Violation) as error:
            preserve_failure(folder)
            try:
                check(jsonlines(folder / "history.jsonl"), require_terminal=True)
            except Violation as violation:
                reason = str(violation)
            else:
                reason = str(error)
        else:
            reason = result.get("mutation_caught", "")
        append(out / "mutations.jsonl", seed=seed, mutant=mutation or gate,
               caught=expected in reason, reason=reason)
        print(f"expected={expected!r} observed={reason!r}", flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("out", type=Path)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--validate", action="store_true")
    mode.add_argument("--supplemental", action="store_true")
    args = parser.parse_args()
    out = args.out.resolve()
    out.mkdir()
    stock = out / "stock-compute-api.py"
    stock.write_bytes(subprocess.check_output(["git", "show", f"{STOCK}:compute_api.py"], cwd=ROOT))
    assert (ROOT / "compute_api.py").read_bytes() == subprocess.check_output(
        ["git", "show", f"{PATCHED}:compute_api.py"],cwd=ROOT)
    jsonfile(out / "machine.json", dict(machine=platform.platform(), cores=os.cpu_count(),
             python=platform.python_version(), sqlite=sqlite3.sqlite_version, stock=STOCK,
             patched=PATCHED, harness=subprocess.check_output(
                ["git","rev-parse","HEAD"],cwd=ROOT,text=True).strip()))
    if args.validate:
        for seed, gate, outage, lease in ((75990,"/finish:after","short",4),
                                          (75991,"/batches:before","long",4),
                                          (75992,"startup-repeat","long",4)):
            trial(out, seed, gate, outage, lease, None, "validation")
        mutants(out)
        return
    if args.supplemental:
        for i, gate in enumerate(("/finish:before", "/finish:after", "/renew:after")):
            for repetition in range(2):
                trial(out, 76400 + 2*i + repetition, gate, "long", 20, None, "patched")
        return
    for seed, gate, outage, lease in schedule():
        trial(out, seed, gate, outage, lease, None, "patched")
        if gate == "/finish:after":
            trial(out, seed, gate, outage, lease, stock, "stock")
    mutants(out)


if __name__ == "__main__":
    main()
