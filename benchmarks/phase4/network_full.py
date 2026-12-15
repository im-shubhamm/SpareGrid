"""Run the Phase 4 campaign sequentially and preserve every trial."""
import argparse
from collections import Counter
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import tempfile

from network_smoke import ROOT, append, scenario


def schedule():
    """Yield deterministic case descriptions; paired arms share a seed."""
    # Retain every endpoint/duration cell, with balanced variants in the tail.
    for number in range(1, 11):
        count = 90 if number in (1, 3) else 54 if number == 9 else 50
        for index in range(count):
            yield number, index, "concurrent", 4, 81000 + 100 * number + index
        for index in range(20):
            ordinal = index if number != 9 else (index * 5) % 54
            yield number, ordinal, "serialized", 4, 83000 + 100 * number + index
        stock_ordinals = (0, *range(1, 20, 2)) if number in (3, 4, 6) else (0, 1)
        for index in stock_ordinals:
            yield number, index, "concurrent", 20, 85000 + 100 * number + index


def completed(root):
    journal = root / "runs.jsonl"
    if not journal.exists():
        return set()
    keys = [(row["seed"], row["audit"], row["control"])
            for row in map(json.loads, journal.read_text().splitlines())]
    if len(keys) != len(set(keys)):
        raise ValueError(f"duplicate completed arms in {journal}")
    return set(keys)


VARIANTS = {
    1: {"latency-jitter"}, 2: {"request-drop", "request-reset"}, 3: {"lost-reply"},
    4: {"held-pre-submit"}, 5: {"slow-compute"}, 6: {"partition"}, 7: {"wall-clock-skew"},
    8: {"duplicate-reordered"}, 9: {"partial", "html-502", "html-504", "empty", "truncated",
                                  "empty-object", "wrong-shape", "missing-field", "wrong-type"},
    10: {"trickle"},
}


def case_cell(case):
    number, ordinal, mode, lease, _ = case
    endpoint, variant = scenario(number, ordinal, expanded=True)
    return number, endpoint, variant, "long" if ordinal % 2 else "short", mode, lease


def preflight(cases, done):
    if len({case[-1] for case in cases}) != len(cases):
        raise ValueError("duplicate scheduled seeds")
    keys = {(seed, mode, control) for _, _, mode, _, seed in cases for control in (False, True)}
    if not done <= keys:
        raise ValueError("checkpoint contains unknown seeds or audit modes")
    plan = Counter()
    already = Counter()
    pending = []
    for case in cases:
        number, ordinal, mode, lease, seed = case
        if number not in VARIANTS or ordinal < 0 or mode not in ("concurrent", "serialized") or lease not in (4, 20):
            raise ValueError(f"invalid schedule data: {case}")
        cell = case_cell(case)
        if cell[1] not in ("/claim", "/renew", "/finish") or cell[2] not in VARIANTS[number]:
            raise ValueError(f"invalid fault: {case} resolved to {cell}")
        plan[cell] += 1
        missing = tuple(control for control in (False, True) if (seed, mode, control) not in done)
        if missing:
            pending.append((case, missing))
        else:
            already[cell] += 1

    shortages = []
    for number in VARIANTS:
        def count(*, endpoint=None, duration=None, mode="concurrent", lease=4):
            return sum(n for (s, e, _, d, m, l), n in plan.items()
                       if s == number and m == mode and l == lease
                       and (endpoint is None or endpoint == e)
                       and (duration is None or duration == d))
        if number in (1, 3):
            for endpoint in ("/claim", "/renew", "/finish"):
                for duration in ("short", "long"):
                    if count(endpoint=endpoint, duration=duration) < 15:
                        shortages.append(f"{number} {endpoint} {duration}: fewer than 15")
        elif count() < 50:
            shortages.append(f"{number}: fewer than 50 concurrent 4s pairs")
        if count(mode="serialized") < 20:
            shortages.append(f"{number}: fewer than 20 serialized pairs")
        if number in (3, 4, 6) and count(duration="long", lease=20) < 10:
            shortages.append(f"{number}: fewer than 10 stock long pairs")
    return pending, plan, already, shortages


def pilots(cases, pending, done):
    covered = {case_cell(case) for case in cases
               if all((case[-1], case[2], arm) in done for arm in (False, True))}
    selected = []
    for case, missing in pending:
        cell = case_cell(case)
        if cell not in covered:
            covered.add(cell)
            selected.append((case, missing))
    return selected


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path)
    parser.add_argument("--case", type=int, help="Run a single scheduled seed")
    parser.add_argument("--resume", action="store_true", help="Continue a checkpoint at the same commit")
    parser.add_argument("--previous", action="append", type=Path, default=[],
                        help="Read completed arms from this earlier segment without changing it")
    parser.add_argument("--dry-run", action="store_true", help="Print plan without starting processes")
    parser.add_argument("--pilots", action="store_true", help="Run the first missing pair in each new cell")
    args = parser.parse_args()
    root = args.out.resolve()
    done = completed(root)
    for previous in args.previous:
        prior = completed(previous)
        if done & prior:
            parser.error("completed arms overlap campaign segments")
        done |= prior
    cases = list(schedule())
    pending, plan, already, shortages = preflight(cases, done)
    if args.dry_run or shortages:
        print("scenario | endpoint | variant | duration | audit | lease_s | planned | complete | pending")
        for cell, count in sorted(plan.items()):
            print(" | ".join(map(str, (*cell, count, already[cell], count - already[cell]))))
        print(f"Scheduled {len(cases)} distinct seeds. {sum(already.values())} complete pairs, "
              f"{sum(len(arms) for _, arms in pending)} remaining arms.")
        if shortages:
            parser.error("; ".join(shortages))
        return
    root.mkdir(exist_ok=args.resume)
    commit = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    machine_file = root / "machine.json"
    machine = dict(platform=platform.platform(), cores=os.cpu_count(), python=platform.python_version(),
                   commit=commit)
    if machine_file.exists():
        if json.loads(machine_file.read_text()) != machine:
            parser.error("checkpoint commit or machine differs")
    else:
        machine_file.write_text(json.dumps(machine, indent=2) + "\n")
    if (root / "stopped.jsonl").exists():
        parser.error("preserve the stopped run and diagnose its failure before rerunning")
    if args.case is not None:
        pending = [(case, arms) for case, arms in pending if case[-1] == args.case]
        if not pending:
            parser.error("seed is absent from the remaining campaign")
    elif args.pilots:
        pending = pilots(cases, pending, done)
    for (number, ordinal, mode, lease, seed), missing in pending:
        for control in missing:
            name = f"{seed}-{mode}-{'control' if control else 'fault'}"
            folder = root / name
            if folder.exists():
                result = folder / "result.json"
                if result.exists():
                    append(root / "runs.jsonl", **json.loads(result.read_text()))
                    continue
                interrupted = root / "interrupted"
                interrupted.mkdir(exist_ok=True)
                preserved = Path(tempfile.mkdtemp(prefix=f"{name}-", dir=interrupted))
                folder.rename(preserved / name)
            env = dict(os.environ, P4_LEASE=str(lease))
            program = (
                "import sys; from pathlib import Path; from network_smoke import one; "
                "one(Path(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3]), "
                "int(sys.argv[4]), sys.argv[5], sys.argv[6] == 'True', expanded=True)"
            )
            try:
                subprocess.run(
                    [sys.executable, "-c", program, str(root / name), str(seed),
                     str(number), str(ordinal), mode, str(control)],
                    env=env, cwd=Path(__file__).resolve().parent, check=True,
                )
            except subprocess.CalledProcessError as error:
                append(root / "stopped.jsonl", seed=seed, ordinal=ordinal, scenario=number,
                       audit=mode, lease=lease, control=control, case=name,
                       exit_code=error.returncode)
                raise SystemExit(f"Stopped at seed {seed}. Evidence: {root / name}")
            result = json.loads((root / name / "result.json").read_text())
            append(root / "runs.jsonl", **result)
            print(f"Completed {name}", flush=True)


if __name__ == "__main__":
    main()
