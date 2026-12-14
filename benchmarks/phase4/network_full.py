"""Run the Phase 4 campaign sequentially and preserve every trial."""
import argparse
import json
import os
from pathlib import Path
import platform
import subprocess
import sys

from network_smoke import ROOT, append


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
        for index in (0, 1):
            yield number, index, "concurrent", 20, 85000 + 100 * number + index


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path)
    parser.add_argument("--case", type=int, help="Run a single scheduled seed")
    args = parser.parse_args()
    root = args.out.resolve()
    root.mkdir()
    commit = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    (root / "machine.json").write_text(json.dumps(dict(
        platform=platform.platform(), cores=os.cpu_count(), python=platform.python_version(),
        commit=commit), indent=2) + "\n")
    cases = list(schedule())
    if args.case is not None:
        cases = [case for case in cases if case[-1] == args.case]
        if not cases:
            parser.error("seed is absent from the campaign")
    for number, ordinal, mode, lease, seed in cases:
        for control in (False, True):
            name = f"{seed}-{mode}-{'control' if control else 'fault'}"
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
