"""Compare hooks-off stock and patched workers on the native queue."""
import argparse
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "benchmarks" / "phase5"))
from sanity import window
from launch import api, coordinator

STOCK = "3bf458e18346edfe6cb6bebfe23cfb6422152723"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("out", type=Path)
    args = parser.parse_args()
    out = args.out.resolve()
    out.mkdir()
    stock = out / "stock-compute-api.py"
    stock.write_bytes(subprocess.check_output(["git", "show", f"{STOCK}:compute_api.py"], cwd=ROOT))
    with patch.dict(os.environ, {}, clear=True), patch.object(api, "main") as entry:
        coordinator()
        entry.assert_called_once_with()
    commit = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    (out / "machine.json").write_text(json.dumps(dict(machine=platform.platform(), cores=os.cpu_count(),
        stock=STOCK, patched=commit, hook_unset_stock_dispatch=True), indent=2)+"\n")
    for index, (arm, n) in enumerate((("main",1), ("patched",1), ("patched",8), ("main",8))):
        row = window(out, arm, n, 78400+n, 60, index+1, stock)
        with (out / "runs.jsonl").open("a") as stream:
            stream.write(json.dumps(row)+"\n")
        print(json.dumps(row), flush=True)


if __name__ == "__main__":
    main()
