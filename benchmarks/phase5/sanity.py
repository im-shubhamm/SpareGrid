"""Single-window no-hook throughput comparison with live stock workers."""
import argparse
import base64
from contextlib import ExitStack, closing
import hashlib
import json
import os
from pathlib import Path
import platform
import random
import secrets
import socket
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
from unittest.mock import patch

from launch import ROOT, append, api, coordinator
from smoke import stop, until
from full import PATCHED, STOCK


def window(out, arm, n, seed, seconds, repetition, stock):
    print(f"seed={seed} arm={arm} workers={n}", flush=True)
    with ExitStack() as stack:
        directory = Path(stack.enter_context(TemporaryDirectory()))
        db = directory / "queue.db"
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            port = listener.getsockname()[1]
        url = f"http://127.0.0.1:{port}"
        env = dict(os.environ, BIND="127.0.0.1", PORT=str(port), SPAREGRID_URL=url,
                   SPAREGRID_OWNER_TOKEN=secrets.token_urlsafe(32), SPAREGRID_OWNER_TOKEN_SHA256="",
                   SPAREGRID_HISTORY="", SPAREGRID_TRANSACTION_HISTORY="0", SPAREGRID_DB=str(db))
        env.pop("SPAREGRID_PHASE5_HOOK", None)
        env["PYTHONPATH"] = str(ROOT)
        stack.enter_context(patch.dict(os.environ, env, clear=True))

        def launch(source, args, name):
            log = stack.enter_context((out / f"{arm}-{n}-{repetition}-{name}.log").open("wb"))
            process = subprocess.Popen([sys.executable, str(source), *args], env=env,
                                       cwd=ROOT, stdout=log, stderr=log)
            stack.callback(stop, process)
            return process

        source = stock if arm == "main" else Path(__file__).with_name("launch.py")
        coordinator_process = launch(source, ["serve"], "server")

        def ready():
            if coordinator_process.poll() is not None:
                raise RuntimeError("Coordinator exited before listening; see the server log")
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=.1):
                    return True
            except OSError:
                return False
        until(ready)
        for index in range(n):
            invite = api.request("/pair/create", {})["code"]
            cred = api.request("/pair/redeem", dict(name=f"worker-{index}", code=invite), anonymous=True)
            path = directory / str(index)
            path.write_text(json.dumps(dict(cred, url=url)))
            launch(stock if arm == "main" else ROOT / "compute_api.py", ["work", "--credentials", str(path), "--kind", "checksum"],
                   f"worker-{index}")
        rng = random.Random(seed)
        data = rng.randbytes(4096)
        value = base64.b64encode(data).decode()
        expected = hashlib.sha256(data).hexdigest()
        body = {"tasks":[dict(kind="checksum", input=value, label=f"file-{i}") for i in range(32)]}
        start = time.time()
        deadline = time.monotonic() + seconds
        submitted = 0
        while time.monotonic() < deadline:
            with closing(sqlite3.connect(db)) as conn:
                queued = conn.execute("SELECT COUNT(*) FROM jobs WHERE state='queued'").fetchone()[0]
            if queued < 32:
                api.request("/batches", body, timeout=15)
                submitted += len(body["tasks"])
            else:
                time.sleep(.05)
        with closing(sqlite3.connect(db)) as conn:
            done = conn.execute("""SELECT COUNT(*) FROM task_events WHERE kind='complete'
                                AND created BETWEEN ? AND ?""", (start, start+seconds)).fetchone()[0]
            mismatches = conn.execute("SELECT COUNT(*) FROM jobs WHERE state='complete' AND result != ?",
                                      (json.dumps(expected),)).fetchone()[0]
        assert mismatches == 0
        return dict(seed=seed, arm=arm, workers=n, repetition=repetition, window_s=seconds, accepted=done,
                    submitted=submitted, tasks_per_second=done/seconds)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("out", type=Path)
    args = parser.parse_args()
    out = args.out.resolve()
    out.mkdir()
    for path in ("compute_api.py", "compute_queue.py", "compute_workloads.py",
                 "transaction_history.py", "coordinator_history.py", "protocol.py"):
        ref = PATCHED if path == "compute_api.py" else STOCK
        original = subprocess.check_output(["git", "show", f"{ref}:{path}"], cwd=ROOT)
        assert original == (ROOT / path).read_bytes(), f"Unexpected source: {path}"
    stock = out / "stock-compute-api.py"
    stock.write_bytes(subprocess.check_output(["git", "show", f"{STOCK}:compute_api.py"], cwd=ROOT))
    with patch.dict(os.environ, {}, clear=True), patch.object(api, "main") as stock_main:
        coordinator()
        stock_main.assert_called_once_with()
    (out / "machine.json").write_text(json.dumps(dict(machine=platform.platform(), cores=os.cpu_count(),
        stock=STOCK, patched=PATCHED, hook_unset_stock_dispatch=True), indent=2))
    for n in (1,8):
        for index, arm in enumerate(("main","patched","patched","main","main","patched")):
            with (out / "host-state.log").open("a") as file:
                print(f"workers={n} arm={arm} window={index+1} load={os.getloadavg()}", file=file, flush=True)
                subprocess.run(["vm_stat"], stdout=file, check=True)
            result = window(out, arm, n, 76300+n+index//2, 60, index+1, stock)
            append(out / "runs.jsonl", **result)
            print(json.dumps(result), flush=True)


if __name__ == "__main__":
    main()
