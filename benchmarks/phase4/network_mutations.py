"""Bounded network replay checks on stock and isolated mutated source."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from tools.mutate_history import MUTATIONS as HISTORY_MUTATIONS

MUTATIONS = {
    "finish-replay-disabled": ("return db.execute(\"\"\"SELECT 1 FROM jobs WHERE id=? AND worker=? AND lease=?\n"
                               "                AND (? IS NULL OR attempts=?) AND state=? AND result=?\"\"\",",
                               "return db.execute(\"\"\"SELECT 1 FROM jobs WHERE id=? AND worker=? AND lease=?\n"
                               "                AND (? IS NULL OR attempts=?) AND state=? AND result=? AND 0\"\"\","),
    "superseded-finish": ("AND state='running' AND expires>?\"\"\",\n                (state, encoded",
                          "AND (state='running' OR state='complete') AND ?>=0\"\"\",\n                (state, encoded"),
    "claim-replay-replaced": ("return self.claim_response(active, active[\"lease\"], active[\"attempts\"],",
                              "return self.claim_response(active, uuid4().hex, active[\"attempts\"],"),
    "expired-renewal": HISTORY_MUTATIONS["expired-renew"],
}


def child(name, destination):
    from hashlib import sha256
    import random
    from types import SimpleNamespace
    from unittest.mock import patch
    from urllib.error import HTTPError
    import transaction_history
    from tests.test_coordinator import CoordinatorTests
    from tools.check_history import Violation, check

    case = CoordinatorTests()
    decisions = []
    seed = 88001 + list(MUTATIONS).index(name)
    now = [1000 + random.Random(seed).random()]
    print(f"seed={seed} mutation={name} arm={destination.name}", flush=True)
    with patch.dict(os.environ, {"SPAREGRID_HISTORY": "", "SPAREGRID_TRANSACTION_HISTORY": "1"}), \
         patch.object(transaction_history, "time", SimpleNamespace(time=lambda: now[0])):
        try:
            case.setUp()
            first, peer = case.pair("replay"), case.pair("peer")
            case.submit()
            old = case.claim(first)
            completion = {key: old[key] for key in ("id", "lease", "attempt", "protocol_version")}
            completion["result"] = sha256(b"regression fixture").hexdigest()

            def deliver(path, body, worker):
                try:
                    reply = case.request(path, body, credentials=worker)
                except HTTPError as error:
                    status, reply = error.code, None
                else:
                    status = 200
                decisions.append({"endpoint": path, "status": status})
                return status, reply

            if name == "finish-replay-disabled":
                deliver("/finish", completion, first)
                # The transport discards the first acknowledgement.
                observed, _ = deliver("/finish", completion, first)
                expected, oracle = 200, "identical finish replay did not acknowledge the stored outcome"
            elif name == "claim-replay-replaced":
                reply = case.claim(first)
                observed = [reply["id"], reply["lease"], reply["attempt"]]
                expected = [old["id"], old["lease"], old["attempt"]]
                oracle = "repeat claim changed the grant identity"
            elif name == "expired-renewal":
                now[0] += old["remaining_seconds"] + .01
                observed, _ = deliver("/renew", completion, first)
                expected, oracle = 409, "expired renewal was accepted"
            else:
                now[0] += old["remaining_seconds"] + .01
                newer = case.claim(peer)
                assert newer["attempt"] > old["attempt"]
                observed, _ = deliver("/finish", completion, first)
                expected, oracle = 409, "superseded finish was accepted"

            records = transaction_history.export(case.database, destination / "history.jsonl")
            failure = None
            try:
                check(records)
            except Violation as error:
                failure = str(error)
                (destination / "checker-prefix.jsonl").write_text(
                    "".join(json.dumps(line) + "\n" for line in records[:error.line]))
            (destination / "result.json").write_text(json.dumps(
                {"seed": seed, "expected": expected, "observed": observed, "requests": decisions,
                 "detected": oracle if expected != observed else None, "checker": failure},
                indent=2) + "\n")
        finally:
            case.doCleanups()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path)
    parser.add_argument("--child", choices=MUTATIONS)
    args = parser.parse_args()
    out = args.out.resolve()
    out.mkdir()
    if args.child:
        child(args.child, out)
        return
    for name, (old, new) in MUTATIONS.items():
        for arm in ("stock", "mutant"):
            with TemporaryDirectory(prefix="sparegrid-p4-mutant-") as directory:
                copy = Path(directory)
                for file in ROOT.glob("*.py"):
                    shutil.copy2(file, copy)
                for folder in ("tests", "tools"):
                    shutil.copytree(ROOT / folder, copy / folder,
                                    ignore=shutil.ignore_patterns("__pycache__"))
                script = copy / "benchmarks" / "phase4" / Path(__file__).name
                script.parent.mkdir(parents=True)
                shutil.copy2(__file__, script)
                target = copy / "compute_queue.py"
                if arm == "mutant":
                    source = target.read_text()
                    assert source.count(old) == (2 if name == "claim-replay-replaced" else 1), name
                    source = source.replace(old, new)
                    if name == "superseded-finish":
                        # Bypass ownership only on the chosen UPDATE; keep binding arity.
                        head = "UPDATE jobs SET state=?,result=?\n                WHERE id=? AND worker=? AND lease=? AND (? IS NULL OR attempts=?)"
                        assert source.count(head) == 1
                        source = source.replace(head, head.replace("worker=? AND lease=? AND (? IS NULL OR attempts=?)",
                                                                     "? IS NOT NULL AND ? IS NOT NULL AND ? IS NOT NULL AND attempts>?"))
                    target.write_text(source)
                destination = out / f"{name}-{arm}"
                subprocess.run([sys.executable, str(script), str(destination), "--child", name],
                               cwd=copy, check=True)
                result = json.loads((destination / "result.json").read_text())
                print(name, arm, json.dumps(result), flush=True)
                if arm == "stock" and (result["detected"] or result["checker"]):
                    raise SystemExit("Stock probe failed; inspect the preserved history")


if __name__ == "__main__":
    main()
