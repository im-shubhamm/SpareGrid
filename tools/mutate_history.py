"""Challenge the history checker with isolated coordinator source mutations."""
import argparse
import base64
from collections import Counter
import json
import os
from pathlib import Path
import random
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch
from urllib.error import HTTPError

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import coordinator_history
import transaction_history
from tests.test_coordinator import CoordinatorTests
from tools.check_history import Violation, check

MUTATIONS = {
    "expired-finish": ("AND state='running' AND expires>?\"\"\",\n                (state, encoded",
                       "AND state='running' AND ? >= 0\"\"\",\n                (state, encoded"),
    "no-lease-id": ("WHERE id=? AND worker=? AND lease=? AND (? IS NULL OR attempts=?)\n                AND state='running' AND expires>?\"\"\",",
                    "WHERE id=? AND worker=? AND ? IS NOT NULL AND (? IS NULL OR attempts=?)\n                AND state='running' AND expires>?\"\"\","),
    "claim-live-task": ("state='queued' OR (state='running' AND expires<=?)", "state='queued' OR (state='running' AND ? >= 0)"),
    "expired-renew": ("AND state='running' AND expires>? AND renew_until>?",
                      "AND state='running' AND ? >= 0 AND renew_until>?"),
    "revoke-keeps-lease": ("WHERE worker=? AND state='running' AND expires>?\"\"\", (now, worker, now))",
                          "WHERE worker=? AND state='running' AND expires>? AND 0\"\"\", (now, worker, now))"),
}


def probe(name, seed, directory, *, concurrent=False):
    rng = random.Random(seed)
    # The same seeds choose fixture bytes, worker names and a small clock jitter
    # in each arm. A controlled clock keeps the boundary probes deterministic.
    now = [1000 + rng.random()]
    path = directory / f"{seed}.jsonl"
    case = CoordinatorTests()
    options = {"SPAREGRID_HISTORY": "" if concurrent else str(path.resolve()),
               "SPAREGRID_TRANSACTION_HISTORY": "1" if concurrent else ""}
    clock_module = transaction_history if concurrent else coordinator_history
    with patch.dict(os.environ, options), patch.object(
        clock_module, "time", SimpleNamespace(time=lambda: now[0]),
    ):
        try:
            case.setUp()
            first, second = [case.pair(str(rng.getrandbits(32))) for _ in range(2)]
            case.request("/batches", {"tasks":[{"kind":"checksum","label":str(seed),
                "input":base64.b64encode(rng.randbytes(64)).decode()}]})
            claim = case.claim(first)
            token = {key:claim[key] for key in ("id","lease","attempt","protocol_version")}
            if name in ("expired-finish","expired-renew"):
                now[0] += claim["remaining_seconds"]+rng.uniform(.01,.5)
            if name in ("expired-finish","no-lease-id","expired-renew"):
                operation = "/renew" if name=="expired-renew" else "/finish"
                if name=="no-lease-id":
                    token["lease"] += "-wrong"
                try:
                    case.request(operation,dict(token,result="wrong"),credentials=first)
                except HTTPError as error:
                    if error.code!=409:
                        raise
            elif name=="claim-live-task":
                case.claim(second)
            elif name=="revoke-keeps-lease":
                case.request("/workers/"+first["id"]+"/revoke", {})
            case.request("/pool")
            records = (transaction_history.export(case.database, path) if concurrent
                       else [json.loads(line) for line in path.read_text().splitlines()])
            try:
                check(records)
            except Violation as error:
                return str(error), records[:error.line]
            return None, []
        finally:
            case.doCleanups()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("destination",type=Path)
    parser.add_argument("--child",choices=MUTATIONS)
    parser.add_argument("--concurrent",action="store_true")
    args = parser.parse_args()
    out=args.destination.resolve()
    out.mkdir(parents=True,exist_ok=False)
    if args.child:
        reasons=Counter()
        with (out/"runs.jsonl").open("a") as report:
            for seed in range(73001,73061):
                reason,prefix=probe(args.child,seed,out,concurrent=args.concurrent)
                report.write(json.dumps(dict(seed=seed,check="history" if reason else None,reason=reason))+"\n")
                if reason and not (out/"first-invalid-prefix.jsonl").exists():
                    (out/"first-invalid-prefix.jsonl").write_text(
                        "".join(json.dumps(row)+"\n" for row in prefix))
                reasons[reason]+=1
        print(args.child,dict(reasons),flush=True)
        return
    (out/"source.txt").write_text(subprocess.check_output(["git","rev-parse","HEAD"],cwd=ROOT,text=True))
    for name,(old,new) in MUTATIONS.items():
        with TemporaryDirectory() as tmp:
            directory=Path(tmp)
            for file in ("compute_queue.py","compute_api.py","coordinator_history.py",
                         "compute_workloads.py","protocol.py","transaction_history.py"):
                shutil.copy2(ROOT/file,directory/file)
            for folder in ("tests","tools"):
                shutil.copytree(ROOT/folder,directory/folder)
            target=directory/"compute_queue.py"
            source=target.read_text()
            assert old in source,name
            mutated = source.replace(old,new)
            if name == "claim-live-task":
                mutated = mutated.replace("(state='queued' OR expires<=?)", "(state='queued' OR ? >= 0)")
            target.write_text(mutated)
            flags = ["--concurrent"] if args.concurrent else []
            subprocess.run([sys.executable,str(directory/"tools/mutate_history.py"),
                            str(out/name),"--child",name,*flags],cwd=directory,check=True)


if __name__=="__main__":
    main()
