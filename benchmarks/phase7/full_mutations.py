"""Baseline and negative controls for Phase 7's duplicate-claim and stale-finish checks."""
import argparse
from contextlib import ExitStack
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import time
from urllib.error import HTTPError

import full
import smoke
from smoke import insist, local_port, pg, write_json, write_jsonl


class Probe(smoke.Trial):
    def run_probe(self, mutation, enabled):
        with ExitStack() as stack:
            self.stack = stack
            port_a, port_b, port_proxy = (local_port() for _ in range(3))
            self.start("coordinator-a", port_a)
            self.start("coordinator-b", port_b, ("coordinator", str(self.gate), "--mutant", mutation) if enabled else None)
            self.start("proxy", port_proxy, ("proxy", str(self.proxy_trace), "--route", str(self.route)),
                       dict(SPAREGRID_UPSTREAMS=f"127.0.0.1:{port_a},127.0.0.1:{port_b}"))
            self.url = f"http://127.0.0.1:{port_proxy}"
            first, second = self.pair("first"), self.pair("second")
            self.create_work()
            self.pin(f"127.0.0.1:{port_a}")
            self.wait_for_ready()
            if mutation == "duplicate-claim":
                held = self.claim(first)
                self.pin(f"127.0.0.1:{port_b}")
                self.wait_for_ready()
                other = self.claim(second)
                caught = other["id"] == held["id"]
                info = dict(first=self.identity(held), second=self.identity(other),
                            check="two workers got the same task during an unexpired lease" if caught else None)
            else:
                past = self.queue.claim(first["id"], ["checksum"], seconds=0.01)
                time.sleep(0.03)
                second_job = self.claim(second)
                insist(second_job["id"] == past["id"] and second_job["attempt"] > past["attempt"],
                       "stale finish negative control missed its takeover")
                self.pin(f"127.0.0.1:{port_b}")
                self.wait_for_ready()
                try:
                    self.finish(first, past)
                except HTTPError as error:
                    insist(error.code == 409, "unexpected stale probe status")
                    caught = False
                    status = error.code
                else:
                    caught = True
                    status = 200
                info = dict(old=self.identity(past), new=self.identity(second_job), status=status,
                            check="superseded finish returned HTTP 200" if caught else None)

            records = self.queue.export_history()
            write_jsonl(self.directory / "history.jsonl", records)
            try:
                checker = smoke.check(records)
            except smoke.Violation as error:
                write_jsonl(self.directory / "failure-prefix.jsonl", records[:error.line])
                checker = str(error)
            insist(caught == enabled and isinstance(checker, str) == enabled,
                   "mutation and baseline verdicts disagreed with expectations")
            return dict(seed=self.seed, mutant=mutation, enabled=enabled, checker=checker, probe=info)

    def wait_for_ready(self):
        def run():
            try:
                return self.send("/ready")["ready"]
            except HTTPError as error:
                if error.code != 503:
                    raise
                return False
        smoke.await_value(run)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--product", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    full.configure(args.product.resolve())
    args.output.mkdir(parents=True)
    for seed, mutant in enumerate(("duplicate-claim", "stale-finish"), 87201):
        for enabled in (False, True):
            print(f"seed={seed} mutant={mutant} enabled={enabled}", flush=True)
            folder = (args.output / str(seed) / ("mutant" if enabled else "baseline")).resolve()
            folder.mkdir(parents=True)
            with TemporaryDirectory(prefix="sg7-", dir="/tmp") as path:
                db = Path(path)
                subprocess.run(["initdb", "-D", str(db / "data"), "-A", "trust", "-U", "sparegrid",
                                "--no-locale", "--encoding=UTF8"], check=True, stdout=subprocess.DEVNULL)
                pg(db, "start")
                try:
                    trial = Probe(seed, mutant, "negative-control", folder, db, args.product.resolve())
                    smoke.migrate(trial.queue.dsn, history=True)
                    result = trial.run_probe(mutant, enabled)
                    write_json(folder / "result.json", result)
                    print(json.dumps(result), flush=True)
                finally:
                    pg(db, "stop")
                    (folder / "postgres.log").write_bytes((db / "postgres.log").read_bytes())


if __name__ == "__main__":
    main()
