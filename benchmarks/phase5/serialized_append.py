"""Supplementary one-seed probe for the separate file-based observer."""
import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import random
import secrets
import socket
import subprocess
import sys
from threading import local
from unittest.mock import patch

from launch import ROOT, api
from smoke import jsonfile, jsonlines, read, stop, until


def serve():
    import coordinator_history
    original = coordinator_history.history_handler
    history_path = Path(os.environ["SPAREGRID_HISTORY"])
    flags = local()
    open_path = Path.open

    def intercept(path, mode="r", *args, **kwargs):
        if mode == "a" and path == history_path and getattr(flags,"finish",False):
            Path(os.environ["P5_APPEND_MARKER"]).touch()
            from threading import Event
            Event().wait()
        return open_path(path, mode, *args, **kwargs)

    def wire(handler, queue, destination):
        observed = original(handler, queue, destination)

        class PausedAppend(observed):
            def record(self, op, action):
                flags.finish = op == "finish"
                try:
                    return super().record(op, action)
                finally:
                    flags.finish = False

        return PausedAppend

    with patch.object(Path,"open",intercept), patch.object(coordinator_history,"history_handler",wire):
        api.coordinator()


def run(out, seed):
    print(f"seed={seed} boundary=serialized-file-before-append", flush=True)
    out = out.resolve()
    out.mkdir()
    db = out / "queue.db"
    original, resumed = (out / name for name in ("original.jsonl", "restarted.jsonl"))
    marker = out / "append.gate"
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    env = dict(os.environ, SPAREGRID_OWNER_TOKEN=secrets.token_urlsafe(32),
               SPAREGRID_OWNER_TOKEN_SHA256="", SPAREGRID_DB=str(db), BIND="127.0.0.1",
               PORT=str(port), SPAREGRID_URL=f"http://127.0.0.1:{port}",
               SPAREGRID_TRANSACTION_HISTORY="0", P5_APPEND_MARKER=str(marker))
    with ExitStack() as stack:
        stack.enter_context(patch.dict(os.environ,env))

        def start(history, command):
            log = stack.enter_context(history.with_suffix(".log").open("wb"))
            process = subprocess.Popen([sys.executable,*command], cwd=ROOT,
                env=dict(env,SPAREGRID_HISTORY=str(history)),stdout=log,stderr=log)
            stack.callback(stop,process)

            def ready():
                if process.poll() is not None:
                    raise RuntimeError("Serialized coordinator exited")
                try:
                    with socket.create_connection(("127.0.0.1",port),timeout=.1):
                        return True
                except OSError:
                    return False
            until(ready)
            return process

        process = start(original,[str(Path(__file__).resolve()),"--serve"])
        invite = api.request("/pair/create",{})["code"]
        worker = api.request("/pair/redeem",dict(name="serialized-probe",code=invite),anonymous=True)
        worker["url"] = env["SPAREGRID_URL"]
        source = random.Random(seed).randbytes(4096)
        digest = hashlib.sha256(source).hexdigest()
        task = api.request("/jobs",dict(kind="checksum",input=base64.b64encode(source).decode()))["id"]
        claim = api.request("/claim",dict(kinds=["checksum"]),credentials=worker)["job"]
        payload = dict(id=task, lease=claim["lease"], attempt=claim["attempt"],
                       protocol_version=2, result=digest)
        executor = stack.enter_context(ThreadPoolExecutor(max_workers=1))
        reply = executor.submit(api.request,"/finish",payload,credentials=worker,timeout=30)
        until(marker.exists)
        assert stop(process) == -9
        try:
            reply.result()
        except (api.HTTPException,OSError) as error:
            disconnect = type(error).__name__
        else:
            raise AssertionError("Finish unexpectedly acknowledged before append")
        assert all(row["op"]!="finish" for row in jsonlines(original))
        start(resumed,[str(ROOT / "compute_api.py"),"serve"])
        persisted = api.request("/jobs/"+task)
        assert persisted["state"] == "complete" and persisted["result"] == digest
        assert read(db,"SELECT kind FROM task_events WHERE job=? AND kind='complete'",(task,)) == [{"kind":"complete"}]
        jsonfile(out / "result.json",dict(seed=seed, committed_result_survived=True,
                 terminal_events=1, finish_record_present=False, client_error=disconnect))


if __name__ == "__main__":
    if sys.argv[1:] == ["--serve"]:
        serve()
    else:
        parser = argparse.ArgumentParser()
        parser.add_argument("out",type=Path)
        run(parser.parse_args().out,75101)
