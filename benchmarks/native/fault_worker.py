"""Run the ordinary worker loop and expose a private injection checkpoint."""
import json
import os
from pathlib import Path
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
import compute_api

marker = Path(sys.argv.pop(1))
phase = os.environ["BENCH_PHASE"]
request = compute_api.request
execute = compute_api.execute
claimed = None

def checkpoint():
    temporary = marker.with_suffix(".tmp")
    temporary.write_text(json.dumps({k: claimed[k] for k in ("id", "lease", "attempt")}))
    temporary.replace(marker)
    time.sleep(3600)

def traced_request(path, *args, **kwargs):
    global claimed
    if path == "/finish" and phase == "after_compute":
        checkpoint()
    response = request(path, *args, **kwargs)
    if path == "/claim" and response["job"]:
        claimed = response["job"]
        if phase == "after_claim":
            checkpoint()
    return response

def traced_execute(kind, source):
    if phase == "mid_task":
        split = int(os.environ["BENCH_SPLIT"])
        import hashlib
        partial = hashlib.sha256(source[:split])
        checkpoint()
        partial.update(source[split:])
        return partial.hexdigest()
    if phase == "after_compute":
        time.sleep(float(os.environ.get("BENCH_AFTER_COMPUTE_DELAY", "0")))
    return execute(kind, source)

compute_api.request = traced_request
compute_api.execute = traced_execute
compute_api.main()
