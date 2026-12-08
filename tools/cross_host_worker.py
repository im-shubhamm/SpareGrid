"""Run one independent worker for the staging cross-host recovery drill."""
import base64
import hashlib
import os
from pathlib import Path
import re
import sys
import time
from urllib.parse import urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from compute_api import request

FIXTURE = b"SpareGrid cross-host recovery fixture"


def main():
    url = os.environ["SPAREGRID_URL"].rstrip("/")
    expected_job = os.environ["SPAREGRID_EXPECTED_JOB"]
    invite = os.environ.pop("SPAREGRID_DRILL_INVITE")
    parsed = urlsplit(url)
    if (parsed.scheme != "https" or not parsed.hostname or parsed.username
            or parsed.password or parsed.query or parsed.fragment):
        raise SystemExit("Provide an HTTPS staging coordinator URL.")
    if not invite or not re.fullmatch(r"[a-f0-9]{32}", expected_job):
        raise SystemExit("Missing invite or invalid fixture job ID.")
    worker = request("/pair/redeem", {"name": "GitHub Actions Linux worker", "code": invite},
                     anonymous=True)
    if not isinstance(worker, dict) or not isinstance(worker.get("token"), str):
        raise SystemExit("The one-time worker invite could not be redeemed.")
    credentials = {**worker, "url": url}
    deadline = time.monotonic() + 70
    while time.monotonic() < deadline:
        task = request("/claim", {"kinds": ["checksum"]}, credentials=credentials)["job"]
        if task:
            if (task["id"] != expected_job or task["kind"] != "checksum"
                    or base64.b64decode(task["input"], validate=True) != FIXTURE):
                raise SystemExit("Claimed task did not match the authorized synthetic fixture.")
            if task["attempt"] < 2:
                raise SystemExit("Fixture was not previously assigned.")
            result = hashlib.sha256(FIXTURE).hexdigest()
            completion = request(
                "/finish", {"id": expected_job, "lease": task["lease"], "result": result},
                credentials=credentials,
            )
            if completion.get("accepted") is not True:
                raise SystemExit("Coordinator rejected the Linux worker's result.")
            print("Linux worker published the expected checksum after reassignment.")
            return
        time.sleep(1)
    raise SystemExit("No expired fixture lease became available.")


if __name__ == "__main__":
    main()
