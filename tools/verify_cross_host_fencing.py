"""Verify that a stale Mac lease cannot overwrite the GitHub runner's result."""
import json
import os
from pathlib import Path
import sys
from urllib.error import HTTPError
from urllib.parse import urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from compute_api import request

LEASE_FILE = Path(__file__).resolve().parents[1] / ".sparegrid-local" / "cross-host-lease.json"


def main():
    if not LEASE_FILE.is_file() or LEASE_FILE.is_symlink():
        raise SystemExit("No private drill lease file found. Prepare a cross-host drill first.")
    if not os.environ.get("SPAREGRID_OWNER_TOKEN"):
        raise SystemExit("Set SPAREGRID_OWNER_TOKEN in this terminal session.")
    saved = json.loads(LEASE_FILE.read_text())
    parsed = urlsplit(saved.get("url", ""))
    if parsed.scheme != "https" or not parsed.hostname:
        raise SystemExit("The saved drill coordinator URL is invalid.")

    batch = request("/batches/" + saved["batch"], credentials={
        "url": saved["url"], "token": os.environ["SPAREGRID_OWNER_TOKEN"],
    })
    tasks = batch.get("tasks", [])
    linux_completed = any(
        event.get("kind") == "complete"
        and event.get("worker") == "GitHub Actions Linux worker"
        for event in batch.get("events", [])
    )
    if (len(tasks) != 1 or tasks[0]["id"] != saved["job"]
            or tasks[0]["state"] != "complete"
            or tasks[0]["attempts"] < 2
            or not linux_completed):
        raise SystemExit("The batch is not complete on the Linux worker yet; keep the lease file and retry later.")

    worker = saved["worker"]
    try:
        request("/finish", {"id": saved["job"], "lease": saved["lease"],
                             "result": "stale Mac lease result"}, credentials=worker)
    except HTTPError as error:
        if error.code != 409:
            raise
    else:
        raise SystemExit("The coordinator accepted a stale result; preserve the local evidence for investigation.")

    LEASE_FILE.unlink()
    print("PASS: the coordinator rejected the Mac's stale lease with HTTP 409.")
    print("The GitHub Actions result remains accepted; local drill credentials were removed.")


if __name__ == "__main__":
    main()
