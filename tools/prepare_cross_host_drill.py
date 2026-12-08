"""Prepare one synthetic lease handoff for the GitHub Actions worker."""
import base64
import json
import os
import sys
from pathlib import Path
from urllib.parse import urlsplit

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from compute_api import request

FIXTURE = b"SpareGrid cross-host recovery fixture"
LEASE_FILE = Path(__file__).resolve().parents[1] / ".sparegrid-local" / "cross-host-lease.json"


def main():
    url = os.environ.get("SPAREGRID_URL", "").rstrip("/")
    parsed = urlsplit(url)
    if parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password:
        raise SystemExit("Set SPAREGRID_URL to the HTTPS coordinator URL.")
    if not os.environ.get("SPAREGRID_OWNER_TOKEN"):
        raise SystemExit("Set SPAREGRID_OWNER_TOKEN in this terminal session.")
    if LEASE_FILE.parent.is_symlink():
        raise SystemExit("The local drill directory cannot be a symlink.")
    if LEASE_FILE.exists() or LEASE_FILE.is_symlink():
        raise SystemExit("A local drill lease file already exists. Verify or remove it before starting another drill.")

    pool = request("/pool")
    counts = pool["counts"]
    if counts.get("running", 0) or counts.get("queued", 0) > 1:
        raise SystemExit("Drain other queued and running tasks before preparing this isolated drill.")
    active = [worker.get("name", "worker") for worker in pool["workers"]
              if worker["state"] in ("ready", "busy")]
    if active:
        raise SystemExit("Pause active workers before preparing the drill: " + ", ".join(active))

    fixture_batches = []
    if counts.get("queued", 0):
        for candidate in pool["batches"]:
            batch = request("/batches/" + candidate)
            if (len(batch["tasks"]) == 1
                    and batch["tasks"][0]["label"] == "synthetic recovery fixture"
                    and batch["tasks"][0]["kind"] == "checksum"
                    and batch["tasks"][0]["state"] == "queued"):
                fixture_batches.append((candidate, batch["tasks"][0]["id"]))
        if len(fixture_batches) != 1:
            raise SystemExit("The only queued task must be the single synthetic recovery fixture batch.")

    worker_id = None
    batch_id = None
    try:
        mac_code = request("/pair/create", {})["code"]
        mac = request("/pair/redeem", {"name": "Mac recovery drill worker", "code": mac_code},
                      anonymous=True)
        worker_id = mac["id"]
        mac = {**mac, "url": url}

        invite = request("/pair/create", {})["code"]
        if fixture_batches:
            batch_id, expected_job = fixture_batches[0]
        else:
            task = {"kind": "checksum", "label": "synthetic recovery fixture",
                    "input": base64.b64encode(FIXTURE).decode("ascii")}
            batch_id = request("/batches", {"tasks": [task]})["id"]
            expected_job = request("/batches/" + batch_id)["tasks"][0]["id"]
        claimed = request("/claim", {"kinds": ["checksum"]}, credentials=mac)["job"]
        if (not claimed or claimed["attempt"] != 1 or claimed["id"] != expected_job):
            raise RuntimeError("The Mac drill worker did not claim the synthetic fixture.")

        LEASE_FILE.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        LEASE_FILE.parent.chmod(0o700)
        descriptor = os.open(LEASE_FILE, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(descriptor, "w") as saved:
            json.dump({"url": url, "worker": mac, "batch": batch_id,
                       "job": claimed["id"], "lease": claimed["lease"]}, saved)

        print("Drill prepared. Start the GitHub Actions workflow within 10 minutes.")
        print("Coordinator:", url)
        print("Expected job:", claimed["id"])
        print("After the Actions run succeeds, run: python3 tools/verify_cross_host_fencing.py")
        print("Private stale-lease data is saved under the ignored .sparegrid-local directory.")
        print("GitHub Actions secret name: SPAREGRID_DRILL_INVITE")
        print("One-time invite (keep private; paste only into that repository secret):")
        print(invite)
        print("The first lease expires after 20 seconds. Do not share the owner token.")
    except Exception:
        LEASE_FILE.unlink(missing_ok=True)
        cleanup_errors = []
        if batch_id:
            try:
                request("/batches/" + batch_id + "/cancel", {})
            except Exception as error:
                cleanup_errors.append("cancel batch: " + type(error).__name__)
        if worker_id:
            try:
                request("/workers/" + worker_id + "/revoke", {})
            except Exception as error:
                cleanup_errors.append("revoke worker: " + type(error).__name__)
        if cleanup_errors:
            print("Automatic cleanup was incomplete (" + "; ".join(cleanup_errors) +").",
                  file=sys.stderr)
        raise


if __name__ == "__main__":
    main()
