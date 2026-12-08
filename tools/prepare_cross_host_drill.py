"""Prepare one synthetic lease handoff for the GitHub Actions worker."""
import base64
import os
import sys
from urllib.parse import urlsplit

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from compute_api import request

FIXTURE = b"SpareGrid cross-host recovery fixture"


def main():
    url = os.environ.get("SPAREGRID_URL", "").rstrip("/")
    parsed = urlsplit(url)
    if parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password:
        raise SystemExit("Set SPAREGRID_URL to the HTTPS coordinator URL.")
    if not os.environ.get("SPAREGRID_OWNER_TOKEN"):
        raise SystemExit("Set SPAREGRID_OWNER_TOKEN in this terminal session.")

    pool = request("/pool")
    counts = pool["counts"]
    if counts.get("queued", 0) or counts.get("running", 0):
        raise SystemExit("Drain queued and running tasks before preparing this isolated drill.")
    active = [worker.get("name", "worker") for worker in pool["workers"]
              if worker["state"] in ("ready", "busy")]
    if active:
        raise SystemExit("Pause active workers before preparing the drill: " + ", ".join(active))

    worker_id = None
    batch_id = None
    try:
        mac_code = request("/pair/create", {})["code"]
        mac = request("/pair/redeem", {"name": "Mac recovery drill worker", "code": mac_code},
                      anonymous=True)
        worker_id = mac["id"]
        mac = {**mac, "url": url}

        invite = request("/pair/create", {})["code"]
        task = {"kind": "checksum", "label": "synthetic recovery fixture",
                "input": base64.b64encode(FIXTURE).decode("ascii")}
        batch_id = request("/batches", {"tasks": [task]})["id"]
        claimed = request("/claim", {"kinds": ["checksum"]}, credentials=mac)["job"]
        if (not claimed or claimed["attempt"] != 1 or claimed["id"] not in
                {row["id"] for row in request("/batches/" + batch_id)["tasks"]}):
            raise RuntimeError("The Mac drill worker did not claim the synthetic fixture.")

        print("Drill prepared. Start the GitHub Actions workflow within 10 minutes.")
        print("Coordinator:", url)
        print("Expected job:", claimed["id"])
        print("GitHub Actions secret name: SPAREGRID_DRILL_INVITE")
        print("One-time invite (keep private; paste only into that repository secret):")
        print(invite)
        print("The first lease expires after 20 seconds. Do not share the owner token.")
    except Exception:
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
