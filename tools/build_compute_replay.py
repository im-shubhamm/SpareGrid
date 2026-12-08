"""Create a standalone SpareGrid AWS handoff replay from verified fixture data."""
import argparse
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
UI = ROOT / "compute_ui"
REPORT = ROOT / "evidence" / "compute" / "aws-worker-handoff.json"


def recording():
    evidence = json.loads(REPORT.read_text())
    batch = evidence["batch"]
    events = batch["events"]
    handoff = next(event for event in events if event["kind"] == "reassigned")
    names = sorted({name for event in events
                    for name in (event["worker"], event["previous_worker"]) if name})
    worker_ids = {name: "worker-" + str(index) for index, name in enumerate(names, 1)}
    completions = {event["label"]: event["worker"] for event in events if event["kind"] == "complete"}
    workers = [{"id": worker_ids[name], "name": name, "state": "offline", "kinds": ["checksum"]}
               for name in names]
    tasks = [
        {"label": task["label"], "state": task["state"], "attempts": task["attempts"],
         "worker": worker_ids[completions[task["label"]]], "kind": "checksum"}
        for task in batch["tasks"]
    ]
    # Align the replay with the single task that changed workers. Keep the
    # whole batch summary visible, and omit scheduler IDs from the export.
    timeline = [
        {**event, "worker_id": worker_ids[event["worker"]],
         "previous_worker_id": worker_ids.get(event["previous_worker"])}
        for event in events if event["label"] == handoff["label"]
    ]
    counts = {**batch["counts"], "cancelled": 0}
    snapshot = {"workers": workers, "counts": counts, "batches": ["aws-handoff"]}
    return {
        "snapshot": snapshot,
        "batch": {"id": "aws-handoff", "tasks": tasks, "events": timeline, "counts": counts},
        "verified_outputs": evidence["verified_outputs"],
        "stale_result_status": evidence["stale_result_status"],
        "physical_worker_hosts": evidence["physical_worker_hosts"],
    }


def build(output):
    payload = recording()
    page = (UI / "index.html").read_text()
    css = (UI / "style.css").read_text() + """
#unlock,#invite,#worker-download,#export,#revoke,#retry,#cancel,#worker-note,
#batches,label[for=batches],.columns>section:nth-child(2){display:none!important}
.columns{grid-template-columns:1fr}
"""
    page = page.replace('<link rel="stylesheet" href="/style.css">', f"<style>{css}</style>")
    page = page.replace('<script defer src="/app.js"></script>', '''
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'none'">
''')
    page = page.replace("Put spare computers to work", "See SpareGrid recover a task")
    page = page.replace(
        "Pair workers, share a batch, and watch tasks move across the pool.",
        f"Recorded AWS run. All {payload['verified_outputs']} checksum outputs were verified. "
        "The coordinator reassigned one task after a worker stopped responding and rejected its late result. "
        f"The three worker processes ran on {payload['physical_worker_hosts']} Mac.",
    )
    page = page.replace("Pool locked", "Recorded AWS run").replace("Live pool", "Recorded worker pool")
    page = page.replace("Replay batch activity", "Replay the worker handoff")
    # Keep the map and report renderer shared with the running product, but
    # remove every owner/worker action and all fetch/poll code.
    app = (UI / "app.js").read_text()
    map_code = app[app.index("const canvas ="):]
    render_code = app[app.index("function setWorker"):app.index("async function refreshBatch")]
    render_code = render_code.replace(
        "'Inspecting ' + worker.name", "'Recorded worker · ' + worker.name"
    )
    map_code = map_code.replace(
        "Replay complete. Showing the live pool.", "Replay complete. The recovery worker returned the accepted output."
    )
    data = json.dumps(payload, separators=(",", ":")).replace("<", "\\u003c")
    bootstrap = f"""
const byId = id => document.getElementById(id);
let snapshot = null;
let selectedWorker = null;
let selectedBatch = null;
let batch = null;
let retrying = false;
let cancelling = false;
{render_code}
{map_code}
const evidence = {data};
byId('workspace').hidden = false;
renderPool(evidence.snapshot);
renderBatch(evidence.batch);
byId('activity').open = true;
requestAnimationFrame(paint);
"""
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(page.replace("</body>", "<script>" + bootstrap + "</script>\n</body>"))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    build(parser.parse_args().output)
