"""Opt-in compute coordinator API for a private pool of trusted workers."""
import argparse
import base64
import binascii
import getpass
import hashlib
import hmac
from http.client import HTTPException
import json
import logging
import math
from io import BytesIO
import os
from pathlib import Path
import re
import shutil
import sqlite3
from tempfile import TemporaryDirectory
from threading import Event, Thread, TIMEOUT_MAX
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo
import time
from urllib.error import HTTPError
from urllib.request import HTTPRedirectHandler, Request, build_opener

from compute_queue import ComputeQueue
from compute_workloads import KINDS, InvalidInput, available_kinds, compiler_ready, execute
from protocol import Handler, serve

MAX_REQUEST = 2 * 1024 * 1024
MAX_BATCH_TASKS = 64
MAX_BATCH_REQUEST = 16 * 1024 * 1024
MAX_BATCH_INPUT = 11 * 1024 * 1024
ROOT = Path(__file__).resolve().parent
UI = ROOT / "compute_ui"


def worker_package():
    data = BytesIO()
    sources = [ROOT / name for name in (
        "compute_api.py", "compute_queue.py", "compute_workloads.py", "protocol.py",
        "Dockerfile.compiler", "compiler-entry.sh"
    )]
    sources.extend(ROOT / "worker_bundle" / name for name in (
        "Start SpareGrid.command", "Start with C Builds.command",
        "Pause or Resume Sharing.command", "README.txt"
    ))
    with ZipFile(data, "w", ZIP_DEFLATED) as archive:
        for source in sources:
            entry = ZipInfo("SpareGrid Worker/" + source.name)
            entry.create_system = 3
            entry.external_attr = (0o100755 if source.suffix == ".command" else 0o100644) << 16
            archive.writestr(entry, source.read_bytes(), compress_type=ZIP_DEFLATED)
    return data.getvalue()


def decode_payload(value):
    return base64.b64decode(value, validate=True)


def coordinator():
    token = os.getenv("SPAREGRID_OWNER_TOKEN")
    digest = os.getenv("SPAREGRID_OWNER_TOKEN_SHA256")
    if bool(token) == bool(digest) or (digest and not re.fullmatch(r"[0-9a-f]{64}", digest)):
        raise ValueError("Configure exactly one owner token or SHA-256 verifier")
    verifier = digest or hashlib.sha256(token.encode()).hexdigest()
    dsn = os.getenv("SPAREGRID_POSTGRES_DSN")
    transient_errors = ()
    revoked_errors = ()
    if dsn:
        from postgres_queue import PostgresQueue, RevokedWorker
        queue = PostgresQueue(dsn, history=os.getenv("SPAREGRID_POSTGRES_HISTORY") == "1")
        transient_errors = queue.temporary_errors
        revoked_errors = (RevokedWorker,)
    else:
        queue = ComputeQueue(os.getenv("SPAREGRID_DB", "compute.db"))

    class API(Handler):
        def bearer(self):
            scheme, _, value = self.headers.get("Authorization", "").partition(" ")
            return value if scheme.lower() == "bearer" else ""

        def authorized(self):
            valid = hmac.compare_digest(hashlib.sha256(self.bearer().encode()).hexdigest(), verifier)
            if not valid:
                self.reply({"error": "Pool owner authentication required"}, 401)
            return valid

        def do_GET(self):
            try:
                return self.handle_get()
            except transient_errors:
                return self.reply({"error": "database unavailable"}, 503, retry_after=1)
            except sqlite3.OperationalError as error:
                if getattr(error, "sqlite_errorcode", 0) & 255 not in (
                    sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED,
                ):
                    raise
                return self.reply({"error": "database is locked"}, 503, retry_after=1)

        def handle_get(self):
            if self.path == "/ready" and dsn:
                ready = queue.ready()
                return self.reply({"ready": ready}, 200 if ready else 503)
            assets = {"/": ("index.html", "text/html"), "/app.js": ("app.js", "text/javascript"),
                      "/style.css": ("style.css", "text/css")}
            if self.path in assets:
                name, content_type = assets[self.path]
                return self.reply((UI / name).read_bytes(), kind=content_type)
            if not self.authorized():
                return
            if self.path == "/worker-download":
                return self.reply(worker_package(), kind="application/zip")
            if self.path == "/pool":
                return self.reply(queue.overview())
            if self.path.startswith("/batches/"):
                batch_id, _, action = self.path.removeprefix("/batches/").partition("/")
                batch = queue.get_batch(batch_id)
                if not batch:
                    return self.reply({}, 404)
                if not action:
                    return self.reply(batch)
                if action == "archive":
                    return self.send_archive(batch)
                return self.reply({}, 404)
            if not self.path.startswith("/jobs/"):
                return self.reply({}, 404)
            job = queue.get(self.path.removeprefix("/jobs/"))
            self.reply(job or {}, 200 if job else 404)

        def send_archive(self, batch):
            with TemporaryDirectory() as directory:
                archive = Path(directory) / "results.zip"
                try:
                    download_batch(batch, archive, fetch_job=queue.get)
                except ValueError as error:
                    return self.reply({"error": str(error)}, 409)
                self.send_response(200)
                self.send_header("Content-Type", "application/zip")
                self.send_header("Content-Length", str(archive.stat().st_size))
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                with archive.open("rb") as file:
                    shutil.copyfileobj(file, self.wfile)

        def do_POST(self):
            try:
                return self.handle_post()
            except transient_errors:
                return self.reply({"error": "database unavailable"}, 503, retry_after=1)
            except revoked_errors:
                return self.reply({"error": "Paired worker authentication required"}, 401)
            except sqlite3.OperationalError as error:
                if getattr(error, "sqlite_errorcode", 0) & 255 not in (
                    sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED,
                ):
                    raise
                return self.reply({"error": "database is locked"}, 503, retry_after=1)

        def handle_post(self):
            worker_routes = ("/claim", "/renew", "/finish")
            worker = None
            if self.path in worker_routes:
                worker = queue.authenticate_worker(self.bearer())
                if not worker:
                    return self.reply({"error": "Paired worker authentication required"}, 401)
            elif self.path != "/pair/redeem" and not self.authorized():
                return
            try:
                length = int(self.headers.get("Content-Length", "0"))
                limit = MAX_BATCH_REQUEST if self.path in ("/batches", "/finish") else MAX_REQUEST
                if not 0 < length <= limit:
                    return self.reply({"error": "Request is too large for this operation."}, 413)
                body = json.loads(self.rfile.read(length))
                if not isinstance(body, dict):
                    raise ValueError()
                if self.path.startswith("/workers/") and self.path.endswith("/revoke"):
                    worker_id = self.path.removeprefix("/workers/").removesuffix("/revoke")
                    if not queue.revoke_worker(worker_id):
                        return self.reply({"error": "Worker not found."}, 404)
                    return self.reply({"revoked": True})
                if self.path == "/pair/create":
                    return self.reply({"code": queue.create_pairing_code(), "expires_in": 600}, 201)
                if self.path == "/pair/redeem":
                    name, code = body["name"], body["code"]
                    if not isinstance(name, str) or not 1 <= len(name.strip()) <= 80 or not isinstance(code, str):
                        raise ValueError()
                    credentials = queue.pair_worker(code, name.strip())
                    return self.reply(credentials or {"error": "Invalid or expired code"},
                                      201 if credentials else 403)
                if self.path == "/jobs":
                    kind, payload = body["kind"], body["input"]
                    if kind not in KINDS:
                        return self.reply({"error": "Unsupported job type"}, 400)
                    decode_payload(payload)
                    return self.reply({"id": queue.submit(kind, payload)}, 201)
                if self.path.startswith("/batches/") and self.path.endswith("/cancel"):
                    batch_id = self.path.removeprefix("/batches/").removesuffix("/cancel")
                    count = queue.cancel_batch(batch_id)
                    if count is None:
                        return self.reply({"error": "Batch not found."}, 404)
                    return self.reply({"cancelled": count})
                if self.path.startswith("/batches/") and self.path.endswith("/retry"):
                    batch_id = self.path.removeprefix("/batches/").removesuffix("/retry")
                    try:
                        replacement = queue.retry_failed(batch_id)
                    except ValueError as error:
                        return self.reply({"error": str(error)}, 409)
                    if replacement is None:
                        return self.reply({"error": "Batch not found."}, 404)
                    return self.reply({"id": replacement}, 200)
                if self.path == "/batches":
                    tasks = body["tasks"]
                    if not isinstance(tasks, list) or not 1 <= len(tasks) <= MAX_BATCH_TASKS:
                        return self.reply({"error": "Submit between 1 and 64 tasks"}, 400)
                    total = 0
                    for task in tasks:
                        if (not isinstance(task, dict) or task["kind"] not in KINDS
                                or not isinstance(task["label"], str)
                                or not 1 <= len(task["label"]) <= 255):
                            raise ValueError()
                        total += len(decode_payload(task["input"]))
                        if total > MAX_BATCH_INPUT:
                            return self.reply({"error": "Batch files must total 11 MiB or less."}, 413)
                    return self.reply({"id": queue.submit_batch(tasks)}, 201)
                if self.path == "/claim":
                    kinds = body["kinds"]
                    availability = body.get("availability", "ready")
                    if not isinstance(kinds, list) or availability not in ("ready", "paused", "load_limit"):
                        raise ValueError()
                    return self.reply({"job": queue.claim(
                        worker, [k for k in KINDS if k in kinds], availability=availability,
                    )})
                if self.path in ("/finish", "/renew"):
                    job, lease = (body[key] for key in ("id", "lease"))
                    if not all(isinstance(value, str) for value in (job, lease)):
                        raise ValueError()
                    failed = body.get("failed", False)
                    if type(failed) is not bool:
                        raise ValueError()
                    version = body.get("protocol_version", 1)
                    attempt = body.get("attempt")
                    if type(version) is not int or version not in (1, 2):
                        raise ValueError()
                    if (version == 2 or "attempt" in body) and (type(attempt) is not int or attempt < 1):
                        raise ValueError()
                    if self.path == "/finish":
                        accepted = queue.finish(job, worker, lease, body["result"],
                                                failed=failed, attempt=attempt)
                        return self.reply({"accepted": accepted}, 200 if accepted else 409)
                    remaining = queue.renew(job, worker, lease, attempt=attempt)
                    if remaining is None:
                        return self.reply({"accepted": False}, 409)
                    return self.reply({"accepted": True, "remaining_seconds": remaining})
            except (ValueError, TypeError, KeyError, binascii.Error):
                return self.reply({"error": "Invalid request"}, 400)
            return self.reply({}, 404)

    history = os.getenv("SPAREGRID_HISTORY")
    if dsn and (history or os.getenv("SPAREGRID_TRANSACTION_HISTORY") == "1"):
        raise ValueError("SQLite observer modes require a SQLite coordinator")
    if os.getenv("SPAREGRID_TRANSACTION_HISTORY") == "1":
        if history:
            raise ValueError("Select only one history mode")
        from transaction_history import enable
        enable(queue)
    if history:
        from coordinator_history import history_handler
        serve(history_handler(API, queue, history))
    else:
        serve(API)


class NoRedirects(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def coordinator_url():
    return os.getenv("SPAREGRID_URL", "http://127.0.0.1:8000").rstrip("/")


class InvalidReply(HTTPException):
    """An unusable response whose server-side effect may already have happened."""


def valid_lease_interval(value):
    return type(value) in (int, float) and 0 < value <= TIMEOUT_MAX


def validate_reply(path, reply):
    invalid = InvalidReply(f"Invalid reply shape for {path}")
    if not isinstance(reply, dict):
        raise invalid

    def required_text(record, *keys):
        return all(isinstance(record.get(key), str) and record[key] for key in keys)

    if path == "/claim":
        if "job" not in reply:
            raise invalid
        job = reply["job"]
        if job is None:
            return reply
        if (not isinstance(job, dict) or not required_text(job, "id", "kind", "lease")
                or job["kind"] not in KINDS or not isinstance(job.get("input"), str)):
            raise invalid
        try:
            decode_payload(job["input"])
        except ValueError as error:
            raise invalid from error
        version = job.get("protocol_version", 1)
        if type(version) is not int or version not in (1, 2):
            raise invalid
        timed_fields = ("lease_seconds", "remaining_seconds")
        if version == 2 or any(key in job for key in timed_fields):
            if (version != 2 or type(job.get("attempt")) is not int or job["attempt"] < 1
                    or not all(valid_lease_interval(job.get(key)) for key in timed_fields)):
                raise invalid
    elif path == "/renew":
        if reply.get("accepted") is not True or not valid_lease_interval(reply.get("remaining_seconds")):
            raise invalid
    elif path == "/finish":
        if reply.get("accepted") is not True:
            raise invalid
    elif path == "/pair/create":
        if not required_text(reply, "code"):
            raise invalid
    elif path == "/pair/redeem":
        if not required_text(reply, "id", "token"):
            raise invalid
    elif path in ("/jobs", "/batches"):
        if not required_text(reply, "id"):
            raise invalid
    elif path.startswith("/jobs/"):
        states = ("queued", "running", "complete", "failed", "cancelled")
        if (not required_text(reply, "id", "kind", "state") or reply["kind"] not in KINDS
                or reply["state"] not in states or "result" not in reply):
            raise invalid
        if reply["state"] == "complete":
            if not isinstance(reply["result"], str):
                raise invalid
            if reply["kind"] != "checksum":
                try:
                    decode_payload(reply["result"])
                except ValueError as error:
                    raise invalid from error
    elif path.startswith("/batches/") and path.count("/") == 2:
        counts, tasks = reply.get("counts"), reply.get("tasks")
        states = ("queued", "running", "complete", "failed", "cancelled")
        if (not required_text(reply, "id") or not isinstance(counts, dict)
                or not all(type(counts.get(key)) is int and counts[key] >= 0 for key in states)
                or not isinstance(tasks, list)):
            raise invalid
        for task in tasks:
            if (not isinstance(task, dict) or not required_text(task, "id", "kind", "state", "label")
                    or task["kind"] not in KINDS or task["state"] not in states):
                raise invalid
    return reply


def request(path, body=None, *, credentials=None, anonymous=False, timeout=5):
    url = credentials["url"] if credentials else coordinator_url()
    headers = {}
    if not anonymous:
        token = credentials["token"] if credentials else os.environ["SPAREGRID_OWNER_TOKEN"]
        headers["Authorization"] = "Bearer " + token
    data = None if body is None else json.dumps(body).encode()
    try:
        with build_opener(NoRedirects()).open(Request(url + path, data=data, headers=headers),
                                             timeout=timeout) as response:
            try:
                reply = json.load(response)
            except (ValueError, RecursionError) as error:
                raise InvalidReply(f"Invalid JSON in {path} reply") from error
    except HTTPError as error:
        if path == "/finish" and error.code in (502, 504):
            error.close()
            raise InvalidReply(f"Gateway returned HTTP {error.code} for {path}") from error
        raise
    return validate_reply(path, reply)


def pair(name, path):
    path.parent.mkdir(parents=True, exist_ok=True)
    if os.path.lexists(path):
        raise FileExistsError(path)
    code = getpass.getpass("One-time worker pairing code: ").strip()
    try:
        credentials = request("/pair/redeem", {"name": name, "code": code}, anonymous=True)
    except (HTTPException, OSError) as error:
        if isinstance(error, HTTPError) and error.code < 500:
            raise
        raise SystemExit(f"Pairing outcome is unknown: {error}. "
                         "The invite may already be consumed. Get a new invite.") from None

    # Publish a complete credential file, without replacing an existing file.
    with TemporaryDirectory(dir=path.parent) as directory:
        temporary = Path(directory) / "credentials.json"
        descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(descriptor, "w") as file:
            json.dump({**credentials, "url": coordinator_url()}, file)
        os.link(temporary, path)


def submit_once(path, payload):
    try:
        return request(path, payload)["id"]
    except (HTTPException, OSError) as error:
        if isinstance(error, HTTPError) and error.code < 500:
            raise
        raise SystemExit(f"Submission outcome is unknown: {error}. "
                         "Check the coordinator before resubmitting. Do not resubmit blindly.") from None


def worker_availability(pause_file, max_load):
    if pause_file.exists():
        return "paused"
    if max_load is not None and os.getloadavg()[0] / (os.cpu_count() or 1) >= max_load:
        return "load_limit"
    return "ready"


def retry_delay(error):
    value = (error.headers.get("Retry-After") or "").strip()
    return min(5, max(1, int(value))) if value.isascii() and value.isdecimal() and len(value) <= 2 else 2


def keep_lease(credentials, job, identity, confirmed_deadline, stopped, abandoned):
    interval = job["lease_seconds"] / 3
    deadline = confirmed_deadline[0]
    delay = min(interval, job["remaining_seconds"] / 3)
    while not stopped.wait(delay):
        started = time.monotonic()
        remaining = deadline - started
        if remaining <= 0:
            abandoned.set()
            return
        try:
            reply = request("/renew", identity, credentials=credentials, timeout=min(5, remaining))
        except HTTPError as error:
            if error.code in (401, 409) or error.code < 500:
                abandoned.set()
                return
            delay = retry_delay(error) if error.code == 503 else 0.25
        except (OSError, HTTPException):
            delay = 0.25
        else:
            if not reply.get("accepted"):
                abandoned.set()
                return
            deadline = started + reply["remaining_seconds"]
            confirmed_deadline[0] = deadline
            delay = min(interval, reply["remaining_seconds"] / 3)
        delay = min(delay, max(0, deadline - time.monotonic()))


def heartbeat_guard(credentials, job, identity, confirmed_deadline, stopped, abandoned):
    try:
        keep_lease(credentials, job, identity, confirmed_deadline, stopped, abandoned)
    except Exception:
        abandoned.set()
        logging.getLogger(__name__).exception("Worker heartbeat failed; abandoning task")


def work_once(credentials, kinds, availability="ready"):
    claimed_at = time.monotonic()
    job = request("/claim", {"kinds": kinds, "availability": availability},
                  credentials=credentials)["job"]
    if not job:
        return False
    source = decode_payload(job["input"])
    identity = {"id": job["id"], "lease": job["lease"]}
    stopped, abandoned = Event(), Event()
    heartbeat = None
    confirmed_deadline = None
    if job.get("protocol_version") == 2:
        identity.update(protocol_version=2, attempt=job["attempt"])
        # The heartbeat publishes acknowledged deadlines here. The foreground
        # reads the final value after joining the heartbeat thread.
        confirmed_deadline = [claimed_at + job["remaining_seconds"]]
        heartbeat = Thread(target=heartbeat_guard,
                           args=(credentials, job, identity, confirmed_deadline, stopped, abandoned))
        heartbeat.start()
    failed = False
    try:
        result = execute(job["kind"], source)
    except InvalidInput as error:
        failed, result = True, str(error)
    finally:
        stopped.set()
        if heartbeat is not None:
            heartbeat.join()
    if abandoned.is_set():
        return True
    completion = dict(identity, result=result, failed=failed)
    unavailable = 0
    retrying_transport = False
    while True:
        timeout = 5
        if retrying_transport:
            remaining = confirmed_deadline[0] - time.monotonic()
            if remaining <= 0:
                break
            timeout = min(timeout, remaining)
        try:
            request("/finish", completion, credentials=credentials, timeout=timeout)
            break
        except HTTPError as error:
            if error.code in (401, 409):
                break
            unavailable += 1
            if error.code != 503 or unavailable == 3:
                raise
            delay = retry_delay(error)
            if retrying_transport and delay >= confirmed_deadline[0] - time.monotonic():
                break
            time.sleep(delay)
        except (OSError, HTTPException):
            if confirmed_deadline is None:
                raise
            retrying_transport = True
            delay = 0.25
            if delay >= confirmed_deadline[0] - time.monotonic():
                break
            time.sleep(delay)
    return True


def output_bytes(job):
    if job["kind"] == "checksum":
        return job["result"].encode() + b"\n"
    return decode_payload(job["result"])


def download_batch(batch, destination, *, fetch_job=None):
    counts = batch["counts"]
    if counts["queued"] or counts["running"]:
        raise ValueError("Wait for all tasks to finish before downloading the batch.")
    if destination.exists():
        raise FileExistsError(destination)

    manifest = {"batch": batch["id"], "counts": counts, "tasks": []}
    suffixes = {"checksum": ".sha256", "compress": ".zlib", "thumbnail": ".png", "c-build": ".elf", "c-project": ".elf"}
    with TemporaryDirectory(dir=destination.parent) as directory:
        temporary = Path(directory) / "results.zip"
        with ZipFile(temporary, "w", ZIP_DEFLATED) as archive:
            for position, task in enumerate(batch["tasks"], 1):
                entry = dict(task)
                if task["state"] == "complete":
                    result = (fetch_job(task["id"]) if fetch_job else request("/jobs/" + task["id"]))
                    if result["state"] != "complete":
                        raise ValueError("A completed task result is unavailable.")
                    label = re.sub(r"[^A-Za-z0-9._-]+", "_", task["label"]).strip(".")[:80]
                    name = f"outputs/{position:03d}-{label or 'task'}{suffixes[task['kind']]}"
                    archive.writestr(name, output_bytes(result))
                    entry["output"] = name
                manifest["tasks"].append(entry)
            archive.writestr("manifest.json", json.dumps(manifest, indent=2))
        # Publish only the completed archive and never replace an existing file.
        os.link(temporary, destination)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("serve")
    submit = commands.add_parser("submit")
    submit.add_argument("kind", choices=KINDS)
    submit.add_argument("file", type=Path)
    commands.add_parser("invite")
    pairing = commands.add_parser("pair")
    pairing.add_argument("name")
    pairing.add_argument("--credentials", type=Path, default=Path(".sparegrid-worker.json"))
    worker = commands.add_parser("work")
    worker.add_argument("--credentials", type=Path, default=Path(".sparegrid-worker.json"))
    worker.add_argument("--once", action="store_true")
    worker.add_argument("--allow-c-build", action="store_true",
                        help="Opt into compiling C in the local SpareGrid Docker image")
    worker.add_argument("--kind", choices=KINDS, action="append")
    worker.add_argument("--pause-file", type=Path,
                        help="Stop claiming new work while this file exists")
    worker.add_argument("--max-load", type=float,
                        help="Pause new claims at this one-minute load per logical CPU")
    batch = commands.add_parser("submit-batch")
    batch.add_argument("kind", choices=KINDS)
    batch.add_argument("files", type=Path, nargs="+")
    batch_status = commands.add_parser("batch-status")
    batch_status.add_argument("id")
    status = commands.add_parser("status")
    status.add_argument("id")
    download = commands.add_parser("download")
    download.add_argument("id")
    download.add_argument("output", type=Path)
    batch_download = commands.add_parser("download-batch")
    batch_download.add_argument("id")
    batch_download.add_argument("output", type=Path)
    args = parser.parse_args()
    if args.command == "serve":
        os.environ.setdefault("BIND", "127.0.0.1")
        coordinator()
    elif args.command == "invite":
        print(request("/pair/create", {})["code"])
    elif args.command == "pair":
        pair(args.name, args.credentials)
        print("Worker paired.")
    elif args.command == "submit":
        payload = base64.b64encode(args.file.read_bytes()).decode()
        print(submit_once("/jobs", {"kind": args.kind, "input": payload}))
    elif args.command == "submit-batch":
        tasks = [
            {"kind": args.kind, "label": file.name,
             "input": base64.b64encode(file.read_bytes()).decode()}
            for file in args.files
        ]
        print(submit_once("/batches", {"tasks": tasks}))
    elif args.command == "batch-status":
        print(json.dumps(request("/batches/" + args.id), indent=2))
    elif args.command == "status":
        print(json.dumps(request("/jobs/" + args.id), indent=2))
    elif args.command == "download":
        job = request("/jobs/" + args.id)
        if job["state"] != "complete":
            parser.error(f"Task is {job['state']}. Only completed tasks can be downloaded.")
        output = output_bytes(job)
        with args.output.open("xb") as file:
            file.write(output)
    elif args.command == "download-batch":
        try:
            download_batch(request("/batches/" + args.id), args.output)
        except (ValueError, FileExistsError) as error:
            parser.error(str(error))
        print(args.output)
    else:
        supported = available_kinds(allow_c_build=args.allow_c_build)
        kinds = args.kind or supported
        if any(kind not in supported for kind in kinds):
            parser.error("Image jobs require Pillow. C builds require --allow-c-build.")
        if any(kind in kinds for kind in ("c-build", "c-project")) and not compiler_ready():
            parser.error("Build the SpareGrid compiler image and start Docker before accepting C jobs.")
        credentials = json.loads(args.credentials.read_text())
        pause_file = args.pause_file or args.credentials.with_suffix(".paused")
        if args.max_load is not None:
            if not math.isfinite(args.max_load) or not 0 < args.max_load <= 1:
                parser.error("--max-load must be between 0 and 1")
            try:
                os.getloadavg()
            except (AttributeError, OSError):
                parser.error("This platform does not provide a system load average")
        while True:
            try:
                worked = work_once(credentials, kinds, worker_availability(pause_file, args.max_load))
            except HTTPError as error:
                if args.once or error.code < 500:
                    raise
                time.sleep(retry_delay(error) if error.code == 503 else 2)
                continue
            except (OSError, HTTPException):
                if args.once:
                    raise
                time.sleep(2)
                continue
            if args.once:
                break
            if not worked:
                time.sleep(1)


if __name__ == "__main__":
    try:
        main()
    except InvalidReply as error:
        raise SystemExit(str(error)) from None
