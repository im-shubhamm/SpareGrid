"""Run Phase 2 mutations in isolated copies; leave the checkout untouched."""
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]
OUT = Path(sys.argv[1]).resolve()
OUT.mkdir(parents=True, exist_ok=True)

def mutation(name, filename, before, after, method):
    with TemporaryDirectory() as tmp:
        copy = Path(tmp)
        for file in ("compute_api.py","compute_queue.py","compute_workloads.py","protocol.py"):
            shutil.copy2(ROOT/file, copy/file)
        shutil.copytree(ROOT/"tests",copy/"tests")
        path = copy/filename
        source = path.read_text()
        assert before in source, name
        path.write_text(source.replace(before,after))
        result = subprocess.run([sys.executable,"-m","unittest","-v",
               "tests.test_lease_renewal.RenewalTests."+method],
               cwd=copy,capture_output=True,text=True)
        output = result.stdout + result.stderr
        (OUT/(name+".log")).write_text(output)
        caught = result.returncode == 1 and (
            f"FAIL: {method}" in output or f"ERROR: {method}" in output)
        print(name, "caught" if caught else "NOT CAUGHT", flush=True)
        if not caught:
            raise SystemExit(1)

if len(sys.argv)<3 or sys.argv[2]=="tokens":
    mutation("attempt-token-renew-and-finish","compute_queue.py",
             "(? IS NULL OR attempts=?)","(? IS NULL OR ? IS NOT NULL)",
             "test_attempt_token_fences_renew_and_finish")
    mutation("attempt-token-finish","compute_queue.py",
             "AND (? IS NULL OR attempts=?)\n                AND state='running' AND expires>?\"\"\",",
             "AND (? IS NULL OR ? IS NOT NULL)\n                AND state='running' AND expires>?\"\"\",",
             "test_attempt_token_fences_renew_and_finish")
if len(sys.argv)<3 or sys.argv[2]=="cap":
    mutation("renewal-cap","compute_queue.py","MIN(MAX(expires, ?), renew_until)",
             "MAX(expires, ?)","test_renew_cannot_pass_runtime_cap")
if len(sys.argv)<3 or sys.argv[2]=="abandon":
    mutation("heartbeat-409","compute_api.py",
             "if error.code in (401, 409) or error.code < 500:",
             "if error.code != 409 and error.code < 500:",
             "test_renewal_conflict_abandons_without_finishing" if len(sys.argv)<4 else sys.argv[3])
