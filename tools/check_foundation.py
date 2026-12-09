"""Run mutation checks on disposable source copies, then check repeatability."""
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

source = Path(__file__).resolve().parents[1]
out = Path(sys.argv[1]).resolve()
out.mkdir(parents=True, exist_ok=True)
mutations = {
    "finish-expiry": ("AND lease=? AND state='running' AND expires>?\"\"\",\n                (state, encoded, job, worker, lease, time.time())",
                      "AND lease=? AND state='running' AND ? >= 0\"\"\",\n                (state, encoded, job, worker, lease, time.time())",
                      "test_expired_finish_without_new_attempt_returns_409"),
    "claim-revocation": ('if db.execute("SELECT 1 FROM revoked_workers WHERE worker=?", (worker,)).fetchone():',
                         'if False:',
                         "test_revocation_between_authentication_and_assignment"),
    "finish-idempotence": ('# A worker can retry a completion if the first HTTP reply was lost.',
                           'return False',
                           "test_identical_finish_retry_is_idempotent"),
}

def run(cwd, name):
    result = subprocess.run([sys.executable,"tools/run_tests.py"],cwd=cwd,
                            capture_output=True,text=True)
    (out/(name+".log")).write_text(result.stdout+result.stderr)
    return result

with tempfile.TemporaryDirectory() as directory:
    copy = Path(directory)
    for file in ("compute_queue.py","compute_api.py","protocol.py","compute_workloads.py"):
        shutil.copy2(source/file,copy/file)
    for folder in ("tests","tools"):
        shutil.copytree(source/folder,copy/folder)
    queue = copy/"compute_queue.py"
    original = queue.read_text()
    for name,(before,after,test) in mutations.items():
        assert original.count(before)==1, name
        queue.write_text(original.replace(before,after,1))
        result = run(copy,name)
        assert result.returncode!=0 and (f"FAIL: {test}" in result.stderr or
                                        f"ERROR: {test}" in result.stderr), name
        print("mutation caught",name,flush=True)
    queue.write_text(original)
    for n in range(1,51):
        result = run(copy,f"repeat-{n:02d}")
        assert result.returncode==0, f"Unexpected failure in repetition {n}"
        print("passed",n,flush=True)
