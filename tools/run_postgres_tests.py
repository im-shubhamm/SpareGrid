"""Run PostgreSQL and two-coordinator integration tests on a fresh local cluster."""
from pathlib import Path
import os
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


def main():
    for command in ("initdb", "pg_ctl"):
        if not shutil.which(command):
            sys.exit(f"{command} must be on PATH")
    with TemporaryDirectory(prefix="sg-pg-", dir="/tmp") as path:
        data = str(Path(path) / "data")
        # Unix socket only. The cluster is private to this temporary directory.
        subprocess.run(["initdb", "-D", data, "-A", "trust", "-U", "sparegrid",
                        "--no-locale", "--encoding=UTF8"], check=True, stdout=subprocess.DEVNULL)
        subprocess.run(["pg_ctl", "-D", data, "-l", str(Path(path) / "postgres.log"),
                        "-o", f"-k {path} -c listen_addresses='' -p 5432", "-w", "start"], check=True)
        try:
            env = dict(os.environ, SPAREGRID_TEST_POSTGRES_DSN=f"host={path} dbname=postgres user=sparegrid")
            return subprocess.run([sys.executable, "-m", "unittest", "-v", "postgres_integration"],
                                  cwd=ROOT, env={**env, "PYTHONPATH": str(ROOT / "integration")}).returncode
        finally:
            subprocess.run(["pg_ctl", "-D", data, "-m", "fast", "-w", "stop"], check=True)


if __name__ == "__main__":
    sys.exit(main())
