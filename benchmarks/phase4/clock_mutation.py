"""Exercise a clock step after establishing a real worker lease budget."""
import importlib.util
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))


def probe(path, step, point):
    spec = importlib.util.spec_from_file_location("phase4_clock_worker", path)
    api = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(api)
    elapsed, offset, requests = [0], [0], []
    api.time = SimpleNamespace(monotonic=lambda: elapsed[0], time=lambda: elapsed[0] + offset[0])
    deadline = [4]
    abandoned = SimpleNamespace(set=lambda: None)

    def wait(_):
        if elapsed[0]:
            return True
        elapsed[0] = point
        offset[0] = step
        return False

    def request(path, *_args, **_kwargs):
        requests.append(dict(path=path, monotonic=elapsed[0], wall=api.time.time()))
        raise TimeoutError("controlled transport failure")

    api.request = request
    api.keep_lease({}, dict(lease_seconds=4, remaining_seconds=4), {}, deadline,
                   SimpleNamespace(wait=wait), abandoned)
    expected = elapsed[0] < deadline[0]
    return dict(step_seconds=step, monotonic_at_probe=point, expected_renew=expected,
                requests=requests, detected=bool(requests) != expected)


def main(destination):
    source = ROOT / "compute_api.py"
    rows = []
    with TemporaryDirectory() as directory:
        mutant = Path(directory) / "worker.py"
        content = source.read_text()
        start = content.index("def keep_lease(")
        end = content.index("\ndef heartbeat_guard", start)
        mutant.write_text(content[:start] + content[start:end].replace("time.monotonic()", "time.time()")
                          + content[end:])
        for seed, step, point in ((88005, 600, 1), (88006, -600, 5)):
            print(f"seed={seed} clock_step={step}", flush=True)
            for path, arm in ((source, "stock"), (mutant, "mutant")):
                rows.append(dict(seed=seed, arm=arm, **probe(path, step, point)))
    destination.write_text(json.dumps(rows, indent=2) + "\n")
    assert not any(row["detected"] for row in rows if row["arm"] == "stock")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
