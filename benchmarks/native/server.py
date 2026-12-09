"""Launch the stock coordinator with an optional benchmark lease override."""
import os
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
import compute_api
from compute_queue import ComputeQueue

lease = int(os.environ["BENCH_LEASE"])
if lease != 20:
    ComputeQueue.claim.__defaults__ = (lease,)
    ComputeQueue.renew.__defaults__ = (lease,)
compute_api.coordinator()
