"""Calculate recovery latency by lease and injection timing."""
from collections import defaultdict
import json
from pathlib import Path
from statistics import median, quantiles
import sys

root = Path(sys.argv[1])
rows = [json.loads(line) for line in (root/"recovery.jsonl").read_text().splitlines()]
groups = defaultdict(list)
for row in rows:
    for phase in ("overall",row["phase"]):
        groups[row["lease"],phase].append(row)
print("| Lease (s) | Timing | n | Reclaim min / median / p95 / max (s) | Completion min / median / p95 / max (s) |")
print("|---:|---|---:|---|---|")
for (lease,phase),group in sorted(groups.items()):
    def describe(key):
        values = [r[key] for r in group]
        p95 = quantiles(values,n=100,method="inclusive")[94] if len(values)>1 else values[0]
        return " / ".join(f"{v:.3f}" for v in (min(values),median(values),p95,max(values)))
    print(f"| {lease} | {phase} | {len(group)} | {describe('claim_seconds')} | {describe('completion_seconds')} |")
