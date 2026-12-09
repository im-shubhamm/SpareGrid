"""Replay opt-in coordinator histories and fail at the first invalid prefix."""
import argparse
import json
from pathlib import Path


class Violation(ValueError):
    def __init__(self, line, reason):
        super().__init__(f"line {line}: {reason}")
        self.line = line


def check(records, *, require_terminal=False):
    if records and "seq" in records[0]:
        return check_transactions(records, require_terminal=require_terminal)
    tasks = {}
    revoked = set()
    last_snapshot = None
    terminal = {"complete", "failed", "cancelled"}

    for line, record in enumerate(records, 1):
        def require(condition, reason):
            if not condition:
                raise Violation(line, reason)

        op, at = record["op"], record["at"]
        key, worker = record.get("task"), record.get("worker")
        attempt, lease = record.get("attempt"), record.get("lease")
        previous = tasks.get(key)
        changes = record.get("changes", {})
        new = changes.get(key)
        accepted = record.get("decision") == "accepted"

        if op == "start":
            require(line == 1, "unexpected second coordinator start")
            require(not record["tasks"], "replay requires a fresh queue")
            continue
        require(not record.get("removed"), "lost task")
        if op == "expire":
            require(previous is not None and previous["state"] == "running"
                    and previous["expires"] <= at
                    and (attempt, lease) == (previous["attempts"], previous["lease"]),
                    "invalid expiry")
            continue

        if not accepted:
            require(not changes, "rejected request changed task state")
        elif op == "submit":
            for task, entry in changes.items():
                require(task not in tasks and entry["state"] == "queued"
                        and entry["attempts"] == entry["terminal_events"] == 0,
                        "invalid committed task")
        elif op == "claim" and key is not None:
            require(previous is not None and previous["state"] not in terminal, "claim of unknown or terminal task")
            require(worker not in revoked, "claim by revoked worker")
            if new is None:
                require(previous["state"] == "running" and previous["expires"] > at
                        and (worker, lease, attempt) ==
                        (previous["worker"], previous["lease"], previous["attempts"]),
                        "invalid claim replay")
            else:
                require(previous["state"] != "running" or previous["expires"] <= (record.get("decision_at") or record["ended"]),
                        "reassignment before expiry")
                require(attempt > previous["attempts"], "non-increasing attempt token")
                require(new["state"] == "running" and
                        (worker, lease, attempt) == (new["worker"], new["lease"], new["attempts"]),
                        "claim does not match persisted lease")
        elif op in ("finish", "renew"):
            require(previous is not None, "unknown task")
            require(worker not in revoked, "accepted request from revoked worker")
            require((worker, lease) == (previous["worker"], previous["lease"])
                    and (attempt == previous["attempts"] or
                         (attempt is None and record.get("protocol_version",1) == 1)),
                    "wrong attempt token or lease")
            if op == "finish" and new is None:
                require(previous["state"] in ("complete","failed") and previous["terminal_events"] == 1,
                        "finish acknowledged without an accepted outcome")
            else:
                require(previous["state"] not in terminal, "double accepted terminal outcome")
                decision_time = record.get("decision_at") or (new["finished_at"] if op == "finish" and new else at)
                require(previous["state"] == "running" and decision_time < previous["expires"],
                        f"{op} accepted after expiry")
                if op == "finish":
                    require(new is not None and new["terminal_events"] == 1
                            and new["state"] in ("complete","failed"),
                            "invalid terminal event count")
                elif new is not None:
                    require(new["state"] == "running" and new["attempts"] == previous["attempts"]
                            and new["lease"] == previous["lease"] and new["expires"] >= previous["expires"],
                            "invalid renewal")
        elif op == "revoke":
            revoked.add(worker)
            for task, entry in changes.items():
                before = tasks[task]
                require(before["worker"] == worker and before["state"] == "running"
                        and entry["expires"] <= record["ended"], "revoke did not expire held lease")
        elif op == "cancel":
            require(all(task in tasks and tasks[task]["state"] not in terminal and entry["state"]=="cancelled"
                        for task,entry in changes.items()), "invalid cancellation")
        elif op == "snapshot":
            require(tasks == record["tasks"], "lost task or unexplained database state")
            for entry in tasks.values():
                state = entry["state"]
                require(state in terminal | {"queued","running"}, "unknown task state")
                if state == "running" and entry["expires"] > at:
                    require(entry["worker"] not in revoked, "revoked task has active lease")
                if require_terminal:
                    require(state in terminal, "unfinished task at drain checkpoint")
            last_snapshot = line
        elif changes:
            require(False, "unexpected task changes")

        if op in ("claim","finish","renew"):
            require(not (changes.keys() - {key}), "request changed an unrelated task")
        tasks.update(changes)

    if last_snapshot != len(records):
        raise Violation(len(records), "history has no final snapshot")
    return {"tasks": len(tasks), "terminal": sum(item["state"] in terminal for item in tasks.values())}


def check_transactions(records, *, require_terminal=False):
    tasks = {}
    revoked = set()
    outcomes = set()
    events = set()
    terminal = {"complete", "failed", "cancelled"}
    for index, row in enumerate(records, 1):
        def require(condition, reason):
            if not condition:
                raise Violation(index, reason)

        require(row["seq"] == index, "missing or unordered transaction record")
        op, at = row["op"], row["at"]
        key = row.get("task")
        old, new = row.get("old_state"), row.get("new_state")
        identity = row.get("request")
        if op == "insert":
            require(key not in tasks and new["state"]=="queued" and new["attempt"]==0,
                    "invalid committed task")
            tasks[key] = new
        elif op == "delete":
            require(False, "lost task")
        elif op == "revoke":
            revoked.add(key)
        elif op == "terminal":
            require(key in outcomes and key not in events and new["state"]==tasks[key]["state"]
                    and new["worker"]==tasks[key]["worker"], "unexpected or duplicate terminal event")
            events.add(key)
        elif op == "update":
            require(key in tasks and tasks[key]==old, "unexplained prior state")
            require(old["state"] not in terminal, "double accepted terminal outcome or terminal update")
            if new["attempt"] != old["attempt"]:
                require(new["attempt"] > old["attempt"], "non-increasing attempt token")
                require(new["state"]=="running" and new["worker"] not in revoked
                        and new["lease"] and new["expires"]>at, "invalid assignment")
                require(old["state"]=="queued" or (old["state"]=="running" and old["expires"]<=at),
                        "reassignment before expiry")
            elif new["state"] in ("complete","failed") or identity is not None:
                require(identity is not None and identity["task"]==key
                        and identity["worker"]==old["worker"] and identity["lease"]==old["lease"]
                        and identity["attempt"] in (None,old["attempt"]), "wrong attempt token or lease")
                require(old["state"]=="running" and old["expires"]>at and old["worker"] not in revoked,
                        "renew or finish accepted after expiry or revocation")
                require(new["worker"]==old["worker"] and new["lease"]==old["lease"],
                        "ownership changed without a claim")
                if new["state"] in ("complete","failed"):
                    require(key not in outcomes, "double accepted terminal outcome")
                    outcomes.add(key)
                else:
                    require(new["state"]=="running" and new["expires"]>=old["expires"], "invalid renewal")
            elif new["state"]=="cancelled":
                pass
            else:
                require(old["state"]==new["state"]=="running" and old["worker"] in revoked
                        and new["worker"]==old["worker"] and new["lease"]==old["lease"]
                        and new["expires"]<=at, "unexplained lease update")
            tasks[key] = new
        elif op == "snapshot":
            require(index==len(records) and tasks==row["tasks"], "lost task or unexplained final state")
            require(outcomes==events, "accepted outcome missing terminal event")
            active_workers = set()
            for task in tasks.values():
                state = task["state"]
                require(state in terminal | {"queued","running"}, "unknown task state")
                if state=="running" and task["expires"]>at:
                    require(task["worker"] not in revoked, "revoked worker still holds an active lease")
                    require(task["worker"] not in active_workers, "worker has multiple active leases")
                    active_workers.add(task["worker"])
                if require_terminal:
                    require(state in terminal, "unfinished task at drain checkpoint")
        else:
            require(False, "unknown transaction history operation")
    if not records or records[-1]["op"]!="snapshot":
        raise Violation(len(records), "history has no final snapshot")
    return {"tasks":len(tasks),"terminal":sum(row["state"] in terminal for row in tasks.values())}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("history",type=Path)
    parser.add_argument("--require-terminal",action="store_true")
    args = parser.parse_args()
    try:
        rows = [json.loads(line) for line in args.history.read_text().splitlines()]
        print(json.dumps(check(rows,require_terminal=args.require_terminal)))
    except (ValueError, KeyError, TypeError) as error:
        parser.exit(1, f"{args.history}: {error}\n")


if __name__ == "__main__":
    main()
