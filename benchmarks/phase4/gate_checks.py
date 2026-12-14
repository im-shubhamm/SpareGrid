RESPONSE_HOLDS = frozenset({
    "latency-jitter", "empty", "partial", "wrong-shape", "html-502", "html-504",
    "truncated", "empty-object", "missing-field", "wrong-type",
})


"""Check fault delivery from saved or live proxy observations."""


def audit_gate(result, markers, requests):
    """Return missed-gate reasons without changing the recorded observations."""
    if result["control"]:
        return []
    start = next((event for event in markers if event["event"] == "start"), None)
    heal = next((event for event in markers if event["event"] == "heal"), None)
    if start is None or heal is None:
        return ["missing start or heal marker"]
    hit = next((event for event in requests if event["request"] == start["request"]), None)
    if hit is None:
        return ["fault marker has no matching proxy request"]
    reasons = []
    actual = "short" if heal["end"] - heal["start"] < result["budget_at_gate_s"] else "long"
    if actual != result["arm"]:
        reasons.append(f"duration class {actual} != planned {result['arm']}")
    variant = result["variant"]
    first_write = hit.get("response_write_at")
    if variant in RESPONSE_HOLDS:
        if first_write is None:
            reasons.append("held response has no response-write timestamp")
        elif first_write < max(heal["end"], start["start"] + start["planned_s"]):
            reasons.append("response released before healing")
    if variant == "lost-reply" and first_write is not None:
        reasons.append("suppressed response reached the downstream write boundary")
    worker_partition = variant in ("held-pre-submit", "partition", "lost-reply")
    for event in requests:
        if (event["worker"] == hit["worker"] and event["request"] != hit["request"]
                and start["start"] <= event["start"] < heal["end"]
                and event["upstream"] is not None and worker_partition):
            reasons.append(f"retry or other worker traffic leaked: {event['request']} {event['endpoint']}")
    if variant == "held-pre-submit" and hit["upstream"] is not None and hit["at"] < start["start"] + start["planned_s"]:
        reasons.append("buffered finish reached upstream before the planned release")
    return reasons
