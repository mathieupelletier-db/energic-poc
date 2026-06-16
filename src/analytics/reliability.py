from __future__ import annotations

INF = float("inf")


def build_invalidation_intervals(events: list[dict],
                                 invalidating_bases: list[str]) -> list[tuple]:
    """Return list of (start_id, stop_id, base) intervals. A `<base>_start`
    opens an interval closed by the next `<base>_stop`; an unclosed start runs
    to +inf."""
    intervals = []
    open_starts: dict[str, int] = {}
    for ev in sorted(events, key=lambda e: e["event_id"]):
        et = ev["event_type"]
        for base in invalidating_bases:
            if et == f"{base}_start":
                open_starts[base] = ev["event_id"]
            elif et == f"{base}_stop" and base in open_starts:
                intervals.append((open_starts.pop(base), ev["event_id"], base))
    for base, sid in open_starts.items():
        intervals.append((sid, INF, base))
    return intervals


def classify_reliability(measure_ids: list[int], events: list[dict],
                         invalidating_bases: list[str]) -> dict[int, tuple]:
    """Map each measure id -> (is_reliable, reason). Reason is the invalidating
    base name when unreliable, else None."""
    intervals = build_invalidation_intervals(events, invalidating_bases)
    result = {}
    for mid in measure_ids:
        reason = None
        for s, e, base in intervals:
            if s <= mid <= e:
                reason = base
                break
        result[mid] = (reason is None, reason)
    return result
