from __future__ import annotations


def compute_group_ids(ids: list[int], dist_prev: list[float | None],
                      dist_threshold_m: float) -> list[int]:
    """Assign a run id to each reading. A new run starts when the ID is not
    exactly one greater than the previous ID, or when the distance from the
    previous reading exceeds dist_threshold_m. `ids` must be sorted ascending
    and `dist_prev[0]` should be None."""
    groups: list[int] = []
    g = 0
    prev_id = None
    for rid, dist in zip(ids, dist_prev):
        if prev_id is None:
            g = 0
        elif rid != prev_id + 1 or (dist is not None and dist > dist_threshold_m):
            g += 1
        groups.append(g)
        prev_id = rid
    return groups
