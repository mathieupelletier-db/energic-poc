from src.analytics.reliability import build_invalidation_intervals, classify_reliability

EVENTS = [
    {"event_type": "start", "event_id": 0},
    {"event_type": "test_start", "event_id": 3},
    {"event_type": "test_stop", "event_id": 6},
    {"event_type": "stop", "event_id": 10},
]

def test_intervals_built_from_pairs():
    iv = build_invalidation_intervals(EVENTS, ["eau", "test"])
    assert (3, 6, "test") in iv

def test_points_inside_interval_are_unreliable():
    res = classify_reliability([2, 4, 5, 7], EVENTS, ["eau", "test"])
    assert res[2] == (True, None)
    assert res[4] == (False, "test")
    assert res[5] == (False, "test")
    assert res[7] == (True, None)

def test_unclosed_start_invalidates_to_end():
    events = [{"event_type": "eau_start", "event_id": 5}]
    res = classify_reliability([4, 5, 9], events, ["eau", "test"])
    assert res[4] == (True, None)
    assert res[5][0] is False and res[9][0] is False
