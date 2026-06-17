from src.transform.sessionization import compute_group_ids


def test_consecutive_same_location_is_one_group():
    ids = [0, 1, 2, 3]
    dist_prev = [None, 0.1, 0.2, 0.1]
    assert compute_group_ids(ids, dist_prev, 0.5) == [0, 0, 0, 0]


def test_id_gap_starts_new_group():
    ids = [0, 1, 3, 4]
    dist_prev = [None, 0.1, 0.1, 0.1]
    assert compute_group_ids(ids, dist_prev, 0.5) == [0, 0, 1, 1]


def test_distance_break_starts_new_group():
    ids = [0, 1, 2, 3]
    dist_prev = [None, 0.1, 5.0, 0.1]
    assert compute_group_ids(ids, dist_prev, 0.5) == [0, 0, 1, 1]


def test_both_breaks_combine():
    ids = [0, 1, 2, 9, 10]
    dist_prev = [None, 0.1, 9.0, 0.1, 0.1]
    assert compute_group_ids(ids, dist_prev, 0.5) == [0, 0, 1, 2, 2]
