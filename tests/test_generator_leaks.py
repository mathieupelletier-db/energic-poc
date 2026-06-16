import numpy as np
from shapely import wkt
from src.common.config import load_config
from src.generator.network import generate_pipe_network
from src.generator.leaks import generate_leaks

def test_leaks_near_segments_and_dated():
    cfg = load_config("config/poc.yaml")
    rng = np.random.default_rng(1)
    segs = generate_pipe_network(rng, cfg)
    leaks = generate_leaks(rng, segs, cfg)
    assert len(leaks) > 0
    seg_by_id = {s.segment_id: s for s in segs}
    for lk in leaks:
        assert 2000 <= lk.date.year <= 2021
        line = wkt.loads(seg_by_id[lk.segment_id].geom_wkt_6622)
        pt = wkt.loads(lk.geom_wkt_6622)
        assert line.distance(pt) <= 30.0

def test_leaks_biased_to_old_pipes():
    cfg = load_config("config/poc.yaml")
    rng = np.random.default_rng(1)
    segs = generate_pipe_network(rng, cfg)
    leaks = generate_leaks(rng, segs, cfg)
    seg_by_id = {s.segment_id: s for s in segs}
    leak_years = [seg_by_id[lk.segment_id].annee_installation for lk in leaks]
    all_years = [s.annee_installation for s in segs]
    assert np.mean(leak_years) < np.mean(all_years)
