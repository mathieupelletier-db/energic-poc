import numpy as np
from shapely import wkt
from src.common.config import load_config
from src.generator.network import generate_pipe_network
from src.generator.works import generate_works

def test_works_near_segments_and_recent():
    cfg = load_config("config/poc.yaml")
    rng = np.random.default_rng(2)
    segs = generate_pipe_network(rng, cfg)
    works = generate_works(rng, segs, cfg)
    assert len(works) > 0
    seg_by_id = {s.segment_id: s for s in segs}
    for w in works:
        assert 2017 <= w.date.year <= 2026
        line = wkt.loads(seg_by_id[w.segment_id].geom_wkt_6622)
        assert line.distance(wkt.loads(w.geom_wkt_6622)) <= 30.0
