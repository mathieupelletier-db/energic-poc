import numpy as np
from src.common.config import load_config
from src.generator.network import generate_pipe_network

def test_network_has_segments_with_attributes():
    cfg = load_config("config/poc.yaml")
    rng = np.random.default_rng(0)
    segs = generate_pipe_network(rng, cfg)
    assert len(segs) > 20
    s = segs[0]
    assert s.segment_id
    assert s.geom_wkt_6622.startswith("LINESTRING")
    assert s.geom_wkt_4326.startswith("LINESTRING")
    assert 1950 <= s.annee_installation <= 2020
    assert s.materiau in {"fonte", "acier", "PVC", "PE"}
    assert s.classe_pression in {"haute", "moyenne", "basse"}
    assert s.diametre > 0

def test_network_segments_within_grm_bbox():
    cfg = load_config("config/poc.yaml")
    rng = np.random.default_rng(0)
    segs = generate_pipe_network(rng, cfg)
    from shapely import wkt
    b = cfg.grm_bbox
    for s in segs:
        line = wkt.loads(s.geom_wkt_4326)
        minx, miny, maxx, maxy = line.bounds
        assert b["min_lon"] <= minx and maxx <= b["max_lon"]
        assert b["min_lat"] <= miny and maxy <= b["max_lat"]
