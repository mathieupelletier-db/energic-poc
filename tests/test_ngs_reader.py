import numpy as np
from src.common.config import load_config
from src.generator.network import generate_pipe_network
from src.generator.leaks import generate_leaks
from src.generator.sessions import generate_sessions
from src.generator.ngs_writer import write_ngs
from src.ingest.ngs_reader import read_ngs_bytes, NgsReadError

def _make_ngs(tmp_path):
    cfg = load_config("config/poc.yaml")
    rng = np.random.default_rng(5)
    segs = generate_pipe_network(rng, cfg)
    leaks = generate_leaks(rng, segs, cfg)
    sessions = generate_sessions(rng, segs, leaks, cfg)
    path = write_ngs(sessions[0], str(tmp_path))
    return path, sessions[0]

def test_read_ngs_returns_three_frames(tmp_path):
    path, sess = _make_ngs(tmp_path)
    with open(path, "rb") as f:
        out = read_ngs_bytes(f.read())
    assert set(out.keys()) == {"measures", "events", "informations"}
    assert len(out["measures"]) == len(sess.measures)
    assert "RawConcentration" in out["measures"].columns

def test_read_ngs_raises_on_garbage():
    import pytest
    with pytest.raises(NgsReadError):
        read_ngs_bytes(b"not a zip file")
