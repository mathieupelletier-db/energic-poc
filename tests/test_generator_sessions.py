import numpy as np
from src.common.config import load_config
from src.generator.network import generate_pipe_network
from src.generator.leaks import generate_leaks
from src.generator.sessions import generate_sessions

def _build():
    cfg = load_config("config/poc.yaml")
    rng = np.random.default_rng(3)
    segs = generate_pipe_network(rng, cfg)
    leaks = generate_leaks(rng, segs, cfg)
    sessions = generate_sessions(rng, segs, leaks, cfg)
    return cfg, segs, leaks, sessions

def test_sessions_have_sequential_measure_ids():
    _, _, _, sessions = _build()
    assert len(sessions) > 0
    m = sessions[0].measures
    ids = [r["ID"] for r in m]
    assert ids == sorted(ids)
    assert ids == list(range(ids[0], ids[0] + len(ids)))

def test_sessions_contain_immobile_runs():
    _, _, _, sessions = _build()
    found = False
    for s in sessions:
        coords = [(round(r["Latitude_GPS"], 6), round(r["Longitude_GPS"], 6)) for r in s.measures]
        for i in range(len(coords) - 2):
            if coords[i] == coords[i + 1] == coords[i + 2]:
                found = True
    assert found, "expected at least one immobile run (3 readings same spot)"

def test_sessions_have_elevated_conc_near_leaks():
    _, _, _, sessions = _build()
    max_conc = max(r["RawConcentration"] for s in sessions for r in s.measures)
    assert max_conc > 20.0

def test_sessions_emit_invalidating_event_pairs():
    cfg, _, _, sessions = _build()
    bases = set(cfg.generator.invalidating_bases)
    types = {e["event_type"] for s in sessions for e in s.events}
    assert any(f"{b}_start" in types for b in bases)
    assert any(f"{b}_stop" in types for b in bases)

def test_sessions_have_informations_row():
    _, _, _, sessions = _build()
    info = sessions[0].informations
    assert info["operateur"] and info["equipement"]
    assert sessions[0].name.endswith("") and sessions[0].name

def test_sessions_events_have_coordinates():
    _, _, _, sessions = _build()
    ev = sessions[0].events[0]
    assert "Latitude_GPS" in ev and "Longitude_GPS" in ev
    assert isinstance(ev["Latitude_GPS"], float)
