import sqlite3, zipfile, io, os
import numpy as np
from src.common.config import load_config
from src.generator.network import generate_pipe_network
from src.generator.leaks import generate_leaks
from src.generator.sessions import generate_sessions
from src.generator.ngs_writer import write_ngs

def test_ngs_is_valid_zip_with_three_tables(tmp_path):
    cfg = load_config("config/poc.yaml")
    rng = np.random.default_rng(4)
    segs = generate_pipe_network(rng, cfg)
    leaks = generate_leaks(rng, segs, cfg)
    sessions = generate_sessions(rng, segs, leaks, cfg)
    path = write_ngs(sessions[0], str(tmp_path))
    assert path.endswith(".NGS")
    assert os.path.exists(path)
    with zipfile.ZipFile(path) as z:
        assert "MissionData.db" in z.namelist()
        db_bytes = z.read("MissionData.db")
    con = sqlite3.connect(":memory:")
    con.deserialize(db_bytes) if hasattr(con, "deserialize") else None
    tmp_db = tmp_path / "x.db"
    tmp_db.write_bytes(db_bytes)
    con2 = sqlite3.connect(str(tmp_db))
    tables = {r[0] for r in con2.execute(
        "SELECT name FROM sqlite_master WHERE type='table'")}
    assert {"Measures_inspectra", "Events", "Informations"} <= tables
    n = con2.execute("SELECT COUNT(*) FROM Measures_inspectra").fetchone()[0]
    assert n == len(sessions[0].measures)
