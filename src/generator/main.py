"""Run on Databricks (job task). Generates synthetic Delta layers and NGS files."""
from __future__ import annotations
import os as _os, sys as _sys, glob as _glob
def _find_bundle_root():
    d = _os.getcwd()
    for _ in range(10):
        if _os.path.exists(_os.path.join(d, "config", "poc.yaml")):
            return d
        nd = _os.path.dirname(d)
        if nd == d:
            break
        d = nd
    for c in _glob.glob("/Workspace/Users/*/.bundle/energic-poc/*/files"):
        if _os.path.exists(_os.path.join(c, "config", "poc.yaml")):
            return c
    raise RuntimeError("bundle root not found (config/poc.yaml)")
_ROOT = _find_bundle_root()
if _ROOT not in _sys.path:
    _sys.path.insert(0, _ROOT)
import numpy as np
from pyspark.sql import SparkSession
from src.common.config import load_config
from src.generator.network import generate_pipe_network
from src.generator.leaks import generate_leaks
from src.generator.works import generate_works
from src.generator.sessions import generate_sessions
from src.generator.ngs_writer import write_ngs

CONFIG_PATH = _os.path.join(_ROOT, "config/poc.yaml")


def main():
    cfg = load_config(CONFIG_PATH)
    spark = SparkSession.builder.getOrCreate()
    rng = np.random.default_rng(cfg.generator.seed)

    segments = generate_pipe_network(rng, cfg)
    leaks = generate_leaks(rng, segments, cfg)
    works = generate_works(rng, segments, cfg)

    spark.createDataFrame([s.__dict__ for s in segments]).write.mode("overwrite") \
        .saveAsTable(cfg.table("bronze_pipes"))
    spark.createDataFrame([{**l.__dict__, "date": l.date.isoformat()} for l in leaks]) \
        .write.mode("overwrite").saveAsTable(cfg.table("bronze_leaks"))
    spark.createDataFrame([{**w.__dict__, "date": w.date.isoformat()} for w in works]) \
        .write.mode("overwrite").saveAsTable(cfg.table("bronze_works"))

    sessions = generate_sessions(rng, segments, leaks, cfg)
    import os, shutil, tempfile
    # Build NGS files in a writable temp dir (serverless has no /local_disk0),
    # then copy each into the UC Volume (POSIX-accessible at /Volumes/...).
    local_dir = tempfile.mkdtemp(prefix="ngs_")
    os.makedirs(cfg.raw_volume, exist_ok=True)
    for sess in sessions:
        p = write_ngs(sess, local_dir)
        shutil.copy(p, f"{cfg.raw_volume}/{os.path.basename(p)}")
    print(f"Generated {len(segments)} segments, {len(leaks)} leaks, "
          f"{len(works)} works, {len(sessions)} NGS files.")


if __name__ == "__main__":
    main()
