"""Post-pipeline check: the one cross-table assertion that doesn't map to a
per-row SDP expectation. Row-level checks (non-null geometry, reprojection
tolerance, score range) live as expectations on the SDP tables.
"""
from __future__ import annotations
import os as _os, sys as _sys, glob as _glob


def _bundle_root():
    d = _os.getcwd()
    for _ in range(12):
        if _os.path.exists(_os.path.join(d, "config", "poc.yaml")):
            return d
        nd = _os.path.dirname(d)
        if nd == d:
            break
        d = nd
    for c in _glob.glob("/Workspace/**/files/config/poc.yaml", recursive=True):
        return _os.path.dirname(_os.path.dirname(c))
    raise RuntimeError("bundle root (config/poc.yaml) not found")


_ROOT = _bundle_root()
if _ROOT not in _sys.path:
    _sys.path.insert(0, _ROOT)

from pyspark.sql import SparkSession
from src.common.config import load_config


def main():
    cfg = load_config(_os.path.join(_ROOT, "config/poc.yaml"))
    spark = SparkSession.builder.getOrCreate()

    assert spark.table(cfg.table("gold_segment_risk")).count() > 0, "gold_segment_risk is empty"

    corr = spark.sql(f"""
      SELECT AVG(CASE WHEN leak_count > 0 THEN score_risque END) AS with_leaks,
             AVG(CASE WHEN leak_count = 0 THEN score_risque END) AS without_leaks
      FROM {cfg.table("gold_segment_risk")}""").collect()[0]
    assert (corr["with_leaks"] or 0) >= (corr["without_leaks"] or 0), \
        "risk not correlated with leaks"

    print("Correlation check passed.")


if __name__ == "__main__":
    main()
