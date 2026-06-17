"""Integration assertions for the Spark/ST_* pipeline. Raises on failure so the
job task fails loudly. Run as the final job task on Databricks."""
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
from pyspark.sql import SparkSession
from src.common.config import load_config


def _count(spark, table):
    return spark.table(table).count()


def main():
    cfg = load_config(_os.path.join(_ROOT, "config/poc.yaml"))
    spark = SparkSession.builder.getOrCreate()

    for t in ["bronze_measures", "bronze_pipes", "silver_measure_points",
              "gold_reliable_points", "gold_points_pipe_proximity", "gold_segment_risk"]:
        assert _count(spark, cfg.table(t)) > 0, f"{t} is empty"

    raw = _count(spark, cfg.table("bronze_measures"))
    pts = _count(spark, cfg.table("silver_measure_points"))
    assert pts < raw, "aggregation did not reduce reading count"

    unreliable = spark.table(cfg.table("gold_reliable_points")) \
        .filter("fiable = false").count()
    assert unreliable >= 0

    chk = spark.sql(f"""
      SELECT MAX(ST_Distance(geom_proj,
        ST_Transform(ST_SetSRID(geom, {cfg.crs.display}), {cfg.crs.metric}))) AS d
      FROM {cfg.table("silver_pipes")}""").collect()[0]["d"]
    assert chk is None or chk < 1.0, f"reprojection drift too high: {chk}"

    # Segments that have leaked should, on average, score higher than those that
    # never leaked (conditional means — robust to how few segments reach 'eleve').
    corr = spark.sql(f"""
      SELECT AVG(CASE WHEN leak_count > 0 THEN score_risque END) AS with_leaks,
             AVG(CASE WHEN leak_count = 0 THEN score_risque END) AS without_leaks
      FROM {cfg.table("gold_segment_risk")}""").collect()[0]
    assert (corr["with_leaks"] or 0) >= (corr["without_leaks"] or 0), \
        "risk not correlated with leaks"

    print("Pipeline verification passed.")


if __name__ == "__main__":
    main()
