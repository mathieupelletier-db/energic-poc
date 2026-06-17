"""Run on Databricks. Builds gold tables: reliable points, pipe proximity,
per-segment risk."""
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
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from src.common.config import load_config
from src.analytics.reliability import classify_reliability
from src.analytics.scoring import score_segment

CONFIG_PATH = _os.path.join(_ROOT, "config/poc.yaml")


def main():
    cfg = load_config(CONFIG_PATH)
    spark = SparkSession.builder.getOrCreate()
    metric = cfg.crs.metric
    invalidating = cfg.generator.invalidating_bases

    # --- 6a reliability (apply pure function per session) ---
    events = spark.table(cfg.table("silver_event_points")) \
        .select("source_file", "event_type", "event_id").toPandas()
    # Pull only non-geometry columns: Arrow/pandas cannot serialize the GEOMETRY
    # columns (geom/geom_proj). The reliability check only needs the id ranges.
    points = spark.table(cfg.table("silver_measure_points")) \
        .select("source_file", "group_id", "id_debut", "id_fin").toPandas()

    rel_rows = []
    for source, grp in points.groupby("source_file"):
        evs = events[events.source_file == source][["event_type", "event_id"]].to_dict("records")
        for _, r in grp.iterrows():
            ids = list(range(int(r["id_debut"]), int(r["id_fin"]) + 1))
            cls = classify_reliability(ids, evs, invalidating)
            reasons = {v[1] for v in cls.values() if v[1]}
            rel_rows.append({"source_file": source, "group_id": int(r["group_id"]),
                             "fiable": len(reasons) == 0,
                             "raison_exclusion": ",".join(sorted(reasons)) or None})
    rel_schema = "source_file string, group_id long, fiable boolean, raison_exclusion string"
    rel_sdf = (spark.createDataFrame(pd.DataFrame(rel_rows))
               if rel_rows else spark.createDataFrame([], rel_schema))
    spark.table(cfg.table("silver_measure_points")) \
        .join(rel_sdf, ["source_file", "group_id"], "left") \
        .createOrReplaceTempView("_reliable")

    # --- 6b proximity to nearest pipe (ST_DWithin + nearest) ---
    r = cfg.gold.search_radius_m
    rayon = cfg.gold.rayon_sniffer_m
    spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW _cand AS
    SELECT p.source_file, p.group_id, pi.segment_id,
           ST_Distance(p.geom_proj, pi.geom_proj) AS distance_conduite_m
    FROM _reliable p
    JOIN {cfg.table("silver_pipes")} pi
      ON ST_DWithin(p.geom_proj, pi.geom_proj, {r})
    WHERE p.fiable = true
    """)
    spark.sql(f"""
    CREATE OR REPLACE TABLE {cfg.table("gold_points_pipe_proximity")} AS
    SELECT source_file, group_id, segment_id, distance_conduite_m,
           distance_conduite_m <= {rayon} AS dans_rayon,
           GREATEST(0.0, 1.0 - distance_conduite_m / {rayon}) AS indicateur_proximite
    FROM (
      SELECT *, ROW_NUMBER() OVER (
        PARTITION BY source_file, group_id ORDER BY distance_conduite_m) AS rn
      FROM _cand)
    WHERE rn = 1
    """)
    spark.sql(f"""
    CREATE OR REPLACE TABLE {cfg.table("gold_reliable_points")} AS
    SELECT r.*, p.segment_id, p.distance_conduite_m,
           COALESCE(p.dans_rayon, false) AS dans_rayon,
           p.indicateur_proximite
    FROM _reliable r
    LEFT JOIN {cfg.table("gold_points_pipe_proximity")} p USING (source_file, group_id)
    """)

    # --- 6c per-segment features then pure scoring ---
    lb, wb = cfg.gold.leak_buffer_m, cfg.gold.works_buffer_m
    spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW _seg_methane AS
    SELECT prox.segment_id,
           COUNT(*) AS methane_count,
           MAX(pts.conc_max) AS methane_max_conc
    FROM {cfg.table("gold_points_pipe_proximity")} prox
    JOIN {cfg.table("gold_reliable_points")} pts USING (source_file, group_id)
    WHERE prox.dans_rayon = true
    GROUP BY prox.segment_id
    """)
    spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW _seg_leaks AS
    SELECT pi.segment_id, COUNT(l.leak_id) AS leak_count
    FROM {cfg.table("silver_pipes")} pi
    LEFT JOIN {cfg.table("silver_leaks")} l
      ON ST_DWithin(pi.geom_proj, l.geom_proj, {lb})
    GROUP BY pi.segment_id
    """)
    spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW _seg_works AS
    SELECT pi.segment_id, COUNT(w.work_id) AS works_count
    FROM {cfg.table("silver_pipes")} pi
    LEFT JOIN {cfg.table("silver_works")} w
      ON ST_DWithin(pi.geom_proj, w.geom_proj, {wb})
    GROUP BY pi.segment_id
    """)
    feats = spark.sql(f"""
    SELECT pi.segment_id, pi.materiau, pi.classe_pression, pi.annee_installation,
           (YEAR(CURRENT_DATE()) - pi.annee_installation) AS pipe_age_years,
           COALESCE(m.methane_count, 0) AS methane_count,
           COALESCE(m.methane_max_conc, 0.0) AS methane_max_conc,
           COALESCE(lk.leak_count, 0) AS leak_count,
           COALESCE(wk.works_count, 0) AS works_count
    FROM {cfg.table("silver_pipes")} pi
    LEFT JOIN _seg_methane m USING (segment_id)
    LEFT JOIN _seg_leaks lk USING (segment_id)
    LEFT JOIN _seg_works wk USING (segment_id)
    """).toPandas()

    scoring_cfg = cfg.gold.scoring
    scored = []
    for _, row in feats.iterrows():
        s = score_segment(row.to_dict(), scoring_cfg)
        scored.append({**row.to_dict(), "score_risque": s["score_risque"],
                       "niveau": s["niveau"], **{f"sub_{k}": v for k, v in s["sous_scores"].items()}})
    if not scored:
        raise RuntimeError("No segments to score — silver_pipes is empty; run silver first.")
    # Scores come back via pandas (no geometry — Arrow can't carry GEOMETRY).
    # Attach the pipe geometry from silver_pipes by segment_id so the map layer
    # has a `geom` to render and bbox-filter on.
    spark.createDataFrame(pd.DataFrame(scored)).createOrReplaceTempView("_scored")
    spark.sql(f"""
    CREATE OR REPLACE TABLE {cfg.table("gold_segment_risk")} AS
    SELECT sc.*, pi.geom, pi.geom_proj
    FROM _scored sc
    JOIN {cfg.table("silver_pipes")} pi USING (segment_id)
    """)
    print("Gold tables built.")


if __name__ == "__main__":
    main()
