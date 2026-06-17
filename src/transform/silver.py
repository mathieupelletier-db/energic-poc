"""Run on Databricks. Builds silver point layers using native ST_* SQL.
The within-session run rule mirrors transform.sessionization.compute_group_ids:
a new run starts on a non-consecutive ID or a consecutive-distance break."""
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

CONFIG_PATH = _os.path.join(_ROOT, "config/poc.yaml")


def main():
    cfg = load_config(CONFIG_PATH)
    spark = SparkSession.builder.getOrCreate()
    m = cfg.table("bronze_measures")
    metric, disp = cfg.crs.metric, cfg.crs.display
    thr = cfg.transform.meme_emplacement_m

    spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW _m_geo AS
    SELECT *,
      ST_Transform(ST_SetSRID(ST_Point(Longitude_GPS, Latitude_GPS), {disp}), {metric}) AS geom_proj,
      ST_Distance(
        ST_Transform(ST_SetSRID(ST_Point(Longitude_GPS, Latitude_GPS), {disp}), {metric}),
        LAG(ST_Transform(ST_SetSRID(ST_Point(Longitude_GPS, Latitude_GPS), {disp}), {metric}))
          OVER (PARTITION BY source_file ORDER BY ID)
      ) AS dist_prev,
      LAG(ID) OVER (PARTITION BY source_file ORDER BY ID) AS prev_id
    FROM {m}
    """)

    spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW _m_grp AS
    SELECT *,
      SUM(CASE WHEN prev_id IS NULL THEN 0
               WHEN ID <> prev_id + 1 OR dist_prev > {thr} THEN 1
               ELSE 0 END)
        OVER (PARTITION BY source_file ORDER BY ID
              ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS group_id
    FROM _m_geo
    """)

    spark.sql(f"""
    CREATE OR REPLACE TABLE {cfg.table("silver_measure_points")} AS
    SELECT g.source_file,
           g.group_id,
           MIN(g.ID) AS id_debut, MAX(g.ID) AS id_fin, COUNT(*) AS n_lectures,
           MIN(g.Timestamp) AS t_debut, MAX(g.Timestamp) AS t_fin,
           MIN(g.RawConcentration) AS conc_min,
           MAX(g.RawConcentration) AS conc_max,
           AVG(g.RawConcentration) AS conc_moy,
           STDDEV(g.RawConcentration) AS conc_ecart_type,
           AVG(g.Altitude_GPS) AS altitude_moy,
           ST_SetSRID(ST_Point(AVG(g.Longitude_GPS), AVG(g.Latitude_GPS)), {disp}) AS geom,
           ST_Transform(ST_SetSRID(ST_Point(AVG(g.Longitude_GPS), AVG(g.Latitude_GPS)), {disp}), {metric}) AS geom_proj,
           g.source_file AS nom_releve,
           i.operateur, i.equipement, i.date_collecte
    FROM _m_grp g
    LEFT JOIN {cfg.table("bronze_informations")} i USING (source_file)
    GROUP BY g.source_file, g.group_id, i.operateur, i.equipement, i.date_collecte
    """)

    spark.sql(f"""
    CREATE OR REPLACE TABLE {cfg.table("silver_event_points")} AS
    SELECT e.*, e.source_file AS nom_releve,
           ST_SetSRID(ST_Point(e.Longitude_GPS, e.Latitude_GPS), {disp}) AS geom,
           i.operateur, i.equipement, i.date_collecte
    FROM {cfg.table("bronze_events")} e
    LEFT JOIN {cfg.table("bronze_informations")} i USING (source_file)
    """)

    for src, dst in (("bronze_pipes", "silver_pipes"),
                     ("bronze_leaks", "silver_leaks"),
                     ("bronze_works", "silver_works")):
        spark.sql(f"""
        CREATE OR REPLACE TABLE {cfg.table(dst)} AS
        SELECT *,
          ST_SetSRID(ST_GeomFromText(geom_wkt_6622), {metric}) AS geom_proj,
          ST_Transform(ST_SetSRID(ST_GeomFromText(geom_wkt_6622), {metric}), {disp}) AS geom
        FROM {cfg.table(src)}
        """)
    print("Silver tables built.")


if __name__ == "__main__":
    main()
