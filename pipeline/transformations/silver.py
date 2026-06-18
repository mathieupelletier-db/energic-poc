"""Silver layer (SDP): georeferenced point layers via native ST_* SQL.

The within-session run rule mirrors transform.sessionization.compute_group_ids:
a new run starts on a non-consecutive ID or a consecutive-distance break.

Internal pipeline tables are read with spark.read.table (the SDP dependency
mechanism) and exposed to the ST_* SQL through temp views; referencing them by
bare name in spark.sql would not register the dependency edge and the flow would
run before its inputs materialize.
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

from pyspark import pipelines as dp
from src.common.config import load_config

_cfg = load_config(_os.path.join(_ROOT, "config/poc.yaml"))
_DISP, _METRIC = _cfg.crs.display, _cfg.crs.metric
_THR = _cfg.transform.meme_emplacement_m


@dp.materialized_view(name="silver_measure_points", comment="Aggregated methane reading points (WGS84)")
@dp.expect("has_geometry", "geom IS NOT NULL")
@dp.expect("has_concentration", "conc_moy IS NOT NULL")
def silver_measure_points():
    spark.read.table("bronze_measures").createOrReplaceTempView("mp_measures")
    spark.read.table("bronze_informations").createOrReplaceTempView("mp_infos")
    return spark.sql(f"""
    WITH m_geo AS (
      SELECT *,
        ST_Transform(ST_SetSRID(ST_Point(Longitude_GPS, Latitude_GPS), {_DISP}), {_METRIC}) AS geom_proj,
        ST_Distance(
          ST_Transform(ST_SetSRID(ST_Point(Longitude_GPS, Latitude_GPS), {_DISP}), {_METRIC}),
          LAG(ST_Transform(ST_SetSRID(ST_Point(Longitude_GPS, Latitude_GPS), {_DISP}), {_METRIC}))
            OVER (PARTITION BY source_file ORDER BY ID)
        ) AS dist_prev,
        LAG(ID) OVER (PARTITION BY source_file ORDER BY ID) AS prev_id
      FROM mp_measures
    ),
    m_grp AS (
      SELECT *,
        SUM(CASE WHEN prev_id IS NULL THEN 0
                 WHEN ID <> prev_id + 1 OR dist_prev > {_THR} THEN 1
                 ELSE 0 END)
          OVER (PARTITION BY source_file ORDER BY ID
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS group_id
      FROM m_geo
    )
    SELECT g.source_file, g.group_id,
           MIN(g.ID) AS id_debut, MAX(g.ID) AS id_fin, COUNT(*) AS n_lectures,
           MIN(g.Timestamp) AS t_debut, MAX(g.Timestamp) AS t_fin,
           MIN(g.RawConcentration) AS conc_min, MAX(g.RawConcentration) AS conc_max,
           AVG(g.RawConcentration) AS conc_moy, STDDEV(g.RawConcentration) AS conc_ecart_type,
           AVG(g.Altitude_GPS) AS altitude_moy,
           ST_SetSRID(ST_Point(AVG(g.Longitude_GPS), AVG(g.Latitude_GPS)), {_DISP}) AS geom,
           ST_Transform(ST_SetSRID(ST_Point(AVG(g.Longitude_GPS), AVG(g.Latitude_GPS)), {_DISP}), {_METRIC}) AS geom_proj,
           g.source_file AS nom_releve, i.operateur, i.equipement, i.date_collecte
    FROM m_grp g
    LEFT JOIN mp_infos i USING (source_file)
    GROUP BY g.source_file, g.group_id, i.operateur, i.equipement, i.date_collecte
    """)


@dp.materialized_view(name="silver_event_points", comment="Event points (WGS84)")
@dp.expect("has_geometry", "geom IS NOT NULL")
def silver_event_points():
    spark.read.table("bronze_events").createOrReplaceTempView("ev_events")
    spark.read.table("bronze_informations").createOrReplaceTempView("ev_infos")
    return spark.sql(f"""
    SELECT e.*, e.source_file AS nom_releve,
           ST_SetSRID(ST_Point(e.Longitude_GPS, e.Latitude_GPS), {_DISP}) AS geom,
           i.operateur, i.equipement, i.date_collecte
    FROM ev_events e
    LEFT JOIN ev_infos i USING (source_file)
    """)


def _reprojected(src_table, view):
    # bronze_pipes/leaks/works are written by the generator job task (external to
    # this pipeline), so a bare spark.sql reference is safe; read.table keeps it uniform.
    spark.read.table(src_table).createOrReplaceTempView(view)
    return spark.sql(f"""
    SELECT *,
      ST_SetSRID(ST_GeomFromText(geom_wkt_6622), {_METRIC}) AS geom_proj,
      ST_Transform(ST_SetSRID(ST_GeomFromText(geom_wkt_6622), {_METRIC}), {_DISP}) AS geom
    FROM {view}
    """)


@dp.materialized_view(name="silver_pipes", comment="Pipe segments reprojected to WGS84 + metric")
@dp.expect("has_geometry", "geom IS NOT NULL")
@dp.expect("reprojection_round_trips", f"ST_Distance(geom_proj, ST_Transform(ST_SetSRID(geom, {_DISP}), {_METRIC})) < 1.0")
def silver_pipes():
    return _reprojected("bronze_pipes", "sp_src")


@dp.materialized_view(name="silver_leaks", comment="Historical leaks reprojected to WGS84 + metric")
def silver_leaks():
    return _reprojected("bronze_leaks", "sl_src")


@dp.materialized_view(name="silver_works", comment="Info-RTU works reprojected to WGS84 + metric")
def silver_works():
    return _reprojected("bronze_works", "sw_src")
