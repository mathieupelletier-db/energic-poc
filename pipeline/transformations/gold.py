"""Gold layer (SDP): reliability, pipe proximity, and per-segment risk score.

Reliability and scoring reuse the unit-tested pure functions
(src.analytics.reliability / src.analytics.scoring) applied with distributed
pandas (applyInPandas / mapInPandas) rather than driver-side toPandas, which SDP
dataset functions prohibit. Internal pipeline tables are read with
spark.read.table so SDP wires the dependency edges; bare spark.sql names do not.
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

import cloudpickle
from pyspark import cloudpickle as _pyspark_cloudpickle
import pandas as pd
from pyspark import pipelines as dp
from src.common.config import load_config
from src.analytics import reliability as _rel_mod, scoring as _score_mod

# Ship helper modules to executors by value (sys.path bootstrap is driver-only).
# PySpark serializes UDFs with its vendored cloudpickle, so register on both.
for _cp in (cloudpickle, _pyspark_cloudpickle):
    _cp.register_pickle_by_value(_rel_mod)
    _cp.register_pickle_by_value(_score_mod)
from src.analytics.reliability import classify_reliability
from src.analytics.scoring import score_segment

_cfg = load_config(_os.path.join(_ROOT, "config/poc.yaml"))
_RAYON = _cfg.gold.rayon_sniffer_m
_SEARCH = _cfg.gold.search_radius_m
_LEAK_BUF = _cfg.gold.leak_buffer_m
_WORKS_BUF = _cfg.gold.works_buffer_m
_INVALIDATING = _cfg.generator.invalidating_bases
_SCORING = _cfg.gold.scoring

_REL_SCHEMA = "source_file string, group_id long, fiable boolean, raison_exclusion string"
_SCORE_SCHEMA = (
    "segment_id string, materiau string, classe_pression string, annee_installation long, "
    "pipe_age_years long, methane_count long, methane_max_conc double, leak_count long, "
    "works_count long, score_risque double, niveau string, sub_methane double, sub_leaks double, "
    "sub_works double, sub_vulnerability double")
_SCORE_COLS = [c.strip().split(" ")[0] for c in _SCORE_SCHEMA.split(",")]


def _classify(key, mpdf, epdf):
    evs = epdf[["event_type", "event_id"]].to_dict("records") if not epdf.empty else []
    rows = []
    for _, r in mpdf.iterrows():
        ids = list(range(int(r["id_debut"]), int(r["id_fin"]) + 1))
        reasons = {v[1] for v in classify_reliability(ids, evs, _INVALIDATING).values() if v[1]}
        rows.append((key[0], int(r["group_id"]), len(reasons) == 0, ",".join(sorted(reasons)) or None))
    return pd.DataFrame(rows, columns=["source_file", "group_id", "fiable", "raison_exclusion"])


def _score(iterator):
    for pdf in iterator:
        if pdf.empty:
            yield pd.DataFrame(columns=_SCORE_COLS)
            continue
        recs = []
        for _, row in pdf.iterrows():
            d = row.to_dict()
            s = score_segment(d, _SCORING)
            d.update({"score_risque": s["score_risque"], "niveau": s["niveau"],
                      **{f"sub_{k}": v for k, v in s["sous_scores"].items()}})
            recs.append(d)
        yield pd.DataFrame(recs)[_SCORE_COLS]


@dp.materialized_view(name="gold_reliable_base", comment="Measure points + reliability flag (pre-proximity)")
def gold_reliable_base():
    measures = spark.read.table("silver_measure_points")
    events = spark.read.table("silver_event_points").select("source_file", "event_type", "event_id")
    flags = (measures.select("source_file", "group_id", "id_debut", "id_fin")
             .groupBy("source_file")
             .cogroup(events.groupBy("source_file"))
             .applyInPandas(_classify, schema=_REL_SCHEMA))
    return measures.join(flags, ["source_file", "group_id"], "left")


@dp.materialized_view(name="gold_points_pipe_proximity", comment="Nearest pipe per reliable reading")
def gold_points_pipe_proximity():
    spark.read.table("gold_reliable_base").createOrReplaceTempView("prox_rb")
    spark.read.table("silver_pipes").createOrReplaceTempView("prox_pipes")
    return spark.sql(f"""
    SELECT source_file, group_id, segment_id, distance_conduite_m,
           distance_conduite_m <= {_RAYON} AS dans_rayon,
           GREATEST(0.0, 1.0 - distance_conduite_m / {_RAYON}) AS indicateur_proximite
    FROM (
      SELECT *, ROW_NUMBER() OVER (
        PARTITION BY source_file, group_id ORDER BY distance_conduite_m) AS rn
      FROM (
        SELECT p.source_file, p.group_id, pi.segment_id,
               ST_Distance(p.geom_proj, pi.geom_proj) AS distance_conduite_m
        FROM prox_rb p
        JOIN prox_pipes pi ON ST_DWithin(p.geom_proj, pi.geom_proj, {_SEARCH})
        WHERE p.fiable = true))
    WHERE rn = 1
    """)


@dp.materialized_view(name="gold_reliable_points", comment="Reliable reading points + proximity flags")
@dp.expect("has_geometry", "geom IS NOT NULL")
def gold_reliable_points():
    spark.read.table("gold_reliable_base").createOrReplaceTempView("grp_rb")
    spark.read.table("gold_points_pipe_proximity").createOrReplaceTempView("grp_prox")
    return spark.sql("""
    SELECT r.*, p.segment_id, p.distance_conduite_m,
           COALESCE(p.dans_rayon, false) AS dans_rayon, p.indicateur_proximite
    FROM grp_rb r
    LEFT JOIN grp_prox p USING (source_file, group_id)
    """)


@dp.materialized_view(name="gold_segment_risk", comment="Per-segment leak risk score (0-100) with geometry")
@dp.expect("has_geometry", "geom IS NOT NULL")
@dp.expect("score_in_range", "score_risque BETWEEN 0 AND 100")
def gold_segment_risk():
    spark.read.table("gold_points_pipe_proximity").createOrReplaceTempView("risk_prox")
    spark.read.table("gold_reliable_base").createOrReplaceTempView("risk_rb")
    spark.read.table("silver_pipes").createOrReplaceTempView("risk_pipes")
    spark.read.table("silver_leaks").createOrReplaceTempView("risk_leaks")
    spark.read.table("silver_works").createOrReplaceTempView("risk_works")
    feats = spark.sql(f"""
    WITH seg_methane AS (
      SELECT prox.segment_id, COUNT(*) AS methane_count, MAX(pts.conc_max) AS methane_max_conc
      FROM risk_prox prox
      JOIN risk_rb pts USING (source_file, group_id)
      WHERE prox.dans_rayon = true
      GROUP BY prox.segment_id
    ),
    seg_leaks AS (
      SELECT pi.segment_id, COUNT(l.leak_id) AS leak_count
      FROM risk_pipes pi LEFT JOIN risk_leaks l ON ST_DWithin(pi.geom_proj, l.geom_proj, {_LEAK_BUF})
      GROUP BY pi.segment_id
    ),
    seg_works AS (
      SELECT pi.segment_id, COUNT(w.work_id) AS works_count
      FROM risk_pipes pi LEFT JOIN risk_works w ON ST_DWithin(pi.geom_proj, w.geom_proj, {_WORKS_BUF})
      GROUP BY pi.segment_id
    )
    SELECT pi.segment_id, pi.materiau, pi.classe_pression, pi.annee_installation,
           (YEAR(CURRENT_DATE()) - pi.annee_installation) AS pipe_age_years,
           COALESCE(m.methane_count, 0) AS methane_count,
           COALESCE(m.methane_max_conc, 0.0) AS methane_max_conc,
           COALESCE(lk.leak_count, 0) AS leak_count,
           COALESCE(wk.works_count, 0) AS works_count
    FROM risk_pipes pi
    LEFT JOIN seg_methane m USING (segment_id)
    LEFT JOIN seg_leaks lk USING (segment_id)
    LEFT JOIN seg_works wk USING (segment_id)
    """)
    scored = feats.mapInPandas(_score, schema=_SCORE_SCHEMA)
    pipes_geom = spark.read.table("silver_pipes").select("segment_id", "geom", "geom_proj")
    return scored.join(pipes_geom, "segment_id")
