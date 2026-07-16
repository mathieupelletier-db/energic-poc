from __future__ import annotations
import os
from fastapi import FastAPI, Query
from fastapi.staticfiles import StaticFiles
from databricks import sql as dbsql
from databricks.sdk.core import Config
from .geojson import rows_to_feature_collection
from .queries import build_layer_query

# Built on first request (Config() authenticates eagerly, so it must not run at
# import time). Reads DATABRICKS_HOST + the app SP OAuth creds the Apps runtime injects.
_sdk_cfg = None

CATALOG = os.environ.get("POC_CATALOG", "energic_poc")
SCHEMA = os.environ.get("POC_SCHEMA", "methane")
WAREHOUSE_ID = os.environ.get("DATABRICKS_WAREHOUSE_ID", "")


def _table(name: str) -> str:
    return f"{CATALOG}.{SCHEMA}.{name}"


app = FastAPI(title="Énergir Methane POC")

# Per layer: (table, geom_col, select_cols, filter_cols). filter_cols is the set of
# columns that layer's table actually exposes for filtering — a global UI filter is
# only applied where its column exists (e.g. score_risque lives on pipes, not methane).
LAYERS = {
    "pipes": (_table("gold_segment_risk"), "geom",
              ["segment_id", "niveau", "score_risque", "sub_methane", "sub_leaks",
               "sub_works", "sub_vulnerability", "materiau", "annee_installation"],
              {"score_risque"}),
    "methane": (_table("gold_reliable_points"), "geom",
                ["source_file", "group_id", "conc_moy", "conc_min", "conc_max",
                 "conc_ecart_type", "n_lectures", "fiable", "nom_releve"],
                {"fiable", "dans_rayon"}),
    "events": (_table("silver_event_points"), "geom",
               ["event_type", "comment", "source_file"], set()),
    "leaks": (_table("silver_leaks"), "geom",
              ["leak_id", "type", "cause", "date"], {"date"}),
    "works": (_table("silver_works"), "geom",
              ["work_id", "type", "date"], {"date"}),
}


def _connect():
    global _sdk_cfg
    if _sdk_cfg is None:
        _sdk_cfg = Config()
    return dbsql.connect(
        server_hostname=_sdk_cfg.host.replace("https://", "").rstrip("/"),
        http_path=f"/sql/1.0/warehouses/{WAREHOUSE_ID}",
        credentials_provider=lambda: _sdk_cfg.authenticate)


def _run(table, geom, cols, bbox, filters, filter_cols):
    sql, params = build_layer_query(table, geom, cols, bbox, filters, filter_cols)
    with _connect() as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        names = [d[0] for d in cur.description]
        rows = [dict(zip(names, r)) for r in cur.fetchall()]
    return rows_to_feature_collection(rows)


@app.get("/api/{layer}")
def layer(layer: str, min_lon: float = Query(...), min_lat: float = Query(...),
          max_lon: float = Query(...), max_lat: float = Query(...),
          score_min: float | None = None, fiable: bool | None = None,
          dans_rayon: bool | None = None):
    table, geom, cols, filter_cols = LAYERS[layer]
    bbox = {"min_lon": min_lon, "min_lat": min_lat, "max_lon": max_lon, "max_lat": max_lat}
    filters = {"score_min": score_min, "fiable": fiable, "dans_rayon": dans_rayon}
    return _run(table, geom, cols, bbox, filters, filter_cols)


# Serve the built React app if present, else the no-build static frontend
# (app/web — vanilla MapLibre from CDN, no build toolchain required).
for _rel in ("../client/dist", "../web"):
    _static = os.path.join(os.path.dirname(__file__), *_rel.split("/"))
    if os.path.isdir(_static):
        app.mount("/", StaticFiles(directory=_static, html=True), name="static")
        break
