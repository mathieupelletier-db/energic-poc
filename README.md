# Énergir — Methane Leak Detection POC

*([Version française (Canada)](README.fr-CA.md))*

End-to-end Databricks proof-of-concept that turns methane-sniffer survey data into
georeferenced point layers, scores per-segment leak risk across the gas network, and
serves it all on an interactive map.

Built as a **thin vertical slice** on **synthetic data**: a generator produces realistic
`.NGS` survey files plus a pipe network, leak history, and field-work data, then a
medallion pipeline (bronze → silver → gold) processes them with native Databricks
geospatial SQL, and a Databricks App renders the result.

> **Live deployment:** https://energic-methane-map-7405612117836809.9.azure.databricksapps.com
> (workspace `adb-7405612117836809`, catalog `classic_stable_2cn624`, schema `methane`)

---

## What it does

1. **Generate** synthetic, spatially-coherent data for the Greater Montreal area: a pipe
   network (Lambert Québec, EPSG:6622), historical leaks (biased to old/cast-iron pipes),
   Info-RTU works, and `.NGS` collection sessions (zip + SQLite, mimicking the Inspectra
   sniffer) where methane concentration spikes near simulated leaks.
2. **Ingest** (`bronze`) the `.NGS` files via `binaryFile` + `sqlite3` into Delta tables.
3. **Transform** (`silver`) into georeferenced point layers (WGS84): aggregate consecutive
   readings at the same location into single points with min/max/mean/stddev concentration,
   build event points, enrich with survey metadata, and reproject the pipe layers.
4. **Analyze** (`gold`):
   - **Reliability** — flag readings taken during invalidating events (water in circuit, test).
   - **Proximity** — nearest pipe per reliable reading, within the ~2.4 m sniffer radius.
   - **Risk score** per pipe segment (0–100) from a transparent weighted blend of methane
     signal, leak history, nearby works, and pipe vulnerability (age/material/pressure).
5. **Visualize** — a FastAPI + MapLibre Databricks App with toggleable layers, filters,
   a risk legend, and click popups (including score breakdowns).

All geospatial work uses **native Databricks `ST_*` SQL** (no Sedona/Mosaic). Risk-bearing
algorithms (reading sessionization, reliability windows, scoring math, GeoJSON serialization)
are pure-Python modules unit-tested locally; the Spark/`ST_*` pipeline is validated by an
integration job task.

---

## Architecture

```
[0] generator (pure Python)  ──>  .NGS files in a UC Volume
                                   + bronze_pipes / bronze_leaks / bronze_works (Delta)
                                          │
[1] bronze  binaryFile + sqlite3  ──>  bronze_measures / bronze_events / bronze_informations
                                          │
[2] silver  ST_Point / ST_Transform / run-aggregation  ──>  silver_measure_points,
                                   silver_event_points, silver_pipes/leaks/works
                                          │
[3] gold    reliability + ST_DWithin proximity + scoring  ──>  gold_reliable_points,
                                   gold_points_pipe_proximity, gold_segment_risk
                                          │
[4] app     FastAPI (SP OAuth → SQL warehouse) + React/MapLibre  ──>  interactive map
```

CRS: GPS readings in **WGS84 (EPSG:4326)**; pipes/leaks/works in **Quebec Lambert NAD83 CSRS
(EPSG:6622)**. Distance math runs in the metric CRS; the map displays WGS84.

---

## Repository layout

```
energic-poc/
├── databricks.yml              # DAB bundle (sync.include ships the built frontend)
├── config/poc.yaml             # all tunable parameters (thresholds, weights, GRM bbox)
├── requirements-dev.txt        # local dev/test deps
├── src/
│   ├── common/config.py        # config loader (dataclasses)
│   ├── generator/              # synthetic data: network, leaks, works, sessions, ngs_writer, main
│   ├── ingest/                 # ngs_reader (pure) + bronze (Spark entrypoint)
│   ├── transform/              # sessionization (pure) + silver (Spark entrypoint)
│   └── analytics/              # reliability, scoring (pure) + gold (Spark entrypoint)
├── scripts/verify_pipeline.py  # integration assertions (final job task)
├── resources/                  # DAB job + app definitions
├── app/
│   ├── server/                 # FastAPI: geojson + queries (pure) + main
│   ├── client/                 # React + Vite + MapLibre (the built frontend)
│   ├── web/index.html          # no-build fallback frontend (vanilla MapLibre via CDN)
│   ├── app.yaml                # Databricks App config
│   └── requirements.txt        # app runtime deps
├── tests/                      # pytest unit tests (pure logic)
└── docs/superpowers/           # design spec + implementation plan
```

---

## Local development

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements-dev.txt
.venv/bin/python -m pytest -q          # 32 unit tests (generator, ingest, transform, analytics, app)
```

The unit tests cover the pure logic only — no Spark required. The `ST_*` pipeline is
validated on Databricks by the `verify` job task.

---

## Deploy & run on Databricks

Prerequisites: the Databricks CLI, a Unity Catalog schema + volume to write to, and a SQL
warehouse for the App.

```bash
# 1. Authenticate (plaintext token storage avoids OS-keyring refresh issues)
DATABRICKS_AUTH_STORAGE=plaintext databricks auth login --profile <profile>
export DATABRICKS_AUTH_STORAGE=plaintext

# 2. Build the frontend (needs npm registry access)
cd app/client && npm install && npm run build && cd ../..

# 3. Deploy the bundle (job + app); pass your SQL warehouse id
databricks bundle deploy -t dev -p <profile> --var="warehouse_id=<warehouse-id>"

# 4. Run the data pipeline (generate → bronze → silver → gold → verify)
databricks bundle run methane_pipeline -t dev -p <profile>

# 5. Deploy the app, then grant its service principal read access (one time)
databricks bundle run methane_map -t dev -p <profile>
#   GRANT USE CATALOG ON CATALOG <catalog> TO `<app-sp-client-id>`;
#   GRANT USE SCHEMA, SELECT ON SCHEMA <catalog>.<schema> TO `<app-sp-client-id>`;
```

Target catalog/schema/volume are set in `config/poc.yaml` (and the App reads
`POC_CATALOG`/`POC_SCHEMA` from `app/app.yaml`). The job runs on **serverless** compute;
the `verify` task asserts the pipeline produced correct, correlated results.

### Frontend notes

- The React build output (`app/client/dist/`) is gitignored but force-synced to the
  workspace via `sync.include` in `databricks.yml`, so the App serves it.
- If `dist/` is absent, the App automatically falls back to `app/web/index.html` — a
  no-build vanilla-MapLibre page that loads its dependency from a CDN (handy when npm
  registry access is unavailable).
- Basemap: CARTO Positron (free, no API key).

---

## Configuration (`config/poc.yaml`)

| Key | Default | Purpose |
|-----|---------|---------|
| `crs.display` / `crs.metric` | 4326 / 6622 | display vs. metric CRS |
| `transform.meme_emplacement_m` | 0.5 | distance threshold for merging consecutive readings |
| `gold.rayon_sniffer_m` | 2.4 | sniffer scan radius; "within range" of a pipe |
| `gold.scoring.weights` | methane .40 / leaks .25 / works .15 / vulnerability .20 | risk-score blend |
| `generator.n_sessions` / `leak_rate` | 60 / 0.18 | volume and signal density of synthetic data |

To make a demo punchier (the methane signal is sparse by design), raise `n_sessions` and/or
`leak_rate` and rerun the pipeline.

---

## Status

Fully deployed and verified end-to-end on `adb-7405612117836809`: pipeline green
(177 segments, 31 leaks, 17 works, 60 NGS files → all bronze/silver/gold tables built,
verification passed) and the App serving the interactive map backed by live gold tables.

Out of scope for this POC (future iterations): real data ingestion from the on-prem SQL
Server Enterprise Geodatabase, a trained ML model for risk prediction, and Lakebase for
App latency.
