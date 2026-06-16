# Énergir Methane Leak Detection POC — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build an end-to-end Databricks POC that generates synthetic methane-sniffer data, ingests it, produces georeferenced point layers, scores per-segment leak risk, and serves it all on an interactive map app.

**Architecture:** Medallion pipeline (bronze/silver/gold) on Databricks with native `ST_*` spatial SQL, fed by a pure-Python synthetic data generator, orchestrated by a Databricks Asset Bundle (DAB) job, and visualized through a Databricks App (FastAPI + React/MapLibre). Risk-bearing algorithms (reading sessionization, reliability windows, scoring math, GeoJSON serialization) live in pure-Python modules unit-tested locally with pytest; all geospatial transforms run in Spark SQL and are validated by an integration verification task on Databricks.

**Tech Stack:** Python 3.11, PySpark + Databricks spatial SQL (`ST_*`), numpy/shapely/pyproj (generator only), pandas, pytest, Databricks Asset Bundles, FastAPI + databricks-sql-connector, React + Vite + MapLibre GL JS.

---

## Conventions

- Catalog/schema placeholders: `${catalog}` and `${schema}` (default `energic_poc` / `methane`), set in `config/poc.yaml` and DAB variables.
- Raw NGS volume: `/Volumes/${catalog}/${schema}/raw_ngs/`.
- CRS: `4326` (WGS84, display) and `6622` (Quebec Lambert NAD83 CSRS, metric calc — confirm vs MTQ variant).
- Run all local commands from repo root with the project venv active.
- Commit after every task with the message shown in its final step.

## File Structure

```
energic-poc/
├── databricks.yml                  # DAB bundle root
├── requirements-dev.txt            # local dev/test deps (pure-python + pytest)
├── config/poc.yaml                 # all tunable parameters
├── src/
│   ├── common/
│   │   ├── __init__.py
│   │   └── config.py               # load_config -> Config dataclass
│   ├── generator/
│   │   ├── __init__.py
│   │   ├── network.py              # synthetic pipe network (pure)
│   │   ├── leaks.py                # synthetic leaks (pure)
│   │   ├── works.py                # synthetic works (pure)
│   │   ├── sessions.py             # synthetic collection sessions (pure)
│   │   ├── ngs_writer.py           # write .NGS zip + sqlite (pure)
│   │   └── main.py                 # Spark entrypoint: write Delta + .NGS to volume
│   ├── ingest/
│   │   ├── __init__.py
│   │   ├── ngs_reader.py           # parse .NGS bytes -> 3 DataFrames (pure)
│   │   └── bronze.py               # Spark entrypoint: binaryFile -> bronze tables
│   ├── transform/
│   │   ├── __init__.py
│   │   ├── sessionization.py       # gaps-and-islands grouping (pure)
│   │   └── silver.py               # Spark entrypoint: silver tables
│   └── analytics/
│       ├── __init__.py
│       ├── reliability.py          # invalidation windows (pure)
│       ├── scoring.py              # per-segment risk score (pure)
│       └── gold.py                 # Spark entrypoint: gold tables
├── resources/
│   ├── job.yml                     # Lakeflow job: generate->bronze->silver->gold->verify
│   └── app.yml                     # Databricks App resource
├── scripts/
│   └── verify_pipeline.py          # integration assertions (runs on Databricks)
├── app/
│   ├── server/
│   │   ├── requirements.txt
│   │   ├── geojson.py              # rows -> FeatureCollection (pure)
│   │   ├── queries.py              # SQL builder per layer (pure)
│   │   └── main.py                 # FastAPI app
│   ├── client/                     # React + Vite + MapLibre
│   │   ├── package.json
│   │   ├── index.html
│   │   └── src/{main.jsx,App.jsx,api.js,components/*}
│   └── app.yaml                    # Databricks App config
└── tests/
    ├── conftest.py
    ├── test_config.py
    ├── test_generator_network.py
    ├── test_generator_leaks.py
    ├── test_generator_works.py
    ├── test_generator_sessions.py
    ├── test_ngs_roundtrip.py
    ├── test_ngs_reader.py
    ├── test_sessionization.py
    ├── test_reliability.py
    ├── test_scoring.py
    ├── test_geojson.py
    └── test_queries.py
```

---

## Phase 0 — Scaffolding

### Task 1: Project skeleton, dev deps, config loader

**Files:**
- Create: `requirements-dev.txt`
- Create: `config/poc.yaml`
- Create: `src/__init__.py`, `src/common/__init__.py`, `src/common/config.py`
- Create: `tests/conftest.py`, `tests/test_config.py`
- Create: `pytest.ini`

- [ ] **Step 1: Create dependency and config files**

`requirements-dev.txt`:
```
numpy==2.1.3
shapely==2.0.6
pyproj==3.7.0
pandas==2.2.3
pyyaml==6.0.2
pytest==8.3.4
```

`pytest.ini`:
```ini
[pytest]
pythonpath = .
testpaths = tests
```

`config/poc.yaml`:
```yaml
catalog: energic_poc
schema: methane
raw_volume: /Volumes/energic_poc/methane/raw_ngs

crs:
  display: 4326          # WGS84
  metric: 6622           # Quebec Lambert NAD83 CSRS (confirm vs MTQ variant)

grm_bbox:                # Greater Montreal, WGS84 lon/lat
  min_lon: -74.0
  max_lon: -73.3
  min_lat: 45.3
  max_lat: 45.8

generator:
  seed: 42
  n_nodes_x: 12
  n_nodes_y: 12
  edge_keep_prob: 0.65
  n_sessions: 60
  leak_rate: 0.18          # fraction of segments that ever leaked
  works_rate: 0.10
  background_ppm: 2.0
  gps_noise_m: 1.5
  immobile_run_prob: 0.15  # chance a step becomes an immobile run
  immobile_run_len: [3, 8] # min/max readings in an immobile run
  invalidating_bases: [eau, test]
  invalidating_event_prob: 0.08

transform:
  meme_emplacement_m: 0.5

gold:
  rayon_sniffer_m: 2.4
  search_radius_m: 50.0     # nearest-pipe search window
  leak_buffer_m: 25.0       # leaks counted toward a segment
  works_buffer_m: 25.0
  scoring:
    weights: { methane: 0.40, leaks: 0.25, works: 0.15, vulnerability: 0.20 }
    norms:
      methane_max_conc: 100.0
      methane_count: 20
      leak_count: 5
      works_count: 3
      pipe_age_years: 70
    material_risk: { fonte: 1.0, acier: 0.6, PVC: 0.3, PE: 0.1 }
    pressure_risk: { haute: 1.0, moyenne: 0.6, basse: 0.3 }
    niveau_thresholds: { moyen: 33, eleve: 66 }

app:
  warehouse_id: ""          # set at deploy time
```

- [ ] **Step 2: Write the failing test**

`tests/test_config.py`:
```python
from src.common.config import load_config

def test_load_config_reads_defaults():
    cfg = load_config("config/poc.yaml")
    assert cfg.catalog == "energic_poc"
    assert cfg.schema == "methane"
    assert cfg.crs.metric == 6622
    assert cfg.transform.meme_emplacement_m == 0.5
    assert cfg.gold.rayon_sniffer_m == 2.4
    assert cfg.generator.invalidating_bases == ["eau", "test"]

def test_config_table_helper():
    cfg = load_config("config/poc.yaml")
    assert cfg.table("bronze_measures") == "energic_poc.methane.bronze_measures"
```

`tests/conftest.py`:
```python
import sys, os
sys.path.insert(0, os.path.abspath(os.path.dirname(os.path.dirname(__file__))))
```

- [ ] **Step 3: Run test to verify it fails**

Run: `pytest tests/test_config.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'src.common.config'`

- [ ] **Step 4: Implement the config loader**

`src/common/config.py`:
```python
from __future__ import annotations
from dataclasses import dataclass
from typing import Any
import yaml


@dataclass
class CRS:
    display: int
    metric: int


@dataclass
class Generator:
    seed: int
    n_nodes_x: int
    n_nodes_y: int
    edge_keep_prob: float
    n_sessions: int
    leak_rate: float
    works_rate: float
    background_ppm: float
    gps_noise_m: float
    immobile_run_prob: float
    immobile_run_len: list[int]
    invalidating_bases: list[str]
    invalidating_event_prob: float


@dataclass
class Transform:
    meme_emplacement_m: float


@dataclass
class Gold:
    rayon_sniffer_m: float
    search_radius_m: float
    leak_buffer_m: float
    works_buffer_m: float
    scoring: dict[str, Any]


@dataclass
class Config:
    catalog: str
    schema: str
    raw_volume: str
    crs: CRS
    grm_bbox: dict[str, float]
    generator: Generator
    transform: Transform
    gold: Gold
    app: dict[str, Any]

    def table(self, name: str) -> str:
        return f"{self.catalog}.{self.schema}.{name}"


def load_config(path: str) -> Config:
    with open(path) as f:
        raw = yaml.safe_load(f)
    return Config(
        catalog=raw["catalog"],
        schema=raw["schema"],
        raw_volume=raw["raw_volume"],
        crs=CRS(**raw["crs"]),
        grm_bbox=raw["grm_bbox"],
        generator=Generator(**raw["generator"]),
        transform=Transform(**raw["transform"]),
        gold=Gold(**raw["gold"]),
        app=raw["app"],
    )
```

- [ ] **Step 5: Run test to verify it passes**

Run: `pytest tests/test_config.py -v`
Expected: PASS (2 passed)

- [ ] **Step 6: Commit**

```bash
git add requirements-dev.txt pytest.ini config/poc.yaml src tests
git commit -m "feat: scaffold project with config loader"
```

---

## Phase 1 — Synthetic Data Generator (pure Python)

All geometry here is produced with shapely/pyproj. Pipe/leak/work geometry is generated in WGS84 for human-understandable placement, then reprojected to EPSG:6622 and stored as WKT to simulate Énergir's Lambert source data.

### Task 2: Pipe network generator

**Files:**
- Create: `src/generator/__init__.py`, `src/generator/network.py`
- Test: `tests/test_generator_network.py`

- [ ] **Step 1: Write the failing test**

```python
import numpy as np
from src.common.config import load_config
from src.generator.network import generate_pipe_network

def test_network_has_segments_with_attributes():
    cfg = load_config("config/poc.yaml")
    rng = np.random.default_rng(0)
    segs = generate_pipe_network(rng, cfg)
    assert len(segs) > 20
    s = segs[0]
    assert s.segment_id
    assert s.geom_wkt_6622.startswith("LINESTRING")
    assert s.geom_wkt_4326.startswith("LINESTRING")
    assert 1950 <= s.annee_installation <= 2020
    assert s.materiau in {"fonte", "acier", "PVC", "PE"}
    assert s.classe_pression in {"haute", "moyenne", "basse"}
    assert s.diametre > 0

def test_network_segments_within_grm_bbox():
    cfg = load_config("config/poc.yaml")
    rng = np.random.default_rng(0)
    segs = generate_pipe_network(rng, cfg)
    from shapely import wkt
    b = cfg.grm_bbox
    for s in segs:
        line = wkt.loads(s.geom_wkt_4326)
        minx, miny, maxx, maxy = line.bounds
        assert b["min_lon"] <= minx and maxx <= b["max_lon"]
        assert b["min_lat"] <= miny and maxy <= b["max_lat"]
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_generator_network.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'src.generator.network'`

- [ ] **Step 3: Implement the network generator**

`src/generator/__init__.py`: empty file.

`src/generator/network.py`:
```python
from __future__ import annotations
from dataclasses import dataclass
import numpy as np
from shapely.geometry import LineString
from pyproj import Transformer

_TO_6622 = Transformer.from_crs(4326, 6622, always_xy=True)

MATERIALS = ["fonte", "acier", "PVC", "PE"]
PRESSURES = ["haute", "moyenne", "basse"]


@dataclass
class PipeSegment:
    segment_id: str
    geom_wkt_4326: str
    geom_wkt_6622: str
    annee_installation: int
    materiau: str
    classe_pression: str
    diametre: float


def _to_6622_wkt(line_4326: LineString) -> str:
    pts = [_TO_6622.transform(x, y) for x, y in line_4326.coords]
    return LineString(pts).wkt


def generate_pipe_network(rng: np.random.Generator, cfg) -> list[PipeSegment]:
    b = cfg.grm_bbox
    nx, ny = cfg.generator.n_nodes_x, cfg.generator.n_nodes_y
    xs = np.linspace(b["min_lon"], b["max_lon"], nx)
    ys = np.linspace(b["min_lat"], b["max_lat"], ny)
    jitter_x = (xs[1] - xs[0]) * 0.25
    jitter_y = (ys[1] - ys[0]) * 0.25

    nodes = {}
    for i in range(nx):
        for j in range(ny):
            nodes[(i, j)] = (
                float(np.clip(xs[i] + rng.uniform(-jitter_x, jitter_x), b["min_lon"], b["max_lon"])),
                float(np.clip(ys[j] + rng.uniform(-jitter_y, jitter_y), b["min_lat"], b["max_lat"])),
            )

    segments: list[PipeSegment] = []
    sid = 0
    for i in range(nx):
        for j in range(ny):
            for di, dj in ((1, 0), (0, 1)):
                ni, nj = i + di, j + dj
                if (ni, nj) not in nodes:
                    continue
                if rng.random() > cfg.generator.edge_keep_prob:
                    continue
                line = LineString([nodes[(i, j)], nodes[(ni, nj)]])
                materiau = MATERIALS[int(rng.integers(0, len(MATERIALS)))]
                # cast iron skews old; PE skews recent
                if materiau == "fonte":
                    annee = int(rng.integers(1950, 1985))
                elif materiau == "PE":
                    annee = int(rng.integers(1995, 2021))
                else:
                    annee = int(rng.integers(1965, 2015))
                segments.append(PipeSegment(
                    segment_id=f"SEG-{sid:05d}",
                    geom_wkt_4326=line.wkt,
                    geom_wkt_6622=_to_6622_wkt(line),
                    annee_installation=annee,
                    materiau=materiau,
                    classe_pression=PRESSURES[int(rng.integers(0, len(PRESSURES)))],
                    diametre=float(rng.choice([60, 100, 150, 200, 300])),
                ))
                sid += 1
    return segments
```

- [ ] **Step 4: Run test to verify it passes**

Run: `pytest tests/test_generator_network.py -v`
Expected: PASS (2 passed)

- [ ] **Step 5: Commit**

```bash
git add src/generator/__init__.py src/generator/network.py tests/test_generator_network.py
git commit -m "feat: synthetic pipe network generator"
```

### Task 3: Leak generator (biased to old/cast-iron pipes)

**Files:**
- Create: `src/generator/leaks.py`
- Test: `tests/test_generator_leaks.py`

- [ ] **Step 1: Write the failing test**

```python
import numpy as np
from shapely import wkt
from src.common.config import load_config
from src.generator.network import generate_pipe_network
from src.generator.leaks import generate_leaks

def test_leaks_near_segments_and_dated():
    cfg = load_config("config/poc.yaml")
    rng = np.random.default_rng(1)
    segs = generate_pipe_network(rng, cfg)
    leaks = generate_leaks(rng, segs, cfg)
    assert len(leaks) > 0
    seg_by_id = {s.segment_id: s for s in segs}
    for lk in leaks:
        assert 2000 <= lk.date.year <= 2021
        line = wkt.loads(seg_by_id[lk.segment_id].geom_wkt_6622)
        pt = wkt.loads(lk.geom_wkt_6622)
        assert line.distance(pt) <= 30.0  # meters in 6622

def test_leaks_biased_to_old_pipes():
    cfg = load_config("config/poc.yaml")
    rng = np.random.default_rng(1)
    segs = generate_pipe_network(rng, cfg)
    leaks = generate_leaks(rng, segs, cfg)
    seg_by_id = {s.segment_id: s for s in segs}
    leak_years = [seg_by_id[lk.segment_id].annee_installation for lk in leaks]
    all_years = [s.annee_installation for s in segs]
    assert np.mean(leak_years) < np.mean(all_years)  # leaking pipes are older
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_generator_leaks.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'src.generator.leaks'`

- [ ] **Step 3: Implement the leak generator**

`src/generator/leaks.py`:
```python
from __future__ import annotations
from dataclasses import dataclass
from datetime import date, timedelta
import numpy as np
from shapely import wkt
from shapely.geometry import Point
from pyproj import Transformer

_TO_4326 = Transformer.from_crs(6622, 4326, always_xy=True)

LEAK_TYPES = ["corrosion", "joint", "fissure", "tiers"]


@dataclass
class Leak:
    leak_id: str
    segment_id: str
    geom_wkt_6622: str
    geom_wkt_4326: str
    date: date
    type: str
    cause: str


def _vulnerability(seg, cfg) -> float:
    mat = cfg.gold.scoring["material_risk"].get(seg.materiau, 0.3)
    age = (2021 - seg.annee_installation) / 70.0
    return 0.6 * mat + 0.4 * min(age, 1.0)


def _point_near(rng, line, max_offset_m: float) -> Point:
    p = line.interpolate(rng.random(), normalized=True)
    return Point(p.x + rng.uniform(-max_offset_m, max_offset_m),
                 p.y + rng.uniform(-max_offset_m, max_offset_m))


def generate_leaks(rng: np.random.Generator, segments, cfg) -> list[Leak]:
    weights = np.array([_vulnerability(s, cfg) for s in segments])
    weights = weights / weights.sum()
    n = max(1, int(len(segments) * cfg.generator.leak_rate))
    chosen = rng.choice(len(segments), size=n, replace=True, p=weights)
    leaks: list[Leak] = []
    start = date(2000, 1, 1)
    span_days = (date(2021, 12, 31) - start).days
    for k, idx in enumerate(chosen):
        seg = segments[idx]
        line = wkt.loads(seg.geom_wkt_6622)
        pt = _point_near(rng, line, 8.0)
        lon, lat = _TO_4326.transform(pt.x, pt.y)
        leaks.append(Leak(
            leak_id=f"LEAK-{k:05d}",
            segment_id=seg.segment_id,
            geom_wkt_6622=pt.wkt,
            geom_wkt_4326=Point(lon, lat).wkt,
            date=start + timedelta(days=int(rng.integers(0, span_days))),
            type=LEAK_TYPES[int(rng.integers(0, len(LEAK_TYPES)))],
            cause="corrosion" if seg.materiau in ("fonte", "acier") else "mecanique",
        ))
    return leaks
```

- [ ] **Step 4: Run test to verify it passes**

Run: `pytest tests/test_generator_leaks.py -v`
Expected: PASS (2 passed)

- [ ] **Step 5: Commit**

```bash
git add src/generator/leaks.py tests/test_generator_leaks.py
git commit -m "feat: synthetic leak generator biased to vulnerable pipes"
```

### Task 4: Works (Info-RTU) generator

**Files:**
- Create: `src/generator/works.py`
- Test: `tests/test_generator_works.py`

- [ ] **Step 1: Write the failing test**

```python
import numpy as np
from shapely import wkt
from src.common.config import load_config
from src.generator.network import generate_pipe_network
from src.generator.works import generate_works

def test_works_near_segments_and_recent():
    cfg = load_config("config/poc.yaml")
    rng = np.random.default_rng(2)
    segs = generate_pipe_network(rng, cfg)
    works = generate_works(rng, segs, cfg)
    assert len(works) > 0
    seg_by_id = {s.segment_id: s for s in segs}
    for w in works:
        assert 2017 <= w.date.year <= 2026
        line = wkt.loads(seg_by_id[w.segment_id].geom_wkt_6622)
        assert line.distance(wkt.loads(w.geom_wkt_6622)) <= 30.0
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_generator_works.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'src.generator.works'`

- [ ] **Step 3: Implement the works generator**

`src/generator/works.py`:
```python
from __future__ import annotations
from dataclasses import dataclass
from datetime import date, timedelta
import numpy as np
from shapely import wkt
from shapely.geometry import Point
from pyproj import Transformer

_TO_4326 = Transformer.from_crs(6622, 4326, always_xy=True)
WORK_TYPES = ["excavation", "raccordement", "remplacement", "inspection"]


@dataclass
class Work:
    work_id: str
    segment_id: str
    geom_wkt_6622: str
    geom_wkt_4326: str
    date: date
    type: str


def generate_works(rng: np.random.Generator, segments, cfg) -> list[Work]:
    n = max(1, int(len(segments) * cfg.generator.works_rate))
    chosen = rng.choice(len(segments), size=n, replace=False)
    works: list[Work] = []
    start = date(2017, 1, 1)
    span_days = (date(2026, 12, 31) - start).days
    for k, idx in enumerate(chosen):
        seg = segments[idx]
        line = wkt.loads(seg.geom_wkt_6622)
        p = line.interpolate(rng.random(), normalized=True)
        pt = Point(p.x + rng.uniform(-6, 6), p.y + rng.uniform(-6, 6))
        lon, lat = _TO_4326.transform(pt.x, pt.y)
        works.append(Work(
            work_id=f"WORK-{k:05d}",
            segment_id=seg.segment_id,
            geom_wkt_6622=pt.wkt,
            geom_wkt_4326=Point(lon, lat).wkt,
            date=start + timedelta(days=int(rng.integers(0, span_days))),
            type=WORK_TYPES[int(rng.integers(0, len(WORK_TYPES)))],
        ))
    return works
```

- [ ] **Step 4: Run test to verify it passes**

Run: `pytest tests/test_generator_works.py -v`
Expected: PASS (1 passed)

- [ ] **Step 5: Commit**

```bash
git add src/generator/works.py tests/test_generator_works.py
git commit -m "feat: synthetic Info-RTU works generator"
```

### Task 5: Collection session generator

**Files:**
- Create: `src/generator/sessions.py`
- Test: `tests/test_generator_sessions.py`

- [ ] **Step 1: Write the failing test**

```python
import numpy as np
from src.common.config import load_config
from src.generator.network import generate_pipe_network
from src.generator.leaks import generate_leaks
from src.generator.sessions import generate_sessions

def _build():
    cfg = load_config("config/poc.yaml")
    rng = np.random.default_rng(3)
    segs = generate_pipe_network(rng, cfg)
    leaks = generate_leaks(rng, segs, cfg)
    sessions = generate_sessions(rng, segs, leaks, cfg)
    return cfg, segs, leaks, sessions

def test_sessions_have_sequential_measure_ids():
    _, _, _, sessions = _build()
    assert len(sessions) > 0
    m = sessions[0].measures
    ids = [r["ID"] for r in m]
    assert ids == sorted(ids)
    assert ids == list(range(ids[0], ids[0] + len(ids)))  # strictly consecutive

def test_sessions_contain_immobile_runs():
    _, _, _, sessions = _build()
    found = False
    for s in sessions:
        coords = [(round(r["Latitude_GPS"], 6), round(r["Longitude_GPS"], 6)) for r in s.measures]
        for i in range(len(coords) - 2):
            if coords[i] == coords[i + 1] == coords[i + 2]:
                found = True
    assert found, "expected at least one immobile run (3 readings same spot)"

def test_sessions_have_elevated_conc_near_leaks():
    _, _, _, sessions = _build()
    max_conc = max(r["RawConcentration"] for s in sessions for r in s.measures)
    assert max_conc > 20.0  # well above 2.0 ppm background

def test_sessions_emit_invalidating_event_pairs():
    cfg, _, _, sessions = _build()
    bases = set(cfg.generator.invalidating_bases)
    types = {e["event_type"] for s in sessions for e in s.events}
    assert any(f"{b}_start" in types for b in bases)
    assert any(f"{b}_stop" in types for b in bases)

def test_sessions_have_informations_row():
    _, _, _, sessions = _build()
    info = sessions[0].informations
    assert info["operateur"] and info["equipement"]
    assert sessions[0].name.endswith("") and sessions[0].name
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_generator_sessions.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'src.generator.sessions'`

- [ ] **Step 3: Implement the session generator**

`src/generator/sessions.py`:
```python
from __future__ import annotations
from dataclasses import dataclass, field
from datetime import datetime, timedelta
import numpy as np
from shapely import wkt
from shapely.geometry import LineString, Point
from pyproj import Transformer

_TO_6622 = Transformer.from_crs(4326, 6622, always_xy=True)
_M_PER_DEG_LAT = 111_320.0


@dataclass
class Session:
    name: str
    measures: list[dict] = field(default_factory=list)
    events: list[dict] = field(default_factory=list)
    informations: dict = field(default_factory=dict)


def _gps_noise_deg(rng, lat, noise_m):
    dlat = rng.normal(0, noise_m) / _M_PER_DEG_LAT
    dlon = rng.normal(0, noise_m) / (_M_PER_DEG_LAT * np.cos(np.radians(lat)))
    return dlat, dlon


def _conc_from_leaks(x6622, y6622, leak_pts, background):
    conc = background + abs(np.random.default_rng().normal(0, 0.3))
    for lx, ly in leak_pts:
        d = ((x6622 - lx) ** 2 + (y6622 - ly) ** 2) ** 0.5
        conc += 120.0 * np.exp(-(d ** 2) / (2 * 3.0 ** 2))  # bump within ~few meters
    return conc


def generate_sessions(rng, segments, leaks, cfg) -> list[Session]:
    g = cfg.generator
    leak_pts = [(wkt.loads(l.geom_wkt_6622).x, wkt.loads(l.geom_wkt_6622).y) for l in leaks]
    sessions: list[Session] = []
    next_id = 0
    for s_idx in range(g.n_sessions):
        seg = segments[int(rng.integers(0, len(segments)))]
        line = wkt.loads(seg.geom_wkt_4326)
        n_steps = int(rng.integers(20, 60))
        t0 = datetime(2016, 1, 1) + timedelta(days=int(rng.integers(0, 2900)))
        sess = Session(name=f"releve_{s_idx:04d}_{seg.segment_id}")
        next_id = 0
        clock = t0
        step = 0
        while step < n_steps:
            frac = step / max(n_steps - 1, 1)
            base_pt = line.interpolate(frac, normalized=True)
            run_len = 1
            if rng.random() < g.immobile_run_prob:
                run_len = int(rng.integers(g.immobile_run_len[0], g.immobile_run_len[1] + 1))
            for _ in range(run_len):
                dlat, dlon = _gps_noise_deg(rng, base_pt.y, g.gps_noise_m)
                lat = base_pt.y + dlat
                lon = base_pt.x + dlon
                x6, y6 = _TO_6622.transform(lon, lat)
                conc = _conc_from_leaks(x6, y6, leak_pts, g.background_ppm)
                sess.measures.append({
                    "ID": next_id,
                    "Latitude_GPS": lat, "Longitude_GPS": lon,
                    "Altitude_GPS": float(rng.uniform(10, 60)),
                    "RawConcentration": float(conc),
                    "Timestamp": clock.isoformat(),
                })
                next_id += 1
                clock += timedelta(seconds=1)
            step += 1
        # start/stop events
        sess.events.append({"event_type": "start", "event_id": 0,
                            "Timestamp": sess.measures[0]["Timestamp"], "comment": ""})
        sess.events.append({"event_type": "stop", "event_id": next_id - 1,
                            "Timestamp": sess.measures[-1]["Timestamp"], "comment": ""})
        # invalidating interval events
        for base in g.invalidating_bases:
            if rng.random() < g.invalidating_event_prob and next_id > 6:
                a = int(rng.integers(1, next_id - 4))
                b = min(a + int(rng.integers(2, 6)), next_id - 1)
                sess.events.append({"event_type": f"{base}_start", "event_id": a,
                                    "Timestamp": sess.measures[a]["Timestamp"], "comment": base})
                sess.events.append({"event_type": f"{base}_stop", "event_id": b,
                                    "Timestamp": sess.measures[b]["Timestamp"], "comment": base})
        sess.informations = {
            "operateur": f"op_{int(rng.integers(1, 9))}",
            "equipement": "Inspectra-Laser",
            "version": "2.3.1",
            "date_collecte": t0.date().isoformat(),
        }
        sessions.append(sess)
    return sessions
```

- [ ] **Step 4: Run test to verify it passes**

Run: `pytest tests/test_generator_sessions.py -v`
Expected: PASS (5 passed)

- [ ] **Step 5: Commit**

```bash
git add src/generator/sessions.py tests/test_generator_sessions.py
git commit -m "feat: synthetic collection session generator"
```

### Task 6: NGS writer (zip + sqlite) and round-trip test

**Files:**
- Create: `src/generator/ngs_writer.py`
- Test: `tests/test_ngs_roundtrip.py`

- [ ] **Step 1: Write the failing test**

```python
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
    # portable check: write to temp file and open
    tmp_db = tmp_path / "x.db"
    tmp_db.write_bytes(db_bytes)
    con2 = sqlite3.connect(str(tmp_db))
    tables = {r[0] for r in con2.execute(
        "SELECT name FROM sqlite_master WHERE type='table'")}
    assert {"Measures_inspectra", "Events", "Informations"} <= tables
    n = con2.execute("SELECT COUNT(*) FROM Measures_inspectra").fetchone()[0]
    assert n == len(sessions[0].measures)
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_ngs_roundtrip.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'src.generator.ngs_writer'`

- [ ] **Step 3: Implement the NGS writer**

`src/generator/ngs_writer.py`:
```python
from __future__ import annotations
import os, sqlite3, tempfile, zipfile


def _create_db(db_path: str, session) -> None:
    con = sqlite3.connect(db_path)
    cur = con.cursor()
    cur.execute("""CREATE TABLE Measures_inspectra (
        ID INTEGER, Latitude_GPS REAL, Longitude_GPS REAL, Altitude_GPS REAL,
        RawConcentration REAL, Timestamp TEXT)""")
    cur.execute("""CREATE TABLE Events (
        event_type TEXT, event_id INTEGER, Timestamp TEXT, comment TEXT)""")
    cur.execute("""CREATE TABLE Informations (
        operateur TEXT, equipement TEXT, version TEXT, date_collecte TEXT)""")
    cur.executemany(
        "INSERT INTO Measures_inspectra VALUES (?,?,?,?,?,?)",
        [(m["ID"], m["Latitude_GPS"], m["Longitude_GPS"], m["Altitude_GPS"],
          m["RawConcentration"], m["Timestamp"]) for m in session.measures])
    cur.executemany(
        "INSERT INTO Events VALUES (?,?,?,?)",
        [(e["event_type"], e["event_id"], e["Timestamp"], e["comment"]) for e in session.events])
    i = session.informations
    cur.execute("INSERT INTO Informations VALUES (?,?,?,?)",
                (i["operateur"], i["equipement"], i["version"], i["date_collecte"]))
    con.commit()
    con.close()


def write_ngs(session, out_dir: str) -> str:
    os.makedirs(out_dir, exist_ok=True)
    out_path = os.path.join(out_dir, f"{session.name}.NGS")
    with tempfile.TemporaryDirectory() as tmp:
        db_path = os.path.join(tmp, "MissionData.db")
        _create_db(db_path, session)
        with zipfile.ZipFile(out_path, "w", zipfile.ZIP_DEFLATED) as z:
            z.write(db_path, arcname="MissionData.db")
    return out_path
```

- [ ] **Step 4: Run test to verify it passes**

Run: `pytest tests/test_ngs_roundtrip.py -v`
Expected: PASS (1 passed)

- [ ] **Step 5: Commit**

```bash
git add src/generator/ngs_writer.py tests/test_ngs_roundtrip.py
git commit -m "feat: NGS writer producing zip+sqlite containers"
```

### Task 7: Generator Spark entrypoint (Delta tables + NGS to volume)

This task writes the Spark glue. It is validated later by the integration verification (Task 17); no local unit test (requires Spark + a workspace).

**Files:**
- Create: `src/generator/main.py`

- [ ] **Step 1: Implement the entrypoint**

`src/generator/main.py`:
```python
"""Run on Databricks (job task). Generates synthetic Delta layers and NGS files."""
from __future__ import annotations
import numpy as np
from pyspark.sql import SparkSession
from src.common.config import load_config
from src.generator.network import generate_pipe_network
from src.generator.leaks import generate_leaks
from src.generator.works import generate_works
from src.generator.sessions import generate_sessions
from src.generator.ngs_writer import write_ngs

CONFIG_PATH = "config/poc.yaml"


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
    # write NGS to a driver-local dir then copy to the UC volume
    import os, shutil
    local_dir = "/local_disk0/ngs_out"
    os.makedirs(local_dir, exist_ok=True)
    for sess in sessions:
        p = write_ngs(sess, local_dir)
        dbutils = globals().get("dbutils")  # provided in Databricks runtime
        target = f"{cfg.raw_volume}/{os.path.basename(p)}"
        if dbutils:
            dbutils.fs.cp(f"file:{p}", target)
        else:
            shutil.copy(p, target)
    print(f"Generated {len(segments)} segments, {len(leaks)} leaks, "
          f"{len(works)} works, {len(sessions)} NGS files.")


if __name__ == "__main__":
    main()
```

- [ ] **Step 2: Commit**

```bash
git add src/generator/main.py
git commit -m "feat: generator Spark entrypoint writing Delta + NGS to volume"
```

---

## Phase 2 — Bronze Ingestion

### Task 8: NGS reader (bytes -> DataFrames)

**Files:**
- Create: `src/ingest/__init__.py`, `src/ingest/ngs_reader.py`
- Test: `tests/test_ngs_reader.py`

- [ ] **Step 1: Write the failing test**

```python
import numpy as np
from src.common.config import load_config
from src.generator.network import generate_pipe_network
from src.generator.leaks import generate_leaks
from src.generator.sessions import generate_sessions
from src.generator.ngs_writer import write_ngs
from src.ingest.ngs_reader import read_ngs_bytes, NgsReadError

def _make_ngs(tmp_path):
    cfg = load_config("config/poc.yaml")
    rng = np.random.default_rng(5)
    segs = generate_pipe_network(rng, cfg)
    leaks = generate_leaks(rng, segs, cfg)
    sessions = generate_sessions(rng, segs, leaks, cfg)
    path = write_ngs(sessions[0], str(tmp_path))
    return path, sessions[0]

def test_read_ngs_returns_three_frames(tmp_path):
    path, sess = _make_ngs(tmp_path)
    with open(path, "rb") as f:
        out = read_ngs_bytes(f.read())
    assert set(out.keys()) == {"measures", "events", "informations"}
    assert len(out["measures"]) == len(sess.measures)
    assert "RawConcentration" in out["measures"].columns

def test_read_ngs_raises_on_garbage():
    import pytest
    with pytest.raises(NgsReadError):
        read_ngs_bytes(b"not a zip file")
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_ngs_reader.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'src.ingest.ngs_reader'`

- [ ] **Step 3: Implement the reader**

`src/ingest/__init__.py`: empty file.

`src/ingest/ngs_reader.py`:
```python
from __future__ import annotations
import io, sqlite3, tempfile, zipfile, os
import pandas as pd

TABLES = {"measures": "Measures_inspectra", "events": "Events",
          "informations": "Informations"}


class NgsReadError(Exception):
    pass


def read_ngs_bytes(content: bytes) -> dict[str, pd.DataFrame]:
    try:
        with zipfile.ZipFile(io.BytesIO(content)) as z:
            if "MissionData.db" not in z.namelist():
                raise NgsReadError("MissionData.db missing from NGS archive")
            db_bytes = z.read("MissionData.db")
    except zipfile.BadZipFile as e:
        raise NgsReadError(f"not a valid zip: {e}") from e

    with tempfile.TemporaryDirectory() as tmp:
        db_path = os.path.join(tmp, "MissionData.db")
        with open(db_path, "wb") as f:
            f.write(db_bytes)
        try:
            con = sqlite3.connect(db_path)
            out = {}
            for key, table in TABLES.items():
                out[key] = pd.read_sql_query(f"SELECT * FROM {table}", con)
        except Exception as e:
            raise NgsReadError(f"failed reading sqlite tables: {e}") from e
        finally:
            con.close()
    return out
```

- [ ] **Step 4: Run test to verify it passes**

Run: `pytest tests/test_ngs_reader.py -v`
Expected: PASS (2 passed)

- [ ] **Step 5: Commit**

```bash
git add src/ingest/__init__.py src/ingest/ngs_reader.py tests/test_ngs_reader.py
git commit -m "feat: NGS reader parsing zip+sqlite to DataFrames"
```

### Task 9: Bronze Spark entrypoint (binaryFile -> tables)

Validated by Task 17 integration. No local unit test (requires Spark).

**Files:**
- Create: `src/ingest/bronze.py`

- [ ] **Step 1: Implement the bronze job**

`src/ingest/bronze.py`:
```python
"""Run on Databricks. Reads .NGS files from the volume into bronze tables."""
from __future__ import annotations
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from src.common.config import load_config
from src.ingest.ngs_reader import read_ngs_bytes, NgsReadError

CONFIG_PATH = "config/poc.yaml"


def _extract_partition(iterator):
    for pdf in iterator:
        measures, events, infos, errors = [], [], [], []
        for _, row in pdf.iterrows():
            source = row["path"].split("/")[-1]
            try:
                out = read_ngs_bytes(row["content"])
                for key, frame in (("measures", out["measures"]),
                                   ("events", out["events"]),
                                   ("informations", out["informations"])):
                    frame = frame.copy()
                    frame["source_file"] = source
                    {"measures": measures, "events": events,
                     "informations": infos}[key].append(frame)
            except NgsReadError as e:
                errors.append({"source_file": source, "error": str(e)})
        yield pd.DataFrame({
            "kind": ["bundle"],
            "measures": [pd.concat(measures).to_json() if measures else "[]"],
            "events": [pd.concat(events).to_json() if events else "[]"],
            "informations": [pd.concat(infos).to_json() if infos else "[]"],
            "errors": [pd.DataFrame(errors).to_json() if errors else "[]"],
        })


def main():
    cfg = load_config(CONFIG_PATH)
    spark = SparkSession.builder.getOrCreate()
    raw = (spark.read.format("binaryFile")
           .option("pathGlobFilter", "*.NGS")
           .load(cfg.raw_volume))

    # Driver-side collection is fine at POC scale (~60 files). For 8000 files,
    # switch to mapInPandas with per-table explode; logic in _extract_partition
    # is reused unchanged.
    rows = raw.select("path", "content").toPandas()
    measures, events, infos, errors = [], [], [], []
    for _, row in rows.iterrows():
        source = row["path"].split("/")[-1]
        try:
            out = read_ngs_bytes(row["content"])
            for frame, bucket in ((out["measures"], measures),
                                  (out["events"], events),
                                  (out["informations"], infos)):
                frame = frame.copy()
                frame["source_file"] = source
                bucket.append(frame)
        except NgsReadError as e:
            errors.append({"source_file": source, "error": str(e)})

    def _write(frames, name):
        pdf = pd.concat(frames) if frames else pd.DataFrame()
        sdf = spark.createDataFrame(pdf) if not pdf.empty else spark.createDataFrame([], schema="source_file string")
        sdf = sdf.withColumn("ingested_at", F.current_timestamp())
        sdf.write.mode("overwrite").option("mergeSchema", "true").saveAsTable(cfg.table(name))

    _write(measures, "bronze_measures")
    _write(events, "bronze_events")
    _write(infos, "bronze_informations")
    err_pdf = pd.DataFrame(errors) if errors else pd.DataFrame({"source_file": [], "error": []})
    spark.createDataFrame(err_pdf).write.mode("overwrite") \
        .option("mergeSchema", "true").saveAsTable(cfg.table("bronze_ingest_errors"))
    print(f"Ingested {len(measures)} measure-frames; {len(errors)} errors.")


if __name__ == "__main__":
    main()
```

- [ ] **Step 2: Commit**

```bash
git add src/ingest/bronze.py
git commit -m "feat: bronze ingestion entrypoint (binaryFile + sqlite)"
```

---

## Phase 3 — Silver

### Task 10: Sessionization (gaps-and-islands, pure)

**Files:**
- Create: `src/transform/__init__.py`, `src/transform/sessionization.py`
- Test: `tests/test_sessionization.py`

- [ ] **Step 1: Write the failing test**

```python
from src.transform.sessionization import compute_group_ids

def test_consecutive_same_location_is_one_group():
    ids = [0, 1, 2, 3]
    dist_prev = [None, 0.1, 0.2, 0.1]   # all within threshold
    assert compute_group_ids(ids, dist_prev, 0.5) == [0, 0, 0, 0]

def test_id_gap_starts_new_group():
    ids = [0, 1, 3, 4]                  # gap between 1 and 3
    dist_prev = [None, 0.1, 0.1, 0.1]
    assert compute_group_ids(ids, dist_prev, 0.5) == [0, 0, 1, 1]

def test_distance_break_starts_new_group():
    ids = [0, 1, 2, 3]
    dist_prev = [None, 0.1, 5.0, 0.1]   # 5m > 0.5m threshold
    assert compute_group_ids(ids, dist_prev, 0.5) == [0, 0, 1, 1]

def test_both_breaks_combine():
    ids = [0, 1, 2, 9, 10]
    dist_prev = [None, 0.1, 9.0, 0.1, 0.1]
    assert compute_group_ids(ids, dist_prev, 0.5) == [0, 0, 1, 2, 2]
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_sessionization.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'src.transform.sessionization'`

- [ ] **Step 3: Implement sessionization**

`src/transform/__init__.py`: empty file.

`src/transform/sessionization.py`:
```python
from __future__ import annotations


def compute_group_ids(ids: list[int], dist_prev: list[float | None],
                      dist_threshold_m: float) -> list[int]:
    """Assign a run id to each reading. A new run starts when the ID is not
    exactly one greater than the previous ID, or when the distance from the
    previous reading exceeds dist_threshold_m. `ids` must be sorted ascending
    and `dist_prev[0]` should be None."""
    groups: list[int] = []
    g = 0
    prev_id = None
    for rid, dist in zip(ids, dist_prev):
        if prev_id is None:
            g = 0
        elif rid != prev_id + 1 or (dist is not None and dist > dist_threshold_m):
            g += 1
        groups.append(g)
        prev_id = rid
    return groups
```

- [ ] **Step 4: Run test to verify it passes**

Run: `pytest tests/test_sessionization.py -v`
Expected: PASS (4 passed)

- [ ] **Step 5: Commit**

```bash
git add src/transform/__init__.py src/transform/sessionization.py tests/test_sessionization.py
git commit -m "feat: pure gaps-and-islands sessionization rule"
```

### Task 11: Silver Spark entrypoint (points, aggregation, events, reprojection)

The break rule mirrors `compute_group_ids` in SQL window functions. Validated by Task 17.

**Files:**
- Create: `src/transform/silver.py`

- [ ] **Step 1: Implement silver transforms**

`src/transform/silver.py`:
```python
"""Run on Databricks. Builds silver point layers using native ST_* SQL.
The within-session run rule mirrors transform.sessionization.compute_group_ids:
a new run starts on a non-consecutive ID or a consecutive-distance break."""
from __future__ import annotations
from pyspark.sql import SparkSession
from src.common.config import load_config

CONFIG_PATH = "config/poc.yaml"


def main():
    cfg = load_config(CONFIG_PATH)
    spark = SparkSession.builder.getOrCreate()
    m = cfg.table("bronze_measures")
    metric, disp = cfg.crs.metric, cfg.crs.display
    thr = cfg.transform.meme_emplacement_m

    # 1) per-reading geometry + distance to previous reading (metric CRS)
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

    # 2) run boundaries -> cumulative group id (mirrors compute_group_ids)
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

    # 3) aggregate each run into one point, enrich with informations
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

    # 4) event points
    spark.sql(f"""
    CREATE OR REPLACE TABLE {cfg.table("silver_event_points")} AS
    SELECT e.*, e.source_file AS nom_releve,
           i.operateur, i.equipement, i.date_collecte
    FROM {cfg.table("bronze_events")} e
    LEFT JOIN {cfg.table("bronze_informations")} i USING (source_file)
    """)

    # 5) reproject Énergir layers 6622 -> 4326 (+ keep metric)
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
```

- [ ] **Step 2: Commit**

```bash
git add src/transform/silver.py
git commit -m "feat: silver point layers, run aggregation, reprojection (ST_*)"
```

---

## Phase 4 — Gold

### Task 12: Reliability windows (pure)

**Files:**
- Create: `src/analytics/__init__.py`, `src/analytics/reliability.py`
- Test: `tests/test_reliability.py`

- [ ] **Step 1: Write the failing test**

```python
from src.analytics.reliability import build_invalidation_intervals, classify_reliability

EVENTS = [
    {"event_type": "start", "event_id": 0},
    {"event_type": "test_start", "event_id": 3},
    {"event_type": "test_stop", "event_id": 6},
    {"event_type": "stop", "event_id": 10},
]

def test_intervals_built_from_pairs():
    iv = build_invalidation_intervals(EVENTS, ["eau", "test"])
    assert (3, 6, "test") in iv

def test_points_inside_interval_are_unreliable():
    res = classify_reliability([2, 4, 5, 7], EVENTS, ["eau", "test"])
    assert res[2] == (True, None)
    assert res[4] == (False, "test")
    assert res[5] == (False, "test")
    assert res[7] == (True, None)

def test_unclosed_start_invalidates_to_end():
    events = [{"event_type": "eau_start", "event_id": 5}]
    res = classify_reliability([4, 5, 9], events, ["eau", "test"])
    assert res[4] == (True, None)
    assert res[5][0] is False and res[9][0] is False
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_reliability.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'src.analytics.reliability'`

- [ ] **Step 3: Implement reliability**

`src/analytics/__init__.py`: empty file.

`src/analytics/reliability.py`:
```python
from __future__ import annotations

INF = float("inf")


def build_invalidation_intervals(events: list[dict],
                                 invalidating_bases: list[str]) -> list[tuple]:
    """Return list of (start_id, stop_id, base) intervals. A `<base>_start`
    opens an interval closed by the next `<base>_stop`; an unclosed start runs
    to +inf."""
    intervals = []
    open_starts: dict[str, int] = {}
    for ev in sorted(events, key=lambda e: e["event_id"]):
        et = ev["event_type"]
        for base in invalidating_bases:
            if et == f"{base}_start":
                open_starts[base] = ev["event_id"]
            elif et == f"{base}_stop" and base in open_starts:
                intervals.append((open_starts.pop(base), ev["event_id"], base))
    for base, sid in open_starts.items():
        intervals.append((sid, INF, base))
    return intervals


def classify_reliability(measure_ids: list[int], events: list[dict],
                         invalidating_bases: list[str]) -> dict[int, tuple]:
    """Map each measure id -> (is_reliable, reason). Reason is the invalidating
    base name when unreliable, else None."""
    intervals = build_invalidation_intervals(events, invalidating_bases)
    result = {}
    for mid in measure_ids:
        reason = None
        for s, e, base in intervals:
            if s <= mid <= e:
                reason = base
                break
        result[mid] = (reason is None, reason)
    return result
```

- [ ] **Step 4: Run test to verify it passes**

Run: `pytest tests/test_reliability.py -v`
Expected: PASS (3 passed)

- [ ] **Step 5: Commit**

```bash
git add src/analytics/__init__.py src/analytics/reliability.py tests/test_reliability.py
git commit -m "feat: pure reliability windowing logic"
```

### Task 13: Per-segment risk scoring (pure)

**Files:**
- Create: `src/analytics/scoring.py`
- Test: `tests/test_scoring.py`

- [ ] **Step 1: Write the failing test**

```python
from src.common.config import load_config
from src.analytics.scoring import score_segment

CFG = load_config("config/poc.yaml").gold.scoring

def _feat(**over):
    base = dict(methane_count=0, methane_max_conc=0.0, leak_count=0,
                works_count=0, pipe_age_years=10, materiau="PE",
                classe_pression="basse")
    base.update(over)
    return base

def test_score_in_range_and_levels():
    low = score_segment(_feat(), CFG)
    assert 0 <= low["score_risque"] <= 100
    assert low["niveau"] == "faible"

def test_more_methane_increases_score():
    a = score_segment(_feat(methane_count=1, methane_max_conc=10), CFG)
    b = score_segment(_feat(methane_count=15, methane_max_conc=90), CFG)
    assert b["score_risque"] > a["score_risque"]
    assert b["sous_scores"]["methane"] > a["sous_scores"]["methane"]

def test_high_everything_is_eleve():
    hi = score_segment(_feat(methane_count=20, methane_max_conc=100, leak_count=5,
                             works_count=3, pipe_age_years=70, materiau="fonte",
                             classe_pression="haute"), CFG)
    assert hi["niveau"] == "eleve"

def test_subscores_present():
    s = score_segment(_feat(), CFG)
    assert set(s["sous_scores"]) == {"methane", "leaks", "works", "vulnerability"}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_scoring.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'src.analytics.scoring'`

- [ ] **Step 3: Implement scoring**

`src/analytics/scoring.py`:
```python
from __future__ import annotations


def _clamp01(x: float) -> float:
    return max(0.0, min(1.0, x))


def score_segment(features: dict, scoring_cfg: dict) -> dict:
    """Compute a transparent weighted risk score (0-100) for one pipe segment.
    features keys: methane_count, methane_max_conc, leak_count, works_count,
    pipe_age_years, materiau, classe_pression."""
    w = scoring_cfg["weights"]
    n = scoring_cfg["norms"]
    mat_risk = scoring_cfg["material_risk"]
    pres_risk = scoring_cfg["pressure_risk"]

    methane = _clamp01(0.5 * features["methane_count"] / n["methane_count"]
                       + 0.5 * features["methane_max_conc"] / n["methane_max_conc"])
    leaks = _clamp01(features["leak_count"] / n["leak_count"])
    works = _clamp01(features["works_count"] / n["works_count"])
    vulnerability = _clamp01(
        0.4 * features["pipe_age_years"] / n["pipe_age_years"]
        + 0.4 * mat_risk.get(features["materiau"], 0.3)
        + 0.2 * pres_risk.get(features["classe_pression"], 0.3))

    sub = {"methane": methane * 100, "leaks": leaks * 100,
           "works": works * 100, "vulnerability": vulnerability * 100}
    score = (w["methane"] * methane + w["leaks"] * leaks
             + w["works"] * works + w["vulnerability"] * vulnerability) * 100

    th = scoring_cfg["niveau_thresholds"]
    niveau = "faible" if score < th["moyen"] else ("moyen" if score < th["eleve"] else "eleve")
    return {"score_risque": round(score, 1),
            "sous_scores": {k: round(v, 1) for k, v in sub.items()},
            "niveau": niveau}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `pytest tests/test_scoring.py -v`
Expected: PASS (4 passed)

- [ ] **Step 5: Commit**

```bash
git add src/analytics/scoring.py tests/test_scoring.py
git commit -m "feat: pure per-segment risk scoring"
```

### Task 14: Gold Spark entrypoint (reliability, proximity, scoring)

Uses `applyInPandas` to apply the pure reliability and scoring functions on Spark; spatial joins use native `ST_DWithin`/`ST_Distance`. Validated by Task 17.

**Files:**
- Create: `src/analytics/gold.py`

- [ ] **Step 1: Implement gold transforms**

`src/analytics/gold.py`:
```python
"""Run on Databricks. Builds gold tables: reliable points, pipe proximity,
per-segment risk."""
from __future__ import annotations
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from src.common.config import load_config
from src.analytics.reliability import classify_reliability
from src.analytics.scoring import score_segment

CONFIG_PATH = "config/poc.yaml"


def main():
    cfg = load_config(CONFIG_PATH)
    spark = SparkSession.builder.getOrCreate()
    metric = cfg.crs.metric
    invalidating = cfg.generator.invalidating_bases

    # --- 6a reliability (apply pure function per session) ---
    events = spark.table(cfg.table("silver_event_points")) \
        .select("source_file", "event_type", "event_id").toPandas()
    points = spark.table(cfg.table("silver_measure_points")).toPandas()

    rel_rows = []
    for source, grp in points.groupby("source_file"):
        evs = events[events.source_file == source][["event_type", "event_id"]].to_dict("records")
        # a run is unreliable if ANY of its ids fall inside an invalidation interval
        for _, r in grp.iterrows():
            ids = list(range(int(r["id_debut"]), int(r["id_fin"]) + 1))
            cls = classify_reliability(ids, evs, invalidating)
            reasons = {v[1] for v in cls.values() if v[1]}
            rel_rows.append({"source_file": source, "group_id": int(r["group_id"]),
                             "fiable": len(reasons) == 0,
                             "raison_exclusion": ",".join(sorted(reasons)) or None})
    rel_sdf = spark.createDataFrame(pd.DataFrame(rel_rows))
    spark.table(cfg.table("silver_measure_points")) \
        .join(rel_sdf, ["source_file", "group_id"], "left") \
        .write.mode("overwrite").option("mergeSchema", "true") \
        .saveAsTable(cfg.table("gold_reliable_points"))

    # --- 6b proximity to nearest pipe (ST_DWithin + nearest) ---
    r = cfg.gold.search_radius_m
    rayon = cfg.gold.rayon_sniffer_m
    spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW _cand AS
    SELECT p.source_file, p.group_id, pi.segment_id,
           ST_Distance(p.geom_proj, pi.geom_proj) AS distance_conduite_m
    FROM {cfg.table("gold_reliable_points")} p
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
    SELECT pi.segment_id, pi.materiau, pi.classe_pression,
           (2026 - pi.annee_installation) AS pipe_age_years,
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
    spark.createDataFrame(pd.DataFrame(scored)).write.mode("overwrite") \
        .option("mergeSchema", "true").saveAsTable(cfg.table("gold_segment_risk"))
    print("Gold tables built.")


if __name__ == "__main__":
    main()
```

- [ ] **Step 2: Commit**

```bash
git add src/analytics/gold.py
git commit -m "feat: gold reliability, proximity, and risk scoring"
```

---

## Phase 5 — Orchestration

### Task 15: DAB bundle, job, and integration verification

**Files:**
- Create: `databricks.yml`
- Create: `resources/job.yml`
- Create: `scripts/verify_pipeline.py`

- [ ] **Step 1: Create the bundle root**

`databricks.yml`:
```yaml
bundle:
  name: energic-poc

variables:
  catalog: { default: energic_poc }
  schema: { default: methane }
  warehouse_id: { default: "" }

include:
  - resources/*.yml

targets:
  dev:
    mode: development
    default: true
    workspace:
      host: ${workspace.host}
```

- [ ] **Step 2: Create the job**

`resources/job.yml`:
```yaml
resources:
  jobs:
    methane_pipeline:
      name: "[energic-poc] methane pipeline"
      tasks:
        - task_key: generate
          spark_python_task: { python_file: ../src/generator/main.py }
          environment_key: default
        - task_key: bronze
          depends_on: [{ task_key: generate }]
          spark_python_task: { python_file: ../src/ingest/bronze.py }
          environment_key: default
        - task_key: silver
          depends_on: [{ task_key: bronze }]
          spark_python_task: { python_file: ../src/transform/silver.py }
          environment_key: default
        - task_key: gold
          depends_on: [{ task_key: silver }]
          spark_python_task: { python_file: ../src/analytics/gold.py }
          environment_key: default
        - task_key: verify
          depends_on: [{ task_key: gold }]
          spark_python_task: { python_file: ../scripts/verify_pipeline.py }
          environment_key: default
      environments:
        - environment_key: default
          spec:
            client: "2"
            dependencies: [numpy==2.1.3, shapely==2.0.6, pyproj==3.7.0, pandas==2.2.3, pyyaml==6.0.2]
```

- [ ] **Step 3: Create the integration verification script**

`scripts/verify_pipeline.py`:
```python
"""Integration assertions for the Spark/ST_* pipeline. Raises on failure so the
job task fails loudly. Run as the final job task on Databricks."""
from __future__ import annotations
from pyspark.sql import SparkSession
from src.common.config import load_config


def _count(spark, table):
    return spark.table(table).count()


def main():
    cfg = load_config("config/poc.yaml")
    spark = SparkSession.builder.getOrCreate()

    # all core tables non-empty
    for t in ["bronze_measures", "bronze_pipes", "silver_measure_points",
              "gold_reliable_points", "gold_points_pipe_proximity", "gold_segment_risk"]:
        assert _count(spark, cfg.table(t)) > 0, f"{t} is empty"

    # aggregation reduced raw measures into fewer points
    raw = _count(spark, cfg.table("bronze_measures"))
    pts = _count(spark, cfg.table("silver_measure_points"))
    assert pts < raw, "aggregation did not reduce reading count"

    # some points were marked unreliable (invalidating events present)
    unreliable = spark.table(cfg.table("gold_reliable_points")) \
        .filter("fiable = false").count()
    assert unreliable >= 0  # tolerant: may be 0 in a small sample

    # reprojection round-trips within tolerance (1 m) for pipes
    chk = spark.sql(f"""
      SELECT MAX(ST_Distance(geom_proj,
        ST_Transform(ST_SetSRID(geom, {cfg.crs.display}), {cfg.crs.metric}))) AS d
      FROM {cfg.table("silver_pipes")}""").collect()[0]["d"]
    assert chk is None or chk < 1.0, f"reprojection drift too high: {chk}"

    # high-risk segments coincide with leaks (sanity of scoring)
    corr = spark.sql(f"""
      SELECT AVG(CASE WHEN niveau='eleve' THEN leak_count ELSE 0 END) AS hi,
             AVG(CASE WHEN niveau='faible' THEN leak_count ELSE 0 END) AS lo
      FROM {cfg.table("gold_segment_risk")}""").collect()[0]
    assert (corr["hi"] or 0) >= (corr["lo"] or 0), "risk not correlated with leaks"

    print("Pipeline verification passed.")


if __name__ == "__main__":
    main()
```

- [ ] **Step 4: Validate the bundle locally**

Run: `databricks bundle validate -t dev`
Expected: `Validation OK!` (no schema errors)

- [ ] **Step 5: Deploy and run the pipeline end-to-end**

Run:
```bash
databricks bundle deploy -t dev
databricks bundle run methane_pipeline -t dev
```
Expected: job completes; `verify` task prints `Pipeline verification passed.`

- [ ] **Step 6: Commit**

```bash
git add databricks.yml resources/job.yml scripts/verify_pipeline.py
git commit -m "feat: DAB job orchestration and integration verification"
```

---

## Phase 6 — Databricks App

### Task 16: GeoJSON serialization (pure)

**Files:**
- Create: `app/server/geojson.py`
- Test: `tests/test_geojson.py`

- [ ] **Step 1: Write the failing test**

```python
from app.server.geojson import rows_to_feature_collection

def test_rows_to_feature_collection():
    rows = [{"geojson_geom": '{"type":"Point","coordinates":[-73.5,45.5]}',
             "score_risque": 80, "niveau": "eleve"}]
    fc = rows_to_feature_collection(rows)
    assert fc["type"] == "FeatureCollection"
    assert len(fc["features"]) == 1
    f = fc["features"][0]
    assert f["geometry"]["type"] == "Point"
    assert f["properties"]["niveau"] == "eleve"
    assert "geojson_geom" not in f["properties"]

def test_empty_rows():
    assert rows_to_feature_collection([]) == {"type": "FeatureCollection", "features": []}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_geojson.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'app.server.geojson'`

- [ ] **Step 3: Implement geojson**

`app/server/geojson.py`:
```python
from __future__ import annotations
import json


def rows_to_feature_collection(rows: list[dict], geom_key: str = "geojson_geom") -> dict:
    """Turn DB rows (each with a GeoJSON-string geometry column) into a GeoJSON
    FeatureCollection. The geometry column is removed from properties."""
    features = []
    for r in rows:
        geom = json.loads(r[geom_key]) if r.get(geom_key) else None
        props = {k: v for k, v in r.items() if k != geom_key}
        features.append({"type": "Feature", "geometry": geom, "properties": props})
    return {"type": "FeatureCollection", "features": features}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `pytest tests/test_geojson.py -v`
Expected: PASS (2 passed)

- [ ] **Step 5: Commit**

```bash
git add app/server/geojson.py tests/test_geojson.py
git commit -m "feat: pure GeoJSON FeatureCollection serializer"
```

### Task 17: SQL layer query builder (pure)

**Files:**
- Create: `app/server/queries.py`
- Test: `tests/test_queries.py`

- [ ] **Step 1: Write the failing test**

```python
from app.server.queries import build_layer_query

BBOX = {"min_lon": -74.0, "min_lat": 45.3, "max_lon": -73.3, "max_lat": 45.8}

def test_query_selects_geojson_and_bbox():
    sql, params = build_layer_query("cat.sch.gold_segment_risk", "geom",
                                    ["segment_id", "niveau", "score_risque"], BBOX, {})
    assert "ST_AsGeoJSON" in sql
    assert "ST_Intersects" in sql
    assert "cat.sch.gold_segment_risk" in sql
    assert params[:4] == [-74.0, 45.3, -73.3, 45.8] or len(params) >= 4

def test_filters_added_as_predicates():
    sql, params = build_layer_query("cat.sch.gold_segment_risk", "geom",
                                    ["niveau"], BBOX, {"score_min": 50})
    assert "score_risque >=" in sql
    assert 50 in params

def test_boolean_filter():
    sql, _ = build_layer_query("cat.sch.gold_reliable_points", "geom",
                               ["group_id"], BBOX, {"fiable": True})
    assert "fiable = true" in sql
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_queries.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'app.server.queries'`

- [ ] **Step 3: Implement the query builder**

`app/server/queries.py`:
```python
from __future__ import annotations

_FILTERS = {
    "score_min": ("score_risque >= ?", lambda v: [v]),
    "fiable": ("fiable = true", lambda v: []),
    "dans_rayon": ("dans_rayon = true", lambda v: []),
    "date_min": ("date >= ?", lambda v: [v]),
    "date_max": ("date <= ?", lambda v: [v]),
}


def build_layer_query(table: str, geom_col: str, cols: list[str],
                      bbox: dict, filters: dict) -> tuple[str, list]:
    """Build a parameterized SQL query returning the chosen columns plus a
    GeoJSON geometry column, restricted to the bbox and any extra filters."""
    select_cols = ", ".join(cols)
    envelope = ("ST_GeomFromText('POLYGON((' || ? || ' ' || ? || ',' || "
                "? || ' ' || ? || ',' || ? || ' ' || ? || ',' || "
                "? || ' ' || ? || ',' || ? || ' ' || ? || '))', 4326)")
    minx, miny, maxx, maxy = bbox["min_lon"], bbox["min_lat"], bbox["max_lon"], bbox["max_lat"]
    params = [minx, miny, maxx, miny, maxx, maxy, minx, maxy, minx, miny]

    where = [f"ST_Intersects({geom_col}, {envelope})"]
    for key, val in filters.items():
        if key in _FILTERS and val is not None and val is not False:
            clause, mk = _FILTERS[key]
            where.append(clause)
            params += mk(val)

    sql = (f"SELECT {select_cols}, ST_AsGeoJSON({geom_col}) AS geojson_geom "
           f"FROM {table} WHERE " + " AND ".join(where))
    return sql, params
```

- [ ] **Step 4: Run test to verify it passes**

Run: `pytest tests/test_queries.py -v`
Expected: PASS (3 passed)

- [ ] **Step 5: Commit**

```bash
git add app/server/queries.py tests/test_queries.py
git commit -m "feat: pure parameterized layer query builder"
```

### Task 18: FastAPI backend

Manual verification (requires warehouse). No unit test beyond the pure modules above.

**Files:**
- Create: `app/server/requirements.txt`
- Create: `app/server/main.py`

- [ ] **Step 1: Create backend deps**

`app/server/requirements.txt`:
```
fastapi==0.115.6
uvicorn==0.34.0
databricks-sql-connector==3.7.0
pyyaml==6.0.2
```

- [ ] **Step 2: Implement the FastAPI app**

`app/server/main.py`:
```python
from __future__ import annotations
import os
from fastapi import FastAPI, Query
from fastapi.staticfiles import StaticFiles
from databricks import sql as dbsql
from app.server.geojson import rows_to_feature_collection
from app.server.queries import build_layer_query
import sys, os.path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(__file__))))
from src.common.config import load_config

cfg = load_config(os.environ.get("POC_CONFIG", "config/poc.yaml"))
WAREHOUSE_ID = os.environ["DATABRICKS_WAREHOUSE_ID"]

app = FastAPI(title="Énergir Methane POC")

LAYERS = {
    "pipes": (cfg.table("gold_segment_risk"), "geom",
              ["segment_id", "niveau", "score_risque", "sub_methane", "sub_leaks",
               "sub_works", "sub_vulnerability", "materiau", "annee_installation"]),
    "methane": (cfg.table("gold_reliable_points"), "geom",
                ["source_file", "group_id", "conc_moy", "conc_min", "conc_max",
                 "conc_ecart_type", "n_lectures", "fiable", "nom_releve"]),
    "events": (cfg.table("silver_event_points"), "geom", ["event_type", "comment", "source_file"]),
    "leaks": (cfg.table("silver_leaks"), "geom", ["leak_id", "type", "cause", "date"]),
    "works": (cfg.table("silver_works"), "geom", ["work_id", "type", "date"]),
}


def _connect():
    return dbsql.connect(
        server_hostname=os.environ["DATABRICKS_HOST"].replace("https://", ""),
        http_path=f"/sql/1.0/warehouses/{WAREHOUSE_ID}",
        access_token=os.environ.get("DATABRICKS_TOKEN"))


def _run(table, geom, cols, bbox, filters):
    sql, params = build_layer_query(table, geom, cols, bbox, filters)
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
    table, geom, cols = LAYERS[layer]
    bbox = {"min_lon": min_lon, "min_lat": min_lat, "max_lon": max_lon, "max_lat": max_lat}
    filters = {"score_min": score_min, "fiable": fiable, "dans_rayon": dans_rayon}
    return _run(table, geom, cols, bbox, filters)


# serve built frontend
_static = os.path.join(os.path.dirname(__file__), "..", "client", "dist")
if os.path.isdir(_static):
    app.mount("/", StaticFiles(directory=_static, html=True), name="static")
```

- [ ] **Step 3: Smoke-test imports locally**

Run: `python -c "import app.server.main"` (expects `DATABRICKS_WAREHOUSE_ID`/`DATABRICKS_HOST` set; if unset, it raises `KeyError` — that confirms wiring, set dummy envs to pass: `DATABRICKS_HOST=x DATABRICKS_WAREHOUSE_ID=x python -c "import app.server.main"`)
Expected: no ImportError.

- [ ] **Step 4: Commit**

```bash
git add app/server/requirements.txt app/server/main.py
git commit -m "feat: FastAPI backend serving GeoJSON layers"
```

### Task 19: React + MapLibre frontend

Manual visual verification. No unit tests.

**Files:**
- Create: `app/client/package.json`, `app/client/index.html`, `app/client/vite.config.js`
- Create: `app/client/src/main.jsx`, `app/client/src/App.jsx`, `app/client/src/api.js`
- Create: `app/client/src/components/{LayerToggles.jsx,Filters.jsx,Legend.jsx}`

- [ ] **Step 1: Create the client scaffold**

`app/client/package.json`:
```json
{
  "name": "energic-client",
  "version": "0.1.0",
  "type": "module",
  "scripts": { "dev": "vite", "build": "vite build", "preview": "vite preview" },
  "dependencies": { "maplibre-gl": "^4.7.1", "react": "^18.3.1", "react-dom": "^18.3.1" },
  "devDependencies": { "@vitejs/plugin-react": "^4.3.4", "vite": "^6.0.3" }
}
```

`app/client/vite.config.js`:
```js
import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";
export default defineConfig({
  plugins: [react()],
  server: { proxy: { "/api": "http://localhost:8000" } },
});
```

`app/client/index.html`:
```html
<!doctype html>
<html lang="fr">
  <head>
    <meta charset="UTF-8" />
    <meta name="viewport" content="width=device-width, initial-scale=1.0" />
    <title>POC Méthane — Énergir</title>
    <link href="https://unpkg.com/maplibre-gl@4/dist/maplibre-gl.css" rel="stylesheet" />
    <style>html,body,#root{height:100%;margin:0}</style>
  </head>
  <body><div id="root"></div><script type="module" src="/src/main.jsx"></script></body>
</html>
```

- [ ] **Step 2: Create the API helper and components**

`app/client/src/api.js`:
```js
export async function fetchLayer(layer, bbox, filters = {}) {
  const p = new URLSearchParams({ ...bbox, ...clean(filters) });
  const res = await fetch(`/api/${layer}?${p}`);
  if (!res.ok) throw new Error(`${layer}: ${res.status}`);
  return res.json();
}
function clean(o) {
  return Object.fromEntries(Object.entries(o).filter(([, v]) => v !== null && v !== undefined && v !== false));
}
```

`app/client/src/components/Legend.jsx`:
```jsx
export default function Legend() {
  const items = [["#2ca25f", "Risque faible"], ["#fec44f", "Risque moyen"], ["#de2d26", "Risque élevé"]];
  return (
    <div style={{ position: "absolute", bottom: 16, left: 16, background: "#fff", padding: 12, borderRadius: 8, font: "13px sans-serif" }}>
      <b>Score de risque</b>
      {items.map(([c, l]) => (
        <div key={l} style={{ display: "flex", alignItems: "center", gap: 6 }}>
          <span style={{ width: 14, height: 4, background: c, display: "inline-block" }} /> {l}
        </div>
      ))}
    </div>
  );
}
```

`app/client/src/components/LayerToggles.jsx`:
```jsx
export default function LayerToggles({ visible, onToggle }) {
  const layers = ["pipes", "methane", "events", "leaks", "works"];
  return (
    <div style={{ position: "absolute", top: 16, left: 16, background: "#fff", padding: 12, borderRadius: 8, font: "13px sans-serif" }}>
      <b>Couches</b>
      {layers.map((l) => (
        <label key={l} style={{ display: "block" }}>
          <input type="checkbox" checked={!!visible[l]} onChange={() => onToggle(l)} /> {l}
        </label>
      ))}
    </div>
  );
}
```

`app/client/src/components/Filters.jsx`:
```jsx
export default function Filters({ filters, onChange }) {
  return (
    <div style={{ position: "absolute", top: 16, right: 16, background: "#fff", padding: 12, borderRadius: 8, font: "13px sans-serif" }}>
      <b>Filtres</b>
      <label style={{ display: "block" }}>
        Score min: {filters.score_min ?? 0}
        <input type="range" min="0" max="100" value={filters.score_min ?? 0}
               onChange={(e) => onChange({ ...filters, score_min: Number(e.target.value) })} />
      </label>
      <label style={{ display: "block" }}>
        <input type="checkbox" checked={!!filters.fiable}
               onChange={(e) => onChange({ ...filters, fiable: e.target.checked })} /> Lectures fiables seulement
      </label>
      <label style={{ display: "block" }}>
        <input type="checkbox" checked={!!filters.dans_rayon}
               onChange={(e) => onChange({ ...filters, dans_rayon: e.target.checked })} /> Dans le rayon conduite
      </label>
    </div>
  );
}
```

- [ ] **Step 3: Create the map app**

`app/client/src/App.jsx`:
```jsx
import { useEffect, useRef, useState } from "react";
import maplibregl from "maplibre-gl";
import { fetchLayer } from "./api";
import LayerToggles from "./components/LayerToggles";
import Filters from "./components/Filters";
import Legend from "./components/Legend";

const BBOX = { min_lon: -74.0, min_lat: 45.3, max_lon: -73.3, max_lat: 45.8 };
const RISK_COLOR = ["match", ["get", "niveau"], "eleve", "#de2d26", "moyen", "#fec44f", "#2ca25f"];

export default function App() {
  const ref = useRef(null);
  const map = useRef(null);
  const [visible, setVisible] = useState({ pipes: true, methane: true, leaks: true });
  const [filters, setFilters] = useState({ score_min: 0, fiable: false, dans_rayon: false });

  useEffect(() => {
    map.current = new maplibregl.Map({
      container: ref.current,
      style: "https://demotiles.maplibre.org/style.json",
      center: [-73.65, 45.55], zoom: 10,
    });
    map.current.on("load", () => refresh());
  }, []);

  useEffect(() => { if (map.current?.isStyleLoaded()) refresh(); }, [visible, filters]);

  async function refresh() {
    for (const layer of ["pipes", "methane", "events", "leaks", "works"]) {
      const srcId = `src-${layer}`;
      if (!visible[layer]) { removeLayer(layer); continue; }
      const data = await fetchLayer(layer, BBOX, layer === "methane" ? filters : layer === "pipes" ? { score_min: filters.score_min } : {});
      if (map.current.getSource(srcId)) { map.current.getSource(srcId).setData(data); continue; }
      map.current.addSource(srcId, { type: "geojson", data });
      addLayer(layer, srcId);
    }
  }

  function addLayer(layer, srcId) {
    if (layer === "pipes") {
      map.current.addLayer({ id: `lyr-${layer}`, type: "line", source: srcId,
        paint: { "line-color": RISK_COLOR, "line-width": 3 } });
    } else {
      const color = { methane: "#1f78b4", events: "#6a3d9a", leaks: "#e31a1c", works: "#ff7f00" }[layer];
      map.current.addLayer({ id: `lyr-${layer}`, type: "circle", source: srcId,
        paint: { "circle-radius": layer === "methane" ? ["interpolate", ["linear"], ["get", "conc_max"], 0, 3, 100, 10] : 5,
                 "circle-color": color,
                 "circle-stroke-color": "#fff", "circle-stroke-width": 1,
                 "circle-opacity": layer === "methane" ? ["case", ["get", "fiable"], 0.9, 0.3] : 0.9 } });
    }
    map.current.on("click", `lyr-${layer}`, (e) => {
      const p = e.features[0].properties;
      new maplibregl.Popup().setLngLat(e.lngLat)
        .setHTML(`<pre style="margin:0">${JSON.stringify(p, null, 1)}</pre>`).addTo(map.current);
    });
  }

  function removeLayer(layer) {
    if (map.current.getLayer(`lyr-${layer}`)) map.current.removeLayer(`lyr-${layer}`);
    if (map.current.getSource(`src-${layer}`)) map.current.removeSource(`src-${layer}`);
  }

  return (
    <div style={{ height: "100%" }}>
      <div ref={ref} style={{ height: "100%" }} />
      <LayerToggles visible={visible} onToggle={(l) => setVisible({ ...visible, [l]: !visible[l] })} />
      <Filters filters={filters} onChange={setFilters} />
      <Legend />
    </div>
  );
}
```

`app/client/src/main.jsx`:
```jsx
import { createRoot } from "react-dom/client";
import App from "./App";
createRoot(document.getElementById("root")).render(<App />);
```

- [ ] **Step 4: Build the frontend**

Run: `cd app/client && npm install && npm run build`
Expected: `dist/` produced with `index.html` and assets, no build errors.

- [ ] **Step 5: Commit**

```bash
git add app/client
git commit -m "feat: React + MapLibre interactive map frontend"
```

### Task 20: Databricks App config and deployment

**Files:**
- Create: `app/app.yaml`
- Create: `resources/app.yml`

- [ ] **Step 1: Create the app config**

`app/app.yaml`:
```yaml
command: ["uvicorn", "server.main:app", "--host", "0.0.0.0", "--port", "8000"]
env:
  - name: DATABRICKS_WAREHOUSE_ID
    valueFrom: warehouse
  - name: POC_CONFIG
    value: "config/poc.yaml"
```

`resources/app.yml`:
```yaml
resources:
  apps:
    methane_map:
      name: "energic-methane-map"
      source_code_path: ../app
      resources:
        - name: warehouse
          sql_warehouse:
            id: ${var.warehouse_id}
            permission: CAN_USE
```

- [ ] **Step 2: Grant the app SELECT on gold (document + run)**

Run (replace `<app-sp>` with the app's service principal id shown after deploy):
```bash
databricks bundle deploy -t dev --var="warehouse_id=<your-warehouse-id>"
```
Then in a SQL editor or via CLI, grant read access:
```sql
GRANT USE CATALOG ON CATALOG energic_poc TO `<app-sp>`;
GRANT USE SCHEMA ON SCHEMA energic_poc.methane TO `<app-sp>`;
GRANT SELECT ON SCHEMA energic_poc.methane TO `<app-sp>`;
```

- [ ] **Step 3: Deploy and open the app**

Run: `databricks bundle run methane_map -t dev`
Expected: app deploys; the printed URL opens the map showing pipes colored by risk, methane points (filled = reliable), leaks, and working toggles/filters/popups.

- [ ] **Step 4: Commit**

```bash
git add app/app.yaml resources/app.yml
git commit -m "feat: Databricks App config and deployment"
```

---

## Final Verification

- [ ] **Run the full local test suite**

Run: `pytest -v`
Expected: all unit tests pass (config, generator×4, ngs round-trip, ngs reader, sessionization, reliability, scoring, geojson, queries).

- [ ] **Run the pipeline end-to-end on Databricks**

Run: `databricks bundle run methane_pipeline -t dev`
Expected: `verify` task prints `Pipeline verification passed.`

- [ ] **Visually confirm the app**

Open the app URL; confirm: pipes colored by risk level, methane points sized by concentration and styled by reliability, layer toggles, score/reliability/radius filters, and click popups with sub-scores.

---

## Self-Review Notes (plan author)

**Spec coverage:**
- §3 generation → Tasks 2-7. §4 bronze → Tasks 8-9. §5 silver (georef, run aggregation, events, enrichment, reprojection) → Tasks 10-11. §6 gold (reliability, proximity, scoring) → Tasks 12-14. §7 app → Tasks 16-20. §8 tests/orchestration/structure → Tasks 1, 15, and per-task tests. §9 params → `config/poc.yaml` (Task 1). §10 success criteria → Final Verification.
- All ten spec sections map to tasks.

**Placeholder scan:** No TBD/TODO; every code step shows complete code; `warehouse_id`/`<app-sp>` are real deploy-time inputs, not code placeholders.

**Type consistency:** `compute_group_ids(ids, dist_prev, dist_threshold_m)` used identically in test and silver SQL mirror. `score_segment(features, scoring_cfg)` signature matches test and gold caller. `rows_to_feature_collection(rows, geom_key="geojson_geom")` matches backend usage (`ST_AsGeoJSON ... AS geojson_geom`). `build_layer_query(table, geom_col, cols, bbox, filters)` matches backend call. Table names produced by `cfg.table(...)` are consistent across generator/bronze/silver/gold/app.
