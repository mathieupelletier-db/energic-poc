"""Bronze layer (SDP): parse .NGS survey files into Delta tables.

Batch materialized views read the .NGS files from the UC Volume and extract the
three SQLite tables. The pipe/leak/work layers are produced by the generator job
task (outside this pipeline) and read directly in silver.
"""
from __future__ import annotations
import os as _os, sys as _sys, glob as _glob


def _bundle_root():
    """Locate the synced bundle root (the dir containing config/poc.yaml)."""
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
from src.ingest import ngs_reader as _ngs_mod

# Ship the helper module's code to executors by value (the driver's sys.path
# bootstrap does not reach workers, so `src` is not importable there). PySpark
# serializes UDFs with its vendored cloudpickle, so register on both.
for _cp in (cloudpickle, _pyspark_cloudpickle):
    _cp.register_pickle_by_value(_ngs_mod)
from src.ingest.ngs_reader import read_ngs_bytes

_cfg = load_config(_os.path.join(_ROOT, "config/poc.yaml"))

_SCHEMAS = {
    "measures": ("ID long, Latitude_GPS double, Longitude_GPS double, Altitude_GPS double, "
                 "RawConcentration double, Timestamp string, source_file string"),
    "events": ("event_type string, event_id long, Latitude_GPS double, Longitude_GPS double, "
               "Timestamp string, comment string, source_file string"),
    "informations": ("operateur string, equipement string, version string, "
                     "date_collecte string, source_file string"),
}
_COLUMNS = {k: [c.strip().split(" ")[0] for c in v.split(",")] for k, v in _SCHEMAS.items()}


def _make_extractor(table_key):
    cols = _COLUMNS[table_key]

    def _extract(iterator):
        for pdf in iterator:
            frames = []
            for _, row in pdf.iterrows():
                source = row["path"].split("/")[-1]
                try:
                    f = read_ngs_bytes(row["content"])[table_key].copy()
                    f["source_file"] = source
                    frames.append(f[cols])
                except Exception:
                    continue
            yield pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=cols)

    return _extract


def _raw_files():
    return (spark.read.format("binaryFile")
            .option("pathGlobFilter", "*.NGS")
            .load(_cfg.raw_volume)
            .select("path", "content"))


@dp.materialized_view(name="bronze_measures", comment="Raw Measures_inspectra rows per NGS file")
def bronze_measures():
    return _raw_files().mapInPandas(_make_extractor("measures"), schema=_SCHEMAS["measures"])


@dp.materialized_view(name="bronze_events", comment="Raw Events rows per NGS file")
def bronze_events():
    return _raw_files().mapInPandas(_make_extractor("events"), schema=_SCHEMAS["events"])


@dp.materialized_view(name="bronze_informations", comment="Raw Informations rows per NGS file")
def bronze_informations():
    return _raw_files().mapInPandas(_make_extractor("informations"), schema=_SCHEMAS["informations"])
