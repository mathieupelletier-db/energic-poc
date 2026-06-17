"""Run on Databricks. Reads .NGS files from the volume into bronze tables."""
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
from src.ingest.ngs_reader import read_ngs_bytes, NgsReadError

CONFIG_PATH = _os.path.join(_ROOT, "config/poc.yaml")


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
    err_schema = "source_file string, error string"
    err_sdf = (spark.createDataFrame(pd.DataFrame(errors)) if errors
               else spark.createDataFrame([], err_schema))
    err_sdf.write.mode("overwrite") \
        .option("mergeSchema", "true").saveAsTable(cfg.table("bronze_ingest_errors"))
    print(f"Ingested {len(measures)} measure-frames; {len(errors)} errors.")


if __name__ == "__main__":
    main()
