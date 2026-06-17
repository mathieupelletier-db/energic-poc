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
