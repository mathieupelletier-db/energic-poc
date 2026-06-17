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
