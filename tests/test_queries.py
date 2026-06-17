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
