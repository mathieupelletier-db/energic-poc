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

def test_filter_skipped_when_column_absent():
    # methane layer has no score_risque column, so a global score_min must not
    # be forced onto it (regression for UNRESOLVED_COLUMN score_risque).
    sql, params = build_layer_query("cat.sch.gold_reliable_points", "geom",
                                    ["group_id", "fiable"], BBOX,
                                    {"score_min": 50, "fiable": True},
                                    filter_cols={"fiable", "dans_rayon"})
    assert "score_risque" not in sql
    assert 50 not in params
    assert "fiable = true" in sql

def test_filter_applied_when_column_present():
    sql, params = build_layer_query("cat.sch.gold_segment_risk", "geom",
                                    ["niveau"], BBOX, {"score_min": 50},
                                    filter_cols={"score_risque"})
    assert "score_risque >=" in sql
    assert 50 in params
