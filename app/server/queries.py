from __future__ import annotations

# Each filter maps to (required_column, clause, param_builder). A filter is only
# applied to a layer whose table actually has required_column (see build_layer_query),
# so e.g. score_min never lands on the methane table, which has no score_risque.
_FILTERS = {
    "score_min": ("score_risque", "score_risque >= ?", lambda v: [v]),
    "fiable": ("fiable", "fiable = true", lambda v: []),
    "dans_rayon": ("dans_rayon", "dans_rayon = true", lambda v: []),
    "date_min": ("date", "date >= ?", lambda v: [v]),
    "date_max": ("date", "date <= ?", lambda v: [v]),
}


def build_layer_query(table: str, geom_col: str, cols: list[str],
                      bbox: dict, filters: dict,
                      filter_cols: set[str] | None = None) -> tuple[str, list]:
    """Build a parameterized SQL query returning the chosen columns plus a
    GeoJSON geometry column, restricted to the bbox and any extra filters.

    filter_cols is the set of columns the layer's table supports for filtering;
    filters whose required column is absent are skipped (layers expose different
    columns, so a global filter must not be forced onto a table that lacks it)."""
    select_cols = ", ".join(cols)
    envelope = ("ST_GeomFromText('POLYGON((' || ? || ' ' || ? || ',' || "
                "? || ' ' || ? || ',' || ? || ' ' || ? || ',' || "
                "? || ' ' || ? || ',' || ? || ' ' || ? || '))', 4326)")
    minx, miny, maxx, maxy = bbox["min_lon"], bbox["min_lat"], bbox["max_lon"], bbox["max_lat"]
    params = [minx, miny, maxx, miny, maxx, maxy, minx, maxy, minx, miny]

    where = [f"ST_Intersects({geom_col}, {envelope})"]
    for key, val in filters.items():
        if key in _FILTERS and val is not None and val is not False:
            col, clause, mk = _FILTERS[key]
            if filter_cols is not None and col not in filter_cols:
                continue
            where.append(clause)
            params += mk(val)

    sql = (f"SELECT {select_cols}, ST_AsGeoJSON({geom_col}) AS geojson_geom "
           f"FROM {table} WHERE " + " AND ".join(where))
    return sql, params
