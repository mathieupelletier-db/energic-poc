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
