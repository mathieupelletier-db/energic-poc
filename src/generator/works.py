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
