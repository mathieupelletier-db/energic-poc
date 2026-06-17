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
