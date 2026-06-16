from __future__ import annotations
from dataclasses import dataclass
import numpy as np
from shapely.geometry import LineString
from pyproj import Transformer

_TO_6622 = Transformer.from_crs(4326, 6622, always_xy=True)

MATERIALS = ["fonte", "acier", "PVC", "PE"]
PRESSURES = ["haute", "moyenne", "basse"]


@dataclass
class PipeSegment:
    segment_id: str
    geom_wkt_4326: str
    geom_wkt_6622: str
    annee_installation: int
    materiau: str
    classe_pression: str
    diametre: float


def _to_6622_wkt(line_4326: LineString) -> str:
    pts = [_TO_6622.transform(x, y) for x, y in line_4326.coords]
    return LineString(pts).wkt


def generate_pipe_network(rng: np.random.Generator, cfg) -> list[PipeSegment]:
    b = cfg.grm_bbox
    nx, ny = cfg.generator.n_nodes_x, cfg.generator.n_nodes_y
    xs = np.linspace(b["min_lon"], b["max_lon"], nx)
    ys = np.linspace(b["min_lat"], b["max_lat"], ny)
    jitter_x = (xs[1] - xs[0]) * 0.25
    jitter_y = (ys[1] - ys[0]) * 0.25

    nodes = {}
    for i in range(nx):
        for j in range(ny):
            nodes[(i, j)] = (
                float(np.clip(xs[i] + rng.uniform(-jitter_x, jitter_x), b["min_lon"], b["max_lon"])),
                float(np.clip(ys[j] + rng.uniform(-jitter_y, jitter_y), b["min_lat"], b["max_lat"])),
            )

    segments: list[PipeSegment] = []
    sid = 0
    for i in range(nx):
        for j in range(ny):
            for di, dj in ((1, 0), (0, 1)):
                ni, nj = i + di, j + dj
                if (ni, nj) not in nodes:
                    continue
                if rng.random() > cfg.generator.edge_keep_prob:
                    continue
                line = LineString([nodes[(i, j)], nodes[(ni, nj)]])
                materiau = MATERIALS[int(rng.integers(0, len(MATERIALS)))]
                if materiau == "fonte":
                    annee = int(rng.integers(1950, 1985))
                elif materiau == "PE":
                    annee = int(rng.integers(1995, 2021))
                else:
                    annee = int(rng.integers(1965, 2015))
                segments.append(PipeSegment(
                    segment_id=f"SEG-{sid:05d}",
                    geom_wkt_4326=line.wkt,
                    geom_wkt_6622=_to_6622_wkt(line),
                    annee_installation=annee,
                    materiau=materiau,
                    classe_pression=PRESSURES[int(rng.integers(0, len(PRESSURES)))],
                    diametre=float(rng.choice([60, 100, 150, 200, 300])),
                ))
                sid += 1
    return segments
