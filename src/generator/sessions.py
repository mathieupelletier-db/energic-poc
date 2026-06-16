from __future__ import annotations
from dataclasses import dataclass, field
from datetime import datetime, timedelta
import numpy as np
from shapely import wkt
from shapely.geometry import LineString, Point
from pyproj import Transformer

_TO_6622 = Transformer.from_crs(4326, 6622, always_xy=True)
_M_PER_DEG_LAT = 111_320.0


@dataclass
class Session:
    name: str
    measures: list[dict] = field(default_factory=list)
    events: list[dict] = field(default_factory=list)
    informations: dict = field(default_factory=dict)


def _gps_noise_deg(rng, lat, noise_m):
    dlat = rng.normal(0, noise_m) / _M_PER_DEG_LAT
    dlon = rng.normal(0, noise_m) / (_M_PER_DEG_LAT * np.cos(np.radians(lat)))
    return dlat, dlon


def _conc_from_leaks(rng, x6622, y6622, leak_pts, background):
    conc = background + abs(rng.normal(0, 0.3))
    for lx, ly in leak_pts:
        d = ((x6622 - lx) ** 2 + (y6622 - ly) ** 2) ** 0.5
        conc += 120.0 * np.exp(-(d ** 2) / (2 * 8.0 ** 2))
    return conc


def generate_sessions(rng, segments, leaks, cfg) -> list[Session]:
    g = cfg.generator
    leak_pts = [(wkt.loads(l.geom_wkt_6622).x, wkt.loads(l.geom_wkt_6622).y) for l in leaks]
    sessions: list[Session] = []
    next_id = 0
    for s_idx in range(g.n_sessions):
        seg = segments[int(rng.integers(0, len(segments)))]
        line = wkt.loads(seg.geom_wkt_4326)
        n_steps = int(rng.integers(20, 60))
        t0 = datetime(2016, 1, 1) + timedelta(days=int(rng.integers(0, 2900)))
        sess = Session(name=f"releve_{s_idx:04d}_{seg.segment_id}")
        next_id = 0
        clock = t0
        step = 0
        while step < n_steps:
            frac = step / max(n_steps - 1, 1)
            base_pt = line.interpolate(frac, normalized=True)
            run_len = 1
            if rng.random() < g.immobile_run_prob:
                run_len = int(rng.integers(g.immobile_run_len[0], g.immobile_run_len[1] + 1))
            # Generate coordinates once per step (location), reuse for immobile run
            dlat, dlon = _gps_noise_deg(rng, base_pt.y, g.gps_noise_m)
            lat = base_pt.y + dlat
            lon = base_pt.x + dlon
            x6, y6 = _TO_6622.transform(lon, lat)
            for _ in range(run_len):
                conc = _conc_from_leaks(rng, x6, y6, leak_pts, g.background_ppm)
                sess.measures.append({
                    "ID": next_id,
                    "Latitude_GPS": lat, "Longitude_GPS": lon,
                    "Altitude_GPS": float(rng.uniform(10, 60)),
                    "RawConcentration": float(conc),
                    "Timestamp": clock.isoformat(),
                })
                next_id += 1
                clock += timedelta(seconds=1)
            step += 1
        sess.events.append({"event_type": "start", "event_id": 0,
                            "Latitude_GPS": sess.measures[0]["Latitude_GPS"],
                            "Longitude_GPS": sess.measures[0]["Longitude_GPS"],
                            "Timestamp": sess.measures[0]["Timestamp"], "comment": ""})
        sess.events.append({"event_type": "stop", "event_id": next_id - 1,
                            "Latitude_GPS": sess.measures[-1]["Latitude_GPS"],
                            "Longitude_GPS": sess.measures[-1]["Longitude_GPS"],
                            "Timestamp": sess.measures[-1]["Timestamp"], "comment": ""})
        for base in g.invalidating_bases:
            if rng.random() < g.invalidating_event_prob and next_id > 6:
                a = int(rng.integers(1, next_id - 4))
                b = min(a + int(rng.integers(2, 6)), next_id - 1)
                sess.events.append({"event_type": f"{base}_start", "event_id": a,
                                    "Latitude_GPS": sess.measures[a]["Latitude_GPS"],
                                    "Longitude_GPS": sess.measures[a]["Longitude_GPS"],
                                    "Timestamp": sess.measures[a]["Timestamp"], "comment": base})
                sess.events.append({"event_type": f"{base}_stop", "event_id": b,
                                    "Latitude_GPS": sess.measures[b]["Latitude_GPS"],
                                    "Longitude_GPS": sess.measures[b]["Longitude_GPS"],
                                    "Timestamp": sess.measures[b]["Timestamp"], "comment": base})
        sess.informations = {
            "operateur": f"op_{int(rng.integers(1, 9))}",
            "equipement": "Inspectra-Laser",
            "version": "2.3.1",
            "date_collecte": t0.date().isoformat(),
        }
        sessions.append(sess)
    return sessions
