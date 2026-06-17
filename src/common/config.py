from __future__ import annotations
from dataclasses import dataclass
from typing import Any
import yaml


@dataclass
class CRS:
    display: int
    metric: int


@dataclass
class Generator:
    seed: int
    n_nodes_x: int
    n_nodes_y: int
    edge_keep_prob: float
    n_sessions: int
    leak_rate: float
    works_rate: float
    background_ppm: float
    gps_noise_m: float
    immobile_run_prob: float
    immobile_run_len: list[int]
    invalidating_bases: list[str]
    invalidating_event_prob: float


@dataclass
class Transform:
    meme_emplacement_m: float


@dataclass
class Gold:
    rayon_sniffer_m: float
    search_radius_m: float
    leak_buffer_m: float
    works_buffer_m: float
    scoring: dict[str, Any]


@dataclass
class Config:
    catalog: str
    schema: str
    raw_volume: str
    crs: CRS
    grm_bbox: dict[str, float]
    generator: Generator
    transform: Transform
    gold: Gold
    app: dict[str, Any]

    def table(self, name: str) -> str:
        return f"{self.catalog}.{self.schema}.{name}"


def load_config(path: str) -> Config:
    with open(path) as f:
        raw = yaml.safe_load(f)
    return Config(
        catalog=raw["catalog"],
        schema=raw["schema"],
        raw_volume=raw["raw_volume"],
        crs=CRS(**raw["crs"]),
        grm_bbox=raw["grm_bbox"],
        generator=Generator(**raw["generator"]),
        transform=Transform(**raw["transform"]),
        gold=Gold(**raw["gold"]),
        app=raw["app"],
    )
