"""Job params, the Earth Search scene query and the WorldCover file lookup — no network here."""

import math
from typing import Literal, NamedTuple

import numpy as np

from .constants import MAX_CHUNKS, MAX_EVAL_PER_CLASS, MAX_SCENES, MAX_TRAIN_PER_CLASS, STAC_COLLECTION, WORLDCOVER_URL


class Scene(NamedTuple):
    id: str
    href: str  # the 10 m true-colour (TCI) COG


class Limits(NamedTuple):
    """Row limits per sample; ``None`` takes every tile."""

    train: int | None
    eval: int | None
    infer: int | None


def _check_int(name: str, value: object, upper: int | None = None) -> None:
    """Raise ``ValueError`` unless ``value`` is an int (not a bool) in ``1..upper``."""
    if isinstance(value, bool) or not isinstance(value, int) or value < 1 or (upper and value > upper):
        bound = f"1–{upper:,}" if upper else "≥ 1"
        raise ValueError(f"{name} must be an integer {bound}, got {value!r}")


def _limit(name: str, value: int | Literal["all"], upper: int | None = None) -> int | None:
    if value == "all":
        return None
    _check_int(name, value, upper)
    return value


def validate(
    train_per_class: int | Literal["all"],
    eval_per_class: int | Literal["all"],
    infer_tiles: int | Literal["all"],
    scenes: int,
    chunks: int,
) -> Limits:
    """Check the job params, so a bad value fails before any download."""
    _check_int("scenes", scenes, MAX_SCENES)
    _check_int("chunks", chunks, MAX_CHUNKS)
    return Limits(
        _limit("train_per_class", train_per_class, MAX_TRAIN_PER_CLASS),
        _limit("eval_per_class", eval_per_class, MAX_EVAL_PER_CLASS),
        _limit("infer_tiles", infer_tiles),
    )


def search_body(bbox: list[float], dates: str, max_cloud: float, scenes: int) -> dict:
    """STAC item search: the ``scenes`` least cloudy L2A scenes over ``bbox`` in ``dates`` (``start/end``)."""
    start, end = dates.split("/")
    return {
        "collections": [STAC_COLLECTION],
        "bbox": bbox,
        "datetime": f"{start}T00:00:00Z/{end}T23:59:59Z",
        # Scenes cut by the orbit's swath edge are mostly no-data: ask for near-complete ones.
        "query": {"eo:cloud_cover": {"lt": max_cloud}, "s2:nodata_pixel_percentage": {"lt": 10}},
        "sortby": [{"field": "properties.eo:cloud_cover", "direction": "asc"}],
        "limit": scenes,
    }


def parse_scenes(response: dict, scenes: int) -> list[Scene]:
    """The search response's scenes; fewer than asked for is an error naming the filters."""
    found = [Scene(f["id"], f["assets"]["visual"]["href"]) for f in response["features"]]
    if len(found) < scenes:
        raise ValueError(
            f"Earth Search found {len(found)} scene(s), {scenes} asked for: widen bbox, dates or max_cloud"
        )
    return found[:scenes]


def worldcover_url(lon: float, lat: float) -> str:
    """The WorldCover 2021 file covering (lon, lat): files are 3° cells named by their south-west corner."""
    south, west = math.floor(lat / 3) * 3, math.floor(lon / 3) * 3
    ns = f"{'N' if south >= 0 else 'S'}{abs(south):02d}"
    ew = f"{'E' if west >= 0 else 'W'}{abs(west):03d}"
    return f"{WORLDCOVER_URL}/ESA_WorldCover_10m_2021_v200_{ns}{ew}_Map.tif"


def has_nodata(pixels: np.ndarray) -> bool:
    """True if any pixel of a (band, row, col) true-colour tile is 0 in every band: outside the swath."""
    return bool((pixels.max(axis=0) == 0).any())
