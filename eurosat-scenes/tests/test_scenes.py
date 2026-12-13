"""Job params, the Earth Search scene query and the WorldCover file lookup."""

import numpy as np
import pytest

from eurosat_scenes.constants import MAX_EVAL_PER_CLASS, MAX_TRAIN_PER_CLASS
from eurosat_scenes.scenes import Limits, Scene, has_nodata, parse_scenes, search_body, validate, worldcover_url


def test_search_body():
    body = search_body([4.7, 52.2, 5.1, 52.5], "2025-06-01/2025-08-31", 10, 2)
    assert body["collections"] == ["sentinel-2-l2a"]
    assert body["bbox"] == [4.7, 52.2, 5.1, 52.5]
    assert body["datetime"] == "2025-06-01T00:00:00Z/2025-08-31T23:59:59Z"
    assert body["query"] == {"eo:cloud_cover": {"lt": 10}, "s2:nodata_pixel_percentage": {"lt": 10}}
    assert body["sortby"] == [{"field": "properties.eo:cloud_cover", "direction": "asc"}]
    assert body["limit"] == 2


def _feature(scene_id: str) -> dict:
    return {"id": scene_id, "assets": {"visual": {"href": f"https://cogs/{scene_id}/TCI.tif"}}}


def test_parse_scenes():
    response = {"features": [_feature("A"), _feature("B")]}
    assert parse_scenes(response, 2) == [Scene("A", "https://cogs/A/TCI.tif"), Scene("B", "https://cogs/B/TCI.tif")]


def test_parse_scenes_too_few():
    with pytest.raises(ValueError, match="bbox"):
        parse_scenes({"features": [_feature("A")]}, 2)


@pytest.mark.parametrize(
    "params, expected",
    [
        ((50, 50, 2000, 1, 4), Limits(50, 50, 2000)),
        (("all", "all", "all", 1, 4), Limits(None, None, None)),
        ((MAX_TRAIN_PER_CLASS, MAX_EVAL_PER_CLASS, 1, 20, 32), Limits(MAX_TRAIN_PER_CLASS, MAX_EVAL_PER_CLASS, 1)),
    ],
)
def test_validate(params, expected):
    assert validate(*params) == expected


@pytest.mark.parametrize(
    "params",
    [
        (0, 50, 2000, 1, 4),
        (True, 50, 2000, 1, 4),
        (MAX_TRAIN_PER_CLASS + 1, 50, 2000, 1, 4),
        (50, MAX_EVAL_PER_CLASS + 1, 2000, 1, 4),
        (50, 50, 0, 1, 4),
        (50, 50, "some", 1, 4),
        (50, 50, 2000, 21, 4),
        (50, 50, 2000, 1, 33),
        (50, 50, 2000, "all", 4),
    ],
)
def test_validate_rejects(params):
    with pytest.raises(ValueError):
        validate(*params)


@pytest.mark.parametrize(
    "lon, lat, tail",
    [
        (4.9, 52.4, "ESA_WorldCover_10m_2021_v200_N51E003_Map.tif"),
        (-0.5, -0.5, "ESA_WorldCover_10m_2021_v200_S03W003_Map.tif"),
        (120.0, 3.0, "ESA_WorldCover_10m_2021_v200_N03E120_Map.tif"),
    ],
)
def test_worldcover_url(lon, lat, tail):
    assert worldcover_url(lon, lat).endswith("/v200/2021/map/" + tail)


def test_has_nodata():
    tile = np.full((3, 64, 64), 90, dtype=np.uint8)
    assert not has_nodata(tile)
    tile[1, 5, 5] = 0  # one dark band is still data
    assert not has_nodata(tile)
    tile[:, 5, 5] = 0  # all three bands 0: outside the swath
    assert has_nodata(tile)
