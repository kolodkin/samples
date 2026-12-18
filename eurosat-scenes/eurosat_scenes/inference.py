"""Inference phase: Sentinel-2 scenes, tiles read from their COGs, scored and checked against WorldCover."""

import base64
import io
import json
import time
import urllib.request
from collections import defaultdict

import numpy as np
import rasterio
from PIL import Image
from rasterio.warp import transform_bounds
from rasterio.windows import Window, from_bounds
from transformers import CLIPModel, CLIPProcessor

from aaiclick import ORIENT_DICT, create_object_from_value
from aaiclick.data.models import FieldSpec
from aaiclick.data.object import Object
from aaiclick.orchestration import GlobalCache, task

from .constants import EMBED_BATCH_SIZE, EXAMPLES_PER_CLASS, GRID, STAC_URL, TILE
from .embed import image_vectors, load_classifier, load_clip, share_cores
from .scenes import has_nodata, parse_scenes, search_body, worldcover_url

# Few, large range reads per COG instead of a directory listing and per-block requests.
_GDAL_ENV = {"GDAL_CACHEMAX": 512, "GDAL_DISABLE_READDIR_ON_OPEN": "EMPTY_DIR", "GDAL_HTTP_MULTIRANGE": "YES"}


def _png_b64(image: Image.Image) -> str:
    buffer = io.BytesIO()
    image.save(buffer, format="PNG")
    return base64.b64encode(buffer.getvalue()).decode()


@task
async def find_scenes(bbox: list[float], dates: str, max_cloud: float, scenes: int) -> Object:
    """The ``scenes`` least cloudy Sentinel-2 L2A scenes from Earth Search: ``scene``, ``href``."""
    request = urllib.request.Request(
        STAC_URL,
        data=json.dumps(search_body(bbox, dates, max_cloud, scenes)).encode(),
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=60) as response:
        found = parse_scenes(json.load(response), scenes)
    print("Scenes: " + ", ".join(s.id for s in found))
    return await create_object_from_value({"scene": [s.id for s in found], "href": [s.href for s in found]})


@task
async def select_tiles(scenes: Object, infer_limit: int | None) -> Object:
    """The tile grid of every scene, hash-sampled to ``infer_limit`` tiles (all when ``None``)."""
    listed = await scenes.data(orient=ORIENT_DICT)
    grid: dict[str, list] = {"scene": [], "href": [], "row": [], "col": []}
    for scene, href in zip(listed["scene"], listed["href"]):
        grid["scene"] += [scene] * GRID * GRID
        grid["href"] += [href] * GRID * GRID
        grid["row"] += [r for r in range(GRID) for _ in range(GRID)]
        grid["col"] += list(range(GRID)) * GRID
    every = await create_object_from_value(grid, fields={"row": FieldSpec(type="UInt16"), "col": FieldSpec(type="UInt16")})
    return await every.view(order_by="cityHash64(scene, row, col)", limit=infer_limit).copy(name="tiles", scope="job")


def _worldcover_class(sources: dict[str, rasterio.DatasetReader], scene_crs, bounds) -> int:
    """The majority ESA WorldCover class under ``bounds`` (in the scene's CRS); 0 = no data.

    shortcut: a tile straddling two 3° WorldCover files is read from the file
    under its centre only; read both when edge tiles matter.
    """
    west, south, east, north = transform_bounds(scene_crs, "EPSG:4326", *bounds)
    url = worldcover_url((west + east) / 2, (south + north) / 2)
    if url not in sources:
        sources[url] = rasterio.open(url)
    source = sources[url]
    window = from_bounds(west, south, east, north, source.transform).round_offsets().round_lengths()
    classes = source.read(1, window=window, boundless=True, fill_value=0)
    return int(np.bincount(classes.ravel()).argmax())


def _tile_window(row: int, col: int) -> Window:
    return Window(col * TILE, row * TILE, TILE, TILE)


def _embed_into(
    vectors: dict[int, np.ndarray], batch: list[tuple[int, Image.Image]], clip: CLIPModel, processor: CLIPProcessor
) -> None:
    """CLIP-embed ``batch`` (tile index, image) into ``vectors``."""
    if batch:
        embedded = image_vectors(clip, processor, [image for _, image in batch])
        vectors.update(zip((i for i, _ in batch), embedded))


def _tile_png(href: str, row: int, col: int) -> str:
    """One tile re-read from its scene as a base64 PNG — for the few kept as report examples."""
    with rasterio.open(href) as src:
        return _png_b64(Image.fromarray(np.moveaxis(src.read(window=_tile_window(row, col)), 0, -1)))


@task
async def classify_part(
    tiles: Object, model: Object, chunk: int, chunks: int, cache: GlobalCache = GlobalCache("clip")
) -> Object | None:
    """Read, embed and score this chunk's share (``cityHash64(scene, row, col) % chunks``) of the tiles.

    Each 64x64 tile is a window read straight from the scene's true-colour COG;
    its WorldCover class is read the same way. Tiles with no-data pixels (outside
    the swath) are skipped: CLIP would call black squares SeaLake. The first ``EXAMPLES_PER_CLASS``
    tiles per predicted class (hash order) keep their PNG for the report.
    """
    share_cores(chunks)
    mine = tiles.view(where=f"cityHash64(scene, row, col) % {chunks} = {chunk}", order_by="cityHash64(scene, row, col)")
    rows = await mine.data(orient=ORIENT_DICT, limit=None)
    if not rows["scene"]:
        return None

    by_scene: dict[str, list[int]] = defaultdict(list)
    for i, scene in enumerate(rows["scene"]):
        by_scene[scene].append(i)
    clip, processor = load_clip(cache)
    # Vectors, not images, are kept: a chunk of a whole scene is tens of thousands of tiles.
    vectors: dict[int, np.ndarray] = {}
    reference: dict[int, int] = {}
    started = time.perf_counter()
    with rasterio.Env(**_GDAL_ENV):
        worldcover: dict[str, rasterio.DatasetReader] = {}
        for indices in by_scene.values():
            with rasterio.open(rows["href"][indices[0]]) as src:
                batch: list[tuple[int, Image.Image]] = []
                # Row order keeps the reads inside the COG blocks GDAL already cached.
                for i in sorted(indices, key=lambda i: (rows["row"][i], rows["col"][i])):
                    window = _tile_window(rows["row"][i], rows["col"][i])
                    pixels = src.read(window=window)
                    if has_nodata(pixels):
                        continue
                    batch.append((i, Image.fromarray(np.moveaxis(pixels, 0, -1))))
                    reference[i] = _worldcover_class(worldcover, src.crs, src.window_bounds(window))
                    if len(batch) == EMBED_BATCH_SIZE:
                        _embed_into(vectors, batch, clip, processor)
                        batch = []
                _embed_into(vectors, batch, clip, processor)
        for source in worldcover.values():
            source.close()

    kept = sorted(vectors)  # hash order, as read from ClickHouse
    print(f"Skipped {len(rows['scene']) - len(kept):,} tiles with no-data pixels (chunk {chunk + 1}/{chunks})")
    if not kept:
        return None
    classifier = await load_classifier(model)
    proba = classifier.predict_proba(np.stack([vectors[i] for i in kept]))
    predicted = classifier.classes_[proba.argmax(1)].tolist()
    print(f"Classified {len(kept):,} tiles in {time.perf_counter() - started:.0f}s (chunk {chunk + 1}/{chunks})")

    shown: dict[int, int] = defaultdict(int)
    png_b64 = []
    with rasterio.Env(**_GDAL_ENV):
        for i, label in zip(kept, predicted):
            shown[label] += 1
            png_b64.append(_tile_png(rows["href"][i], rows["row"][i], rows["col"][i]) if shown[label] <= EXAMPLES_PER_CLASS else "")
    out = {
        "scene": [rows["scene"][i] for i in kept],
        "row": [rows["row"][i] for i in kept],
        "col": [rows["col"][i] for i in kept],
        "predicted": predicted,
        "confidence": proba.max(1).round(4).tolist(),
        "reference": [reference[i] for i in kept],
        "png_b64": png_b64,
    }
    return await create_object_from_value(
        out, fields={"row": FieldSpec(type="UInt16"), "col": FieldSpec(type="UInt16"), "reference": FieldSpec(type="UInt8")}
    )
