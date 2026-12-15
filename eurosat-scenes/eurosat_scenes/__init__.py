"""
EuroSAT Scenes - Land-Cover Classification of whole Sentinel-2 scenes

Trains on EuroSAT and classifies Sentinel-2 scene tiles, each step where it
runs best: ClickHouse loads, samples and scores; Python embeds with CLIP and
fits logistic regression. Run on k3s, every task is a Pod.

- Training phase: EuroSAT train/validation/test samples, CLIP vectors in
  ``chunks`` parallel tasks, logistic regression with ``C`` picked on
  validation macro-F1, predictions for all three splits.
- Inference phase: least cloudy L2A scenes from Earth Search, a hash sample of
  64x64 tiles, read straight from the scene's COG in ``chunks`` parallel
  tasks, scored with the stored model and checked against ESA WorldCover.

Usage (k3s + the official aaiclick Helm chart):
    ./eurosat-scenes.sh --set infer_tiles=all --set scenes=2
"""

import base64
import io
import json
import os
import time
import urllib.request
from collections import defaultdict
from typing import Literal

import numpy as np
import rasterio
import torch
from PIL import Image
from rasterio.warp import transform_bounds
from rasterio.windows import Window, from_bounds
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import f1_score
from transformers import CLIPModel, CLIPProcessor

from aaiclick import ORIENT_DICT, create_object_from_url, create_object_from_value
from aaiclick.data.models import Computed, FieldSpec
from aaiclick.data.object import Object
from aaiclick.orchestration import GlobalCache, job, task

from .constants import (
    C_GRID,
    CLIP_MODEL,
    EMBED_BATCH_SIZE,
    EXAMPLES_PER_CLASS,
    GRID,
    REDIRECTS,
    SPLIT_URLS,
    SPLITS,
    STAC_URL,
    TILE,
)
from .report import render_report, report_inference, report_training
from .scenes import Limits, has_nodata, parse_scenes, search_body, validate, worldcover_url

# The sample tables keep these columns only: the PNG bytes stay in ``dataset``.
_ID_COLUMNS = ["filename", "label", "split"]

# Few, large range reads per COG instead of a directory listing and per-block requests.
_GDAL_ENV = {"GDAL_CACHEMAX": 512, "GDAL_DISABLE_READDIR_ON_OPEN": "EMPTY_DIR", "GDAL_HTTP_MULTIRANGE": "YES"}


def _share_cores(chunks: int) -> None:
    """Give torch this task's share of the node's cores.

    shortcut: assumes the ``chunks`` Pods share one node; on a multi-node
    cluster read the Pod's CPU limit instead.
    """
    torch.set_num_threads(max(1, (os.cpu_count() or 1) // chunks))


def _load_clip(cache: GlobalCache) -> tuple[CLIPModel, CLIPProcessor]:
    model = CLIPModel.from_pretrained(CLIP_MODEL, cache_dir=cache.path).eval()
    return model, CLIPProcessor.from_pretrained(CLIP_MODEL, cache_dir=cache.path)


def _image_vectors(model: CLIPModel, processor: CLIPProcessor, images: list[Image.Image]) -> np.ndarray:
    """L2-normalized CLIP image vectors, one row per image."""
    vectors = []
    for i in range(0, len(images), EMBED_BATCH_SIZE):
        with torch.no_grad():
            out = model.get_image_features(**processor(images=images[i : i + EMBED_BATCH_SIZE], return_tensors="pt"))
        # Newer transformers wrap the projected embedding in an output object.
        feats = out if isinstance(out, torch.Tensor) else out.pooler_output
        vectors.append(torch.nn.functional.normalize(feats, dim=-1).numpy())
    return np.concatenate(vectors)


async def _classifier(model: Object) -> LogisticRegression:
    """The stored model as a scikit-learn estimator: its classes and weights are all it is."""
    stored = await model.data(orient=ORIENT_DICT)
    classifier = LogisticRegression()
    classifier.classes_ = np.array(stored["label"])
    classifier.coef_, classifier.intercept_ = np.array(stored["weights"]), np.array(stored["bias"])
    return classifier


def _png_b64(image: Image.Image) -> str:
    buffer = io.BytesIO()
    image.save(buffer, format="PNG")
    return base64.b64encode(buffer.getvalue()).decode()


async def _concat(parts: list[Object | None], name: str) -> Object:
    """Concat the non-empty parts into the job-scoped ``name``; a chunk with no rows returns ``None``."""
    present = [p for p in parts if p is not None]
    if not present:
        raise ValueError(f"No rows for {name}: every sampled tile was empty or outside the scene's data")
    if len(present) == 1:
        return await present[0].copy(name=name, scope="job")
    return await present[0].concat(*present[1:], name=name, scope="job")


# =============================================================================
# Training phase
# =============================================================================


@task
async def load_dataset() -> Object:
    """All three EuroSAT splits from Hugging Face in one ``dataset`` Object, tagged with ``split``."""
    parts = []
    for split, url in SPLIT_URLS.items():
        loaded = await create_object_from_url(
            url=url, columns=["image", "label", "filename"], format="Parquet", ch_settings=REDIRECTS
        )
        parts.append(loaded.with_columns({"split": Computed("String", f"'{split}'")}))
    return await parts[0].concat(*parts[1:], name="dataset", scope="job")


@task
async def select_samples(dataset: Object, train_limit: int | None, eval_limit: int | None) -> Object:
    """Hash-ordered ``LIMIT n BY label`` per split: train from train, eval from validation and test."""
    views = []
    for split in SPLITS:
        n = train_limit if split == "train" else eval_limit
        views.append(
            dataset[_ID_COLUMNS].view(
                where=f"split = '{split}'",
                order_by="cityHash64(filename)",
                limit=None if n is None else (n, "label"),
            )
        )
    return await views[0].concat(*views[1:], name="samples", scope="job")


@task
async def embed_part(
    dataset: Object, samples: Object, chunk: int, chunks: int, cache: GlobalCache = GlobalCache("clip")
) -> Object | None:
    """CLIP vectors for this chunk's share (``cityHash64(filename) % chunks``) of the sampled tiles."""
    _share_cores(chunks)
    tiles = (
        dataset.with_isin("filename", samples["filename"], alias="sampled")
        .view(where=f"sampled = 1 AND cityHash64(filename) % {chunks} = {chunk}")
        .with_columns({"png_b64": Computed("String", "base64Encode(image.bytes)")})
    )
    rows = await tiles[["filename", "split", "label", "png_b64"]].data(orient=ORIENT_DICT, limit=None)
    pngs = rows.pop("png_b64")
    if not pngs:
        return None
    model, processor = _load_clip(cache)
    started = time.perf_counter()
    images = [Image.open(io.BytesIO(base64.b64decode(b))).convert("RGB") for b in pngs]
    rows["embedding"] = _image_vectors(model, processor, images).tolist()
    print(f"Embedded {len(pngs):,} tiles in {time.perf_counter() - started:.0f}s (chunk {chunk + 1}/{chunks})")
    return await create_object_from_value(rows, fields={"embedding": FieldSpec(type="Float32")})


@task
async def collect(parts: list[Object | None], name: str) -> Object:
    """All chunks' rows in one job-scoped Object."""
    return await _concat(parts, name)


@task
async def train(vectors: Object) -> Object:
    """Fit logistic regression for each ``C`` in ``C_GRID``; keep the best validation macro-F1.

    Stored as one row per class (``label``, ``weights``, ``bias``, ``c``) in the
    job-scoped ``model``, so any worker that reaches ClickHouse can score with it.
    """
    rows = await vectors[["split", "label", "embedding"]].data(orient=ORIENT_DICT, limit=None)
    split, labels = np.array(rows["split"]), np.array(rows["label"])
    embeddings = np.array(rows["embedding"], dtype=np.float32)
    fit_on, check_on = split == "train", split == "validation"

    best, best_c, best_f1 = None, 0.0, -1.0
    for c in C_GRID:
        classifier = LogisticRegression(max_iter=3000, alpha=1 / c).fit(embeddings[fit_on], labels[fit_on])
        f1 = f1_score(labels[check_on], classifier.predict(embeddings[check_on]), average="macro")
        print(f"C={c}: validation macro-F1 {f1:.3f}")
        if f1 > best_f1:
            best, best_c, best_f1 = classifier, c, f1
    model = {
        "label": best.classes_.tolist(),
        "weights": best.coef_.tolist(),
        "bias": best.intercept_.tolist(),
        "c": [best_c] * len(best.classes_),
    }
    return await create_object_from_value(model, name="model", scope="job")


@task
async def evaluate(vectors: Object, model: Object) -> Object:
    """Score every sampled tile of all three splits with the stored model: the job-scoped ``predictions``."""
    classifier = await _classifier(model)
    rows = await vectors[["filename", "split", "label", "embedding"]].data(orient=ORIENT_DICT, limit=None)
    proba = classifier.predict_proba(np.array(rows.pop("embedding"), dtype=np.float32))
    rows["predicted"] = classifier.classes_[proba.argmax(1)].tolist()
    rows["confidence"] = proba.max(1).round(4).tolist()
    return await create_object_from_value(rows, name="predictions", scope="job")


# =============================================================================
# Inference phase
# =============================================================================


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
        embedded = _image_vectors(clip, processor, [image for _, image in batch])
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
    _share_cores(chunks)
    mine = tiles.view(where=f"cityHash64(scene, row, col) % {chunks} = {chunk}", order_by="cityHash64(scene, row, col)")
    rows = await mine.data(orient=ORIENT_DICT, limit=None)
    if not rows["scene"]:
        return None

    by_scene: dict[str, list[int]] = defaultdict(list)
    for i, scene in enumerate(rows["scene"]):
        by_scene[scene].append(i)
    clip, processor = _load_clip(cache)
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
    classifier = await _classifier(model)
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


# =============================================================================
# Job Definition
# =============================================================================


@job("eurosat_scenes")
def eurosat_scenes_pipeline(
    train_per_class: int | Literal["all"] = 50,
    eval_per_class: int | Literal["all"] = 50,
    infer_tiles: int | Literal["all"] = 2000,
    scenes: int = 1,
    chunks: int = 4,
    bbox: list[float] = [4.7, 52.2, 5.1, 52.5],  # noqa: B006 - a job param default, never mutated
    dates: str = "2025-06-01/2025-08-31",
    max_cloud: float = 10,
):
    """
    EuroSAT Scenes Pipeline.

    Training phase: ``train_per_class`` train-split tiles per class and
    ``eval_per_class`` validation and test tiles per class (``"all"`` for every
    one), CLIP-embedded in ``chunks`` parallel tasks; logistic regression with
    ``C`` picked on validation macro-F1.

    Inference phase: the ``scenes`` least cloudy Sentinel-2 L2A scenes over
    ``bbox`` in ``dates`` (``start/end``) with cloud cover below ``max_cloud``
    percent; ``infer_tiles`` of their 64x64 tiles (``"all"`` for every one)
    classified in ``chunks`` parallel tasks and checked against ESA WorldCover.

    Params are checked here, in the job's entry task, so a bad value fails in
    seconds rather than after the downloads.
    """
    limits: Limits = validate(train_per_class, eval_per_class, infer_tiles, scenes, chunks)
    dataset = load_dataset()
    samples = select_samples(dataset=dataset, train_limit=limits.train, eval_limit=limits.eval)
    parts = [embed_part(dataset=dataset, samples=samples, chunk=i, chunks=chunks) for i in range(chunks)]
    vectors = collect(parts=parts, name="vectors")
    model = train(vectors=vectors)
    predictions = evaluate(vectors=vectors, model=model)

    found = find_scenes(bbox=bbox, dates=dates, max_cloud=max_cloud, scenes=scenes)
    tiles = select_tiles(scenes=found, infer_limit=limits.infer)
    classified = [classify_part(tiles=tiles, model=model, chunk=i, chunks=chunks) for i in range(chunks)]
    scene_predictions = collect(parts=classified, name="scene_predictions")
    return render_report(
        training=report_training(predictions=predictions, model=model),
        inference=report_inference(scene_predictions=scene_predictions, scenes=found, tiles=tiles),
        scene_predictions=scene_predictions,
        scenes=found,
    )
