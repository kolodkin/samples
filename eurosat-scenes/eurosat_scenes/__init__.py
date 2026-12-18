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

from typing import Literal

from aaiclick.data.object import Object
from aaiclick.orchestration import job, task

from .inference import classify_part, find_scenes, select_tiles
from .report import render_report, report_inference, report_training
from .scenes import Limits, validate
from .training import embed_part, evaluate, load_dataset, select_samples, train


@task
async def collect(parts: list[Object | None], name: str) -> Object:
    """All chunks' rows in one job-scoped Object; a chunk with no rows returns ``None``."""
    present = [p for p in parts if p is not None]
    if not present:
        raise ValueError(f"No rows for {name}: every sampled tile was empty or outside the scene's data")
    if len(present) == 1:
        return await present[0].copy(name=name, scope="job")
    return await present[0].concat(*present[1:], name=name, scope="job")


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
