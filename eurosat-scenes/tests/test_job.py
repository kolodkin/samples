"""The whole job in-process (chdb + SQLite) on a tiny sample — needs network
(Hugging Face, Earth Search, the Sentinel-2 and WorldCover COGs)."""

from aaiclick import ORIENT_DICT, open_object
from aaiclick.orchestration.execution.debug import ajob_test
from aaiclick.orchestration.models import JOB_COMPLETED

from eurosat_scenes import eurosat_scenes_pipeline
from eurosat_scenes.constants import EXAMPLES_PER_CLASS, GRID, WORLDCOVER_GROUP


async def test_pipeline_small(orch_ctx):
    # infer_tiles < chunks: at least one classify chunk gets no tiles.
    job = await ajob_test(eurosat_scenes_pipeline, train_per_class=3, eval_per_class=2, infer_tiles=3, chunks=4)
    assert job.status == JOB_COMPLETED, f"Job failed: {job.error}"

    evaluated = await (await open_object("predictions", job_id=job.id)).data(orient=ORIENT_DICT)
    assert sorted(evaluated["split"]).count("train") == 30
    assert sorted(evaluated["split"]).count("test") == 20

    scene = await (await open_object("scene_predictions", job_id=job.id)).data(orient=ORIENT_DICT)
    assert 1 <= len(scene["row"]) <= 3  # tiles with no-data pixels are skipped
    assert all(0 <= v < GRID for v in scene["row"] + scene["col"])
    assert all(0 <= p <= 9 for p in scene["predicted"])
    # WorldCover codes are multiples of 10 (95 mangroves aside), 0 = no data.
    assert all(r in WORLDCOVER_GROUP or r in (0, 20, 60, 70, 90, 95, 100) for r in scene["reference"])
    examples = [p for p, png in zip(scene["predicted"], scene["png_b64"]) if png]
    assert examples, "every predicted class keeps an example"
    assert all(examples.count(p) <= EXAMPLES_PER_CLASS for p in set(examples))

    training = (await (await open_object("training_report", job_id=job.id)).data(orient=ORIENT_DICT))["markdown"][0]
    for heading in ("Train", "Validation", "Test", "Confusion matrix"):
        assert heading in training
    assert "macro-F1" in training and "precision" in training

    inference = (await (await open_object("inference_report", job_id=job.id)).data(orient=ORIENT_DICT))["markdown"][0]
    assert "Class share" in inference and "WorldCover" in inference and "no-data" in inference

    # The job renders the page itself: one String cell the host copies to out/report.html.
    html = await (await open_object("report_html", job_id=job.id)).data(orient=ORIENT_DICT)
    assert len(html["html"]) == 1
    page = html["html"][0]
    assert "<h2>Training" in page and "<h2>Inference" in page
    assert page.count("data:image/png;base64,") == 1 + len([p for p in scene["png_b64"] if p])  # map + examples
