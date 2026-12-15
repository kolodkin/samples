"""The report tasks: training (train/validation/test metrics), inference (class
share, WorldCover check) and the page that holds both. Counts, means, groupings
and joins run in ClickHouse; Python only lays out markdown and HTML. Each report
is a one-cell job-scoped Object; ``eurosat-scenes.sh`` copies ``report_html`` out."""

from aaiclick import ORIENT_DICT, create_object_from_value
from aaiclick.data.models import Computed
from aaiclick.data.object import Object
from aaiclick.orchestration import task

from .constants import CLASS_GROUP, CLASS_NAMES, CLIP_MODEL, EXAMPLES_PER_CLASS, GROUPS, SPLITS, WORLDCOVER_GROUP
from .page import render_page

_PERCENT = "printf('%.1f%%', {} * 100)"


async def _class_names(key: str) -> Object:
    """A ten-row lookup Object: ``key`` (label id) → ``class`` (class name)."""
    return await create_object_from_value({key: list(range(len(CLASS_NAMES))), "class": CLASS_NAMES})


def _f1(precision: str, recall: str) -> Computed:
    return Computed("Float64", f"if({precision} + {recall} = 0, 0, 2 * {precision} * {recall} / ({precision} + {recall}))")


def _matrix(counts: dict[str, list], row_key: str, col_key: str, names: list[str]) -> str:
    """A markdown confusion matrix from ``counts`` rows (``row_key``, ``col_key``, ``n``); rows are the truth."""
    grid = {(r, c): n for r, c, n in zip(counts[row_key], counts[col_key], counts["n"])}
    keys = range(len(names)) if isinstance(counts[row_key][0], int) else names
    lines = ["| truth \\ predicted | " + " | ".join(names) + " |", "|---" * (len(names) + 1) + "|"]
    for key, name in zip(keys, names):
        lines.append(f"| {name} | " + " | ".join(str(grid.get((key, k), 0)) for k in keys) + " |")
    return "\n".join(lines)


async def _save(name: str, lines: list[str]) -> Object:
    return await create_object_from_value({"markdown": ["\n".join(lines)]}, name=name, scope="job")


@task
async def report_training(predictions: Object, model: Object) -> Object:
    """Accuracy and macro-F1 per split; per-class precision, recall and F1; test confusion matrix."""
    correct = predictions.with_columns({"correct": Computed("UInt8", "predicted = label")})
    # Recall: share of a class's tiles predicted right. Precision: share of a class's predictions that are right.
    recall = await correct.group_by("split", "label").agg({"filename": "count", "correct": "mean"})
    precision = (await correct.group_by("split", "predicted").agg({"correct": "mean"})).rename(
        {"predicted": "label", "correct": "class_precision"}
    )
    per_class = (await recall.join(precision, on=["split", "label"], how="left")).with_columns(
        {"p": Computed("Float64", "ifNull(class_precision, 0)")}
    )
    per_class = await per_class.with_columns({"f1": _f1("p", "correct")}).copy()
    accuracy = await correct.group_by("split").agg({"filename": "count", "correct": "mean"})
    macro = await per_class.group_by("split").agg({"f1": "mean"})
    summary = await (await accuracy.join(macro, on="split")).data(orient=ORIENT_DICT)
    by_split = dict(zip(summary["split"], zip(summary["filename"], summary["correct"], summary["f1"])))
    c = (await model.data(orient=ORIENT_DICT))["c"][0]

    lines = ["## Training and evaluation", ""]
    lines += [
        f"- Model: {CLIP_MODEL} image vectors + logistic regression, C = {c:g} (best validation macro-F1)",
        f"- Train − test accuracy gap: {(by_split['train'][1] - by_split['test'][1]) * 100:+.1f} points",
        "",
        "| split | tiles | accuracy | macro-F1 |",
        "|---|---|---|---|",
    ]
    lines += [f"| {s.title()} | {n:,} | {acc:.1%} | {f1:.3f} |" for s, (n, acc, f1) in ((s, by_split[s]) for s in SPLITS)]

    named = await per_class.join(await _class_names("label"), on="label")
    shaped = named.with_columns(
        {
            "precision": Computed("String", _PERCENT.format("p")),
            "recall": Computed("String", _PERCENT.format("correct")),
            "F1": Computed("String", "printf('%.3f', f1)"),
        }
    )
    for split in SPLITS:
        table = shaped.view(where=f"split = '{split}'", order_by="label")
        lines += ["", f"### {split.title()} per class", ""]
        lines.append(await table[["class", "filename", "precision", "recall", "F1"]].rename({"filename": "tiles"}).markdown())

    test = correct.view(where="split = 'test'")
    counts = await (await test.group_by("label", "predicted").agg({"filename": "count"})).rename({"filename": "n"}).data(
        orient=ORIENT_DICT
    )
    lines += ["", "### Confusion matrix (test)", "", _matrix(counts, "label", "predicted", CLASS_NAMES)]
    confused = sorted(
        ((n, CLASS_NAMES[t], CLASS_NAMES[p]) for t, p, n in zip(counts["label"], counts["predicted"], counts["n"]) if t != p),
        reverse=True,
    )[:5]
    lines += ["", "### Top confused pairs (test)", ""]
    lines += [f"- {t} → {p}: {n}" for n, t, p in confused] or ["- None."]
    return await _save("training_report", lines)


def _group_of_predicted() -> Computed:
    groups = ", ".join(f"'{g}'" for g in CLASS_GROUP)
    return Computed("String", f"arrayElement([{groups}], predicted + 1)")


def _group_of_reference() -> Computed:
    cases = ", ".join(f"reference = {code}, '{group}'" for code, group in WORLDCOVER_GROUP.items())
    return Computed("String", f"multiIf({cases}, 'other')")


@task
async def report_inference(scene_predictions: Object, scenes: Object, tiles: Object) -> Object:
    """Class share per scene and the ESA WorldCover check."""
    listed = (await scenes.data(orient=ORIENT_DICT))["scene"]
    total = await scene_predictions["row"].count().data()
    mean_confidence = await scene_predictions["confidence"].mean().data()
    lines = ["## Inference on Sentinel-2 scenes", ""]
    skipped = await tiles["row"].count().data() - total
    lines += [
        f"- Scenes: {', '.join(listed)}",
        f"- Classified tiles: {total:,} (skipped {skipped:,} with no-data pixels)",
        f"- Mean confidence: {mean_confidence:.3f}",
    ]

    per_scene = await scene_predictions.group_by("scene").agg({"row": "count"})
    shares = await scene_predictions.group_by("scene", "predicted").agg({"row": "count", "confidence": "mean"})
    shares = await (await shares.join(per_scene.rename({"row": "scene_tiles"}), on="scene")).join(
        await _class_names("predicted"), on="predicted"
    )
    shaped = shares.with_columns(
        {
            "share": Computed("String", _PERCENT.format("row / scene_tiles")),
            "mean confidence": Computed("String", "printf('%.3f', confidence)"),
        }
    )
    lines += ["", "### Class share", ""]
    lines.append(
        await shaped[["scene", "class", "row", "share", "mean confidence"]]
        .rename({"row": "tiles"})
        .view(order_by="scene, tiles DESC")
        .markdown()
    )

    grouped = scene_predictions.with_columns({"predicted_group": _group_of_predicted(), "reference_group": _group_of_reference()})
    checked = grouped.view(where="reference_group != 'other'").with_columns(
        {"agree": Computed("UInt8", "predicted_group = reference_group")}
    )
    n_checked = await checked["row"].count().data()
    lines += ["", "### WorldCover check", ""]
    lines += [
        "Predicted classes grouped into ESA WorldCover 2021 groups and compared with the majority WorldCover class "
        "under each tile. WorldCover is 2021, the scenes are newer: some disagreement is real change.",
        "",
        f"- Tiles under other WorldCover classes (shrub, bare, snow, wetland, mangroves, moss, no data): {total - n_checked:,}",
    ]
    if n_checked:
        agreement = await checked["agree"].mean().data()
        lines.append(f"- Agreement on {n_checked:,} tiles: {agreement:.1%}")
        recall = (await checked.group_by("reference_group").agg({"row": "count", "agree": "mean"})).rename(
            {"reference_group": "group", "row": "tiles", "agree": "r"}
        )
        precision = (await checked.group_by("predicted_group").agg({"agree": "mean"})).rename(
            {"predicted_group": "group", "agree": "class_precision"}
        )
        table = (await recall.join(precision, on="group", how="left")).with_columns(
            {"p": Computed("Float64", "ifNull(class_precision, 0)")}
        )
        table = table.with_columns(
            {
                "precision": Computed("String", _PERCENT.format("p")),
                "recall": Computed("String", _PERCENT.format("r")),
            }
        )
        lines += ["", await table[["group", "tiles", "precision", "recall"]].view(order_by="tiles DESC").markdown()]
        counts = await (
            await checked.group_by("reference_group", "predicted_group").agg({"row": "count"})
        ).rename({"row": "n"}).data(orient=ORIENT_DICT)
        lines += ["", _matrix(counts, "reference_group", "predicted_group", list(GROUPS))]
    return await _save("inference_report", lines)


@task
async def render_report(training: Object, inference: Object, scene_predictions: Object, scenes: Object) -> Object:
    """The HTML page: both reports, the first scene's land-cover map and up to
    four example tiles per predicted class, saved as the one-cell ``report_html``."""
    first = (await scenes.data(orient=ORIENT_DICT))["scene"][0]
    scene_map = await scene_predictions[["row", "col", "predicted"]].view(where=f"scene = '{first}'").data(
        orient=ORIENT_DICT, limit=None
    )
    examples = await scene_predictions[["predicted", "confidence", "png_b64"]].view(
        where="png_b64 != ''", order_by="cityHash64(scene, row, col)", limit=(EXAMPLES_PER_CLASS, "predicted")
    ).data(orient=ORIENT_DICT)
    page = render_page(
        training=(await training.data(orient=ORIENT_DICT))["markdown"][0],
        inference=(await inference.data(orient=ORIENT_DICT))["markdown"][0],
        scene_map=scene_map,
        examples=examples,
    )
    return await create_object_from_value({"html": [page]}, name="report_html", scope="job")
