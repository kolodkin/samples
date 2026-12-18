"""Training phase: EuroSAT samples, CLIP vectors, logistic regression, predictions for all splits."""

import base64
import io
import time

import numpy as np
from PIL import Image
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import f1_score

from aaiclick import ORIENT_DICT, create_object_from_url, create_object_from_value
from aaiclick.data.models import Computed, FieldSpec
from aaiclick.data.object import Object
from aaiclick.orchestration import GlobalCache, task

from .constants import C_GRID, REDIRECTS, SPLIT_URLS, SPLITS
from .embed import image_vectors, load_classifier, load_clip, share_cores

# The sample tables keep these columns only: the PNG bytes stay in ``dataset``.
_ID_COLUMNS = ["filename", "label", "split"]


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
    share_cores(chunks)
    tiles = (
        dataset.with_isin("filename", samples["filename"], alias="sampled")
        .view(where=f"sampled = 1 AND cityHash64(filename) % {chunks} = {chunk}")
        .with_columns({"png_b64": Computed("String", "base64Encode(image.bytes)")})
    )
    rows = await tiles[["filename", "split", "label", "png_b64"]].data(orient=ORIENT_DICT, limit=None)
    pngs = rows.pop("png_b64")
    if not pngs:
        return None
    model, processor = load_clip(cache)
    started = time.perf_counter()
    images = [Image.open(io.BytesIO(base64.b64decode(b))).convert("RGB") for b in pngs]
    rows["embedding"] = image_vectors(model, processor, images).tolist()
    print(f"Embedded {len(pngs):,} tiles in {time.perf_counter() - started:.0f}s (chunk {chunk + 1}/{chunks})")
    return await create_object_from_value(rows, fields={"embedding": FieldSpec(type="Float32")})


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
    classifier = await load_classifier(model)
    rows = await vectors[["filename", "split", "label", "embedding"]].data(orient=ORIENT_DICT, limit=None)
    proba = classifier.predict_proba(np.array(rows.pop("embedding"), dtype=np.float32))
    rows["predicted"] = classifier.classes_[proba.argmax(1)].tolist()
    rows["confidence"] = proba.max(1).round(4).tolist()
    return await create_object_from_value(rows, name="predictions", scope="job")
