"""CLIP image vectors and the stored logistic-regression model, shared by both phases."""

import os

import numpy as np
import torch
from PIL import Image
from sklearn.linear_model import LogisticRegression
from transformers import CLIPModel, CLIPProcessor

from aaiclick import ORIENT_DICT
from aaiclick.data.object import Object
from aaiclick.orchestration import GlobalCache

from .constants import CLIP_MODEL, EMBED_BATCH_SIZE


def share_cores(chunks: int) -> None:
    """Give torch this task's share of the node's cores.

    shortcut: assumes the ``chunks`` Pods share one node; on a multi-node
    cluster read the Pod's CPU limit instead.
    """
    torch.set_num_threads(max(1, (os.cpu_count() or 1) // chunks))


def load_clip(cache: GlobalCache) -> tuple[CLIPModel, CLIPProcessor]:
    model = CLIPModel.from_pretrained(CLIP_MODEL, cache_dir=cache.path).eval()
    return model, CLIPProcessor.from_pretrained(CLIP_MODEL, cache_dir=cache.path)


def image_vectors(model: CLIPModel, processor: CLIPProcessor, images: list[Image.Image]) -> np.ndarray:
    """L2-normalized CLIP image vectors, one row per image."""
    vectors = []
    for i in range(0, len(images), EMBED_BATCH_SIZE):
        with torch.no_grad():
            out = model.get_image_features(**processor(images=images[i : i + EMBED_BATCH_SIZE], return_tensors="pt"))
        # Newer transformers wrap the projected embedding in an output object.
        feats = out if isinstance(out, torch.Tensor) else out.pooler_output
        vectors.append(torch.nn.functional.normalize(feats, dim=-1).numpy())
    return np.concatenate(vectors)


async def load_classifier(model: Object) -> LogisticRegression:
    """The stored model as a scikit-learn estimator: its classes and weights are all it is."""
    stored = await model.data(orient=ORIENT_DICT)
    classifier = LogisticRegression()
    classifier.classes_ = np.array(stored["label"])
    classifier.coef_, classifier.intercept_ = np.array(stored["weights"]), np.array(stored["bias"])
    return classifier
