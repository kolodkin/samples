"""The report page: both markdown reports, the first scene's land-cover map and
the example tiles, as one self-contained HTML document (images inlined as base64)."""

import base64
import io

import jinja2
import markdown
from PIL import Image

from .constants import CLASS_COLORS, CLASS_NAMES, EXAMPLES_PER_CLASS, GRID

# The map is one pixel per tile; scaled up so a 171 px scene is readable.
MAP_SCALE = 4
UNCLASSIFIED = (128, 128, 128)


def _scene_map(scene_map: dict[str, list[int]]) -> str:
    """Classified tiles as a base64 PNG, one coloured pixel per tile, gray elsewhere."""
    image = Image.new("RGB", (GRID, GRID), UNCLASSIFIED)
    for row, col, predicted in zip(scene_map["row"], scene_map["col"], scene_map["predicted"]):
        image.putpixel((col, row), CLASS_COLORS[predicted])
    buffer = io.BytesIO()
    image.resize((GRID * MAP_SCALE, GRID * MAP_SCALE), Image.NEAREST).save(buffer, format="PNG")
    return base64.b64encode(buffer.getvalue()).decode()


def render_page(training: str, inference: str, scene_map: dict[str, list[int]], examples: dict[str, list]) -> str:
    """The HTML page from the two markdown reports, ``scene_map`` columns (``row``,
    ``col``, ``predicted``) and ``examples`` columns (``predicted``, ``confidence``, ``png_b64``)."""
    by_class: list[list[dict]] = [[] for _ in CLASS_NAMES]
    for predicted, confidence, png_b64 in zip(examples["predicted"], examples["confidence"], examples["png_b64"]):
        by_class[predicted].append({"confidence": confidence, "png_b64": png_b64})
    template = jinja2.Environment(
        loader=jinja2.PackageLoader("eurosat_scenes", "."), autoescape=jinja2.select_autoescape(["j2"])
    ).get_template("report.html.j2")
    return template.render(
        training=markdown.markdown(training, extensions=["tables"]),
        inference=markdown.markdown(inference, extensions=["tables"]),
        scene_map=_scene_map(scene_map),
        classes=[
            {"name": name, "color": f"rgb{CLASS_COLORS[i]}", "examples": by_class[i][:EXAMPLES_PER_CLASS]}
            for i, name in enumerate(CLASS_NAMES)
        ],
    )
