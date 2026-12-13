"""``python -m eurosat_scenes <out_dir>``: turn the CSVs ``eurosat-scenes.sh``
exported from the cluster into one self-contained ``<out_dir>/report.html``."""

import base64
import csv
import io
import os
import sys

import jinja2
import markdown
from PIL import Image

from .constants import CLASS_COLORS, CLASS_NAMES, EXAMPLES_PER_CLASS, GRID

# The map is one pixel per tile; scaled up so a 171 px scene is readable.
MAP_SCALE = 4
UNCLASSIFIED = (128, 128, 128)

csv.field_size_limit(sys.maxsize)  # markdown reports and base64 PNGs are long cells


def _rows(out_dir: str, name: str) -> list[dict[str, str]]:
    with open(os.path.join(out_dir, f"{name}.csv"), newline="") as f:
        return list(csv.DictReader(f))


def _html(out_dir: str, name: str) -> str:
    return markdown.markdown(_rows(out_dir, name)[0]["markdown"], extensions=["tables"])


def _scene_map(rows: list[dict[str, str]]) -> str:
    """The first scene's classified tiles as a base64 PNG, one coloured pixel per tile, gray elsewhere."""
    image = Image.new("RGB", (GRID, GRID), UNCLASSIFIED)
    for r in rows:
        image.putpixel((int(r["col"]), int(r["row"])), CLASS_COLORS[int(r["predicted"])])
    buffer = io.BytesIO()
    image.resize((GRID * MAP_SCALE, GRID * MAP_SCALE), Image.NEAREST).save(buffer, format="PNG")
    return base64.b64encode(buffer.getvalue()).decode()


def render(out_dir: str) -> str:
    """Write ``out_dir/report.html`` from the exported CSVs; return its path."""
    examples: list[list[dict[str, str]]] = [[] for _ in CLASS_NAMES]
    for r in _rows(out_dir, "examples"):
        examples[int(r["predicted"])].append(r)
    template = jinja2.Environment(
        loader=jinja2.PackageLoader("eurosat_scenes", "."), autoescape=jinja2.select_autoescape(["j2"])
    ).get_template("report.html.j2")
    page = template.render(
        training=_html(out_dir, "training_report"),
        inference=_html(out_dir, "inference_report"),
        scene_map=_scene_map(_rows(out_dir, "scene_map")),
        classes=[
            {"name": name, "color": "rgb{}".format(CLASS_COLORS[i]), "examples": examples[i][:EXAMPLES_PER_CLASS]}
            for i, name in enumerate(CLASS_NAMES)
        ],
    )
    path = os.path.join(out_dir, "report.html")
    with open(path, "w") as f:
        f.write(page)
    return path


if __name__ == "__main__":
    print(render(sys.argv[1]))
