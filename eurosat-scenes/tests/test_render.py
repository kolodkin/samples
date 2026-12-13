"""``python -m eurosat_scenes out/``: the exported CSVs become one self-contained HTML page."""

import base64
import csv
import io
import re

from PIL import Image

from eurosat_scenes.__main__ import render
from eurosat_scenes.constants import CLASS_NAMES


def _write_csv(path, header: list[str], rows: list[list]) -> None:
    with open(path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(header)
        writer.writerows(rows)


def _png_b64(color: tuple[int, int, int]) -> str:
    buffer = io.BytesIO()
    Image.new("RGB", (64, 64), color).save(buffer, format="PNG")
    return base64.b64encode(buffer.getvalue()).decode()


def test_render(tmp_path):
    _write_csv(tmp_path / "training_report.csv", ["markdown"], [["## Training\n\n| a | b |\n|---|---|\n| 1 | 2 |\n"]])
    _write_csv(tmp_path / "inference_report.csv", ["markdown"], [["## Inference\n\n- Scene: S2X"]])
    _write_csv(tmp_path / "scene_map.csv", ["row", "col", "predicted"], [[0, 0, 1], [5, 7, 8]])
    _write_csv(
        tmp_path / "examples.csv",
        ["predicted", "confidence", "png_b64"],
        [[1, 0.91, _png_b64((0, 255, 0))], [1, 0.8, _png_b64((0, 200, 0))], [8, 0.99, _png_b64((0, 0, 255))]],
    )

    page = open(render(str(tmp_path))).read()

    assert "<h2>Training</h2>" in page and "<h2>Inference</h2>" in page
    assert "<table>" in page
    images = re.findall(r'<img [^>]*src="data:image/png;base64,([^"]+)"', page)
    assert len(images) == 1 + 3  # the scene map + one per example
    # Every class gets a row in the example grid, even one with no examples.
    assert all(name in page for name in CLASS_NAMES)
    assert "0.99" in page

    scene_map = Image.open(io.BytesIO(base64.b64decode(images[0])))
    assert scene_map.size == (171 * 4, 171 * 4)
    assert scene_map.getpixel((7 * 4, 5 * 4)) != scene_map.getpixel((100, 100))  # classified vs gray
