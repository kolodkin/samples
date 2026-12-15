"""render_page: the two reports, map and examples become one self-contained HTML page."""

import base64
import io
import re

from PIL import Image

from eurosat_scenes.constants import CLASS_NAMES
from eurosat_scenes.page import render_page


def _png_b64(color: tuple[int, int, int]) -> str:
    buffer = io.BytesIO()
    Image.new("RGB", (64, 64), color).save(buffer, format="PNG")
    return base64.b64encode(buffer.getvalue()).decode()


def test_render_page():
    page = render_page(
        training="## Training\n\n| a | b |\n|---|---|\n| 1 | 2 |\n",
        inference="## Inference\n\n- Scene: S2X",
        scene_map={"row": [0, 5], "col": [0, 7], "predicted": [1, 8]},
        examples={
            "predicted": [1, 1, 8],
            "confidence": [0.91, 0.8, 0.99],
            "png_b64": [_png_b64((0, 255, 0)), _png_b64((0, 200, 0)), _png_b64((0, 0, 255))],
        },
    )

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
