# EuroSAT Scenes on k3s Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `samples/eurosat-scenes/` — train on EuroSAT, classify Sentinel-2 scene tiles as task Pods on k3s with the official aaiclick Helm chart, export a sample land-cover map.

**Architecture:** One `@job` (tasks in `eurosat_scenes/__init__.py`, report in `report.py`). Task code is copied from aaiclick `v0.0.32:example_projects/eurosat_landcover` and trimmed (no test-split evaluation). `eurosat-scenes.sh` installs k3s + chart, imports a locally built task image, runs the job via `kubectl exec`, exports `scene_map` and renders the PNG locally.

**Tech Stack:** aaiclick 0.0.32, CLIP ViT-B/32 (transformers, CPU torch), scikit-learn, rasterio, Pillow, k3s, Helm.

**Spec:** `docs/superpowers/specs/2026-12-13-eurosat-scenes-design.md`

## Global Constraints

- Chart `oci://ghcr.io/kolodkin/charts/aaiclick --version 0.0.32`; task image `FROM ghcr.io/kolodkin/aaiclick:v0.0.32`.
- Job name `eurosat_scenes`, function `eurosat_scenes.eurosat_scenes_pipeline`.
- Defaults: `train_per_class=50`, `infer_tiles=2000`, `scenes=1`, `chunks=4`, `bbox=[4.7, 52.2, 5.1, 52.5]`, `dates="2025-06-01/2025-08-31"`, `max_cloud=10`.
- `train_per_class` 1–2,000 or `"all"`; `infer_tiles` ≥ 1 or `"all"`; `scenes` 1–20; `chunks` 1–32.
- Tile = 64×64 px window of the scene's `visual` COG; grid 171×171 per scene.
- Imports at top, NamedTuple over tuples, `Literal` over enums (aaiclick conventions); README per samples convention.

## Review Focus

- STAC search returns fewer than `scenes` items → job fails with a message naming bbox/dates/max_cloud (Task 1 test).
- `infer_tiles` larger than `scenes × 29,241` → treated as all tiles, not an error (Task 2 e2e asserts count ≤ grid).
- A chunk with no tiles (`infer_tiles < chunks`) → empty part, job still completes (Task 2 e2e with `infer_tiles=3, chunks=4`).
- Re-running the script on a live cluster → `helm upgrade --install` and job re-run succeed (Task 4 CI runs the script twice).
- Map export when the first scene has fewer than 1,000 classified tiles → single page, CSV header once (Task 3 test).

---

### Task 1: Package skeleton, params and scene search

**Files:**
- Create: `eurosat-scenes/pyproject.toml`, `eurosat-scenes/pytest.ini`, `eurosat-scenes/conftest.py`, `eurosat-scenes/eurosat_scenes/constants.py`, `eurosat-scenes/eurosat_scenes/scenes.py`
- Test: `eurosat-scenes/tests/test_scenes.py`

**Interfaces:**
- Produces: `class Scene(NamedTuple): id: str; href: str`; `search_body(bbox: list[float], dates: str, max_cloud: float, scenes: int) -> dict`; `parse_scenes(response: dict, scenes: int) -> list[Scene]` (raises `ValueError` mentioning `bbox` when fewer found); `validate(train_per_class, infer_tiles, scenes, chunks) -> tuple[int | None, int | None]` (limits, `None` = all); constants `GRID = 171`, `TILE = 64`, `STAC_URL`, `CLASS_NAMES`, `CLIP_MODEL`, `SPLIT_URLS`, `REDIRECTS`, `EMBED_BATCH_SIZE`.
- pyproject deps: `aaiclick[distributed]==0.0.32`, `pillow`, `scikit-learn`, `torch` (CPU index as in eurosat_landcover), `transformers`, `rasterio`; dev group `pytest`, `pytest-asyncio`.

- [ ] **Step 1: Tests** — `test_search_body` (collection `sentinel-2-l2a`, `query.eo:cloud_cover.lt == max_cloud`, `sortby` cloud cover asc, `limit == scenes`); `test_parse_scenes` (canned 2-feature response → `[Scene(id, assets.visual.href)]`); `test_parse_scenes_too_few` (`pytest.raises(ValueError, match="bbox")`); `test_validate` parametrized: `(50, 2000, 1, 4) → (50, 2000)`, `("all", "all", 1, 4) → (None, None)`, `(2001, …)`, `(0, …)`, `(True, …)`, `(50, 0, …)`, `(50, 10, 21, 4)`, `(50, 10, 1, 33)` raise `ValueError`.
- [ ] **Step 2:** `uv run --group dev pytest tests/test_scenes.py` → FAIL (import error).
- [ ] **Step 3:** Implement `constants.py` and `scenes.py` (stdlib only; no network here).
- [ ] **Step 4:** Same command → PASS.
- [ ] **Step 5:** Commit `eurosat-scenes: params and STAC scene search`.

### Task 2: Pipeline tasks and job

**Files:**
- Create: `eurosat-scenes/eurosat_scenes/__init__.py`
- Test: `eurosat-scenes/tests/test_job.py`

**Interfaces:**
- Consumes: Task 1.
- Produces tasks: `load_dataset() -> Object`, `select_train(dataset, train_per_class: int | None) -> Object`, `embed_part(train_sample, chunk, chunks, cache=GlobalCache("clip")) -> Object`, `collect(parts: list[Object], name: str) -> Object`, `train(vectors) -> Object` (job-scoped `model`: `label`, `weights`, `bias`), `find_scenes(bbox, dates, max_cloud, scenes) -> Object` (`scene`, `href`), `select_tiles(scenes: Object, infer_tiles: int | None) -> Object` (`scene`, `href`, `row`, `col`; order `cityHash64(scene, row, col)`, limit), `classify_part(tiles, model, chunk, chunks, cache) -> Object` (`scene`, `row`, `col`, `predicted`, `confidence`), job `eurosat_scenes_pipeline(train_per_class=50, infer_tiles=2000, scenes=1, chunks=4, bbox=[4.7, 52.2, 5.1, 52.5], dates="2025-06-01/2025-08-31", max_cloud=10)` returning `report(...)` from Task 3.
- Tile grid for `select_tiles`: built in ClickHouse-friendly form via `create_object_from_value` of `scene × range(GRID) × range(GRID)`.
- `classify_part`: reads `row`-ordered tiles of its chunk (`cityHash64(scene, row, col) % chunks = chunk`), opens each scene once with `rasterio.open(href)` under `rasterio.Env(GDAL_CACHEMAX=512)`, `src.read(window=Window(col*64, row*64, 64, 64))` → HWC uint8 → PIL; CLIP + stored `LogisticRegression` as in eurosat_landcover `predict`.
- `embed_part` and `classify_part` call `torch.set_num_threads(max(1, os.cpu_count() // chunks))` first (spec "Parallelism"; `shortcut:` comment — assumes one node).

- [ ] **Step 1: Test** `test_pipeline_small` (network): `ajob_test(await eurosat_scenes_pipeline(train_per_class=3, infer_tiles=3, chunks=4))` → `JOB_COMPLETED`; job-scoped `predictions` has 3 rows, `predicted` in 0–9, `0 ≤ row, col < 171`.
- [ ] **Step 2:** Run → FAIL.
- [ ] **Step 3:** Implement tasks + job (copy `load_dataset`, `_image_vectors`, `embed_part`, `train` from eurosat_landcover; training pools all splits).
- [ ] **Step 4:** Run → PASS.
- [ ] **Step 5:** Commit `eurosat-scenes: pipeline`.

### Task 3: Report, map export and PNG render

**Files:**
- Create: `eurosat-scenes/eurosat_scenes/report.py`, `eurosat-scenes/eurosat_scenes/__main__.py`
- Test: `eurosat-scenes/tests/test_render.py`; extend `tests/test_job.py`

**Interfaces:**
- Produces: `@task report(train_sample, predictions, train_per_class, chunks) -> None` — prints run summary, per-scene and total class share (`class`, `tiles`, `share`, `mean confidence`) via `Object.markdown()`, and copies the first scene's `row`, `col`, `predicted` to job-scoped `scene_map`. `render(csv_path: str, png_path: str) -> None` in `__main__.py`: 171×171 RGB, gray `(128,128,128)` background, `CLASS_COLORS` (10 fixed RGB tuples in `constants.py`), nearest upscale ×4. `python -m eurosat_scenes <csv> <png>`.

- [ ] **Step 1: Tests** — `test_render` writes a 3-row CSV (`row,col,predicted` header), renders, asserts size `(684, 684)`, pixel at `(col*4, row*4)` equals `CLASS_COLORS[predicted]`, an unclassified pixel is gray; `test_pipeline_small` also asserts `scene_map` rows == predictions rows of the first scene.
- [ ] **Step 2:** Run → FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** `uv run --group dev pytest` → all PASS.
- [ ] **Step 5:** Commit `eurosat-scenes: report and map render`.

### Task 4: k3s script, image, docs, CI

**Files:**
- Create: `eurosat-scenes/Dockerfile`, `eurosat-scenes/eurosat-scenes.sh`, `eurosat-scenes/README.md`, `eurosat-scenes/SPEC.md`, `.github/workflows/eurosat-scenes.yml`

**Interfaces:**
- Dockerfile: `FROM ghcr.io/kolodkin/aaiclick:v0.0.32`; `pip install` CPU torch (`--index-url https://download.pytorch.org/whl/cpu`), then `transformers scikit-learn rasterio pillow`; `COPY eurosat_scenes` onto `PYTHONPATH`.
- Script steps exactly as spec "Script"; report = worker log lines prefixed `[task <report id>]` (`kubectl logs deploy/aaiclick-worker`), report id from `task list --job eurosat_scenes --json`; map paged with `data query scene_map --scope job:eurosat_scenes --csv --limit 1000 --offset N` until a page has only the header; `PYTHON="${PYTHON:-uv run python}"` for the render.
- CI: `ubuntu-latest`, `timeout-minutes: 60`, triggers `workflow_dispatch` + push on `eurosat-scenes/**` and the workflow file; `astral-sh/setup-uv`; `sudo -E ./eurosat-scenes.sh --set train_per_class=10 --set infer_tiles=200` run twice; upload `eurosat-scenes/out/` as artifact; dump `kubectl get pods -A` + worker logs on failure.

- [ ] **Step 1:** `bash -n eurosat-scenes.sh`, `docker build` the image here (Docker works locally; k3s does not).
- [ ] **Step 2:** README (samples convention), SPEC.md: the spec's "Parallelism" section verbatim, plus L1C vs L2A colour note and cost.
- [ ] **Step 3:** Commit, push `claude/sleepy-noether-x3ldnj`; watch the workflow run to green; fix and repeat.
- [ ] **Step 4:** Delete this plan and the spec (samples' code + SPEC.md are the record), commit, push.
