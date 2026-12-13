# EuroSAT Scenes on k3s Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `samples/eurosat-scenes/` — train and evaluate on EuroSAT, classify Sentinel-2 scene tiles as task Pods on k3s with the official aaiclick Helm chart, and produce one self-contained `out/report.html`.

**Architecture:** One `@job` returning `[report_training, report_inference]`. Task code adapted from aaiclick `v0.0.32:example_projects/eurosat_landcover`. Report tasks store markdown in job-scoped Objects; the script exports them plus `scene_map` and `examples` as CSV and renders a Jinja2 page on the host.

**Tech Stack:** aaiclick 0.0.32, CLIP ViT-B/32 (transformers, CPU torch), scikit-learn, rasterio, Pillow, Jinja2, markdown, k3s, Helm.

**Spec:** `docs/superpowers/specs/2026-12-13-eurosat-scenes-design.md`

## Global Constraints

- Chart `oci://ghcr.io/kolodkin/charts/aaiclick --version 0.0.32`; task image `FROM ghcr.io/kolodkin/aaiclick:v0.0.32`.
- Job name `eurosat_scenes`, function `eurosat_scenes.eurosat_scenes_pipeline`.
- Defaults: `train_per_class=50`, `eval_per_class=50`, `infer_tiles=2000`, `scenes=1`, `chunks=4`, `bbox=[4.7, 52.2, 5.1, 52.5]`, `dates="2025-06-01/2025-08-31"`, `max_cloud=10`.
- `C` grid `[0.1, 1, 10, 100]`, chosen by validation macro-F1.
- Tile = 64×64 window of the scene's `visual` COG; grid 171×171 per scene; 4 examples per predicted class.
- aaiclick conventions: imports at top, NamedTuple over tuples, `Literal` over enums; README per samples convention.

## Review Focus

- STAC search returns fewer than `scenes` items → job fails naming bbox/dates/max_cloud (Task 1 test).
- `infer_tiles` > `scenes × 29,241` → all tiles, no error (Task 2 e2e asserts rows ≤ grid).
- A chunk with no tiles (`infer_tiles < chunks`) → empty part, job completes (Task 2 e2e uses `infer_tiles=3, chunks=4`).
- A class never predicted → precision 0, no crash; fewer than 4 examples for a class → grid cell empty (Task 3 render test).
- Long CSV cells (markdown, base64 PNG) survive `data query --csv` → checked in CI (Task 4).

---

### Task 1: Package skeleton, params and scene search

**Files:** create `eurosat-scenes/{pyproject.toml,pytest.ini,conftest.py}`, `eurosat_scenes/{constants.py,scenes.py}`, `tests/test_scenes.py`.

**Interfaces — produces:** `Scene(NamedTuple): id, href`; `search_body(bbox, dates, max_cloud, scenes) -> dict`; `parse_scenes(response: dict, scenes: int) -> list[Scene]` (`ValueError` naming `bbox` when too few); `validate(train_per_class, eval_per_class, infer_tiles, scenes, chunks) -> Limits(train, eval, infer)` with `None` = all; constants `GRID`, `TILE`, `STAC_URL`, `C_GRID`, `EXAMPLES_PER_CLASS`, `CLASS_NAMES`, `CLASS_COLORS`, `CLIP_MODEL`, `SPLIT_URLS`, `REDIRECTS`, `EMBED_BATCH_SIZE`, per-split per-class maxima.

- [ ] Tests: body fields (`sentinel-2-l2a`, cloud `lt`, sort asc, `limit`); parse canned response; too-few raises; `validate` parametrized valid/invalid (bools, 0, over max, `"all"`).
- [ ] Run → FAIL; implement; run → PASS; commit.

### Task 2: Pipeline

**Files:** create `eurosat_scenes/__init__.py`, `tests/test_job.py`.

**Interfaces — produces:** `load_dataset`, `select_samples(dataset, limits) -> Object` (`filename`, `label`, `split`), `embed_part(dataset, samples, chunk, chunks, cache)`, `collect(parts, name)`, `train(vectors) -> Object` (`model`: `label`, `weights`, `bias`, `c`), `evaluate(vectors, model) -> Object` (`predictions`: `filename`, `split`, `label`, `predicted`), `find_scenes`, `select_tiles`, `classify_part(tiles, model, chunk, chunks, cache)` (`scene`, `row`, `col`, `predicted`, `confidence`, `reference`, `png_b64`); `worldcover_url(lon, lat) -> str` and `GROUPS` mapping in `scenes.py` (Task 1 tests: `worldcover_url(4.9, 52.4)` ends `N51E003_Map.tif`, `(-0.5, -0.5)` ends `S03W003_Map.tif`), job returning both reports. Each embed/classify task first calls `torch.set_num_threads(max(1, os.cpu_count() // chunks))` (`shortcut:` one node).

- [ ] Test `test_pipeline_small` (network): `train_per_class=3, eval_per_class=2, infer_tiles=3, chunks=4` → `JOB_COMPLETED`; 3 scene predictions with `0 ≤ row, col < 171`, `reference` a WorldCover code (10–100); examples ≤ 4 per class.
- [ ] Run → FAIL; implement; run → PASS; commit.

### Task 3: Reports and HTML page

**Files:** create `eurosat_scenes/{report.py,report.html.j2,__main__.py}`, `tests/test_render.py`.

**Interfaces — produces:** `report_training(predictions, model, limits) -> None` → job-scoped `training_report` (`markdown`); `report_inference(predictions, …) -> None` → `inference_report` (incl. WorldCover agreement, per-group precision/recall, 5×5 table, count of tiles outside the groups), `scene_map` (`row`, `col`, `predicted`), `examples` (`predicted`, `confidence`, `png_b64`). `render(out_dir: str) -> str` reads `out/*.csv`, writes `out/report.html` (markdown → HTML with tables; map 171×171 ×4 nearest, gray background; 10×4 example grid with class name and confidence; images as `data:image/png;base64`).

- [ ] Tests: render from fixture CSVs → HTML contains both report headings, `<table>`, one map `<img>`, example `<img>` count == fixture rows, a class with no examples still has its row label.
- [ ] e2e test extends `test_pipeline_small`: both report Objects exist and their markdown contains "Test" / "Scene".
- [ ] Run → FAIL; implement; run → PASS; commit.

### Task 4: k3s script, image, docs, CI

**Files:** create `eurosat-scenes/{Dockerfile,eurosat-scenes.sh,README.md,SPEC.md}`, `.github/workflows/eurosat-scenes.yml`.

- Dockerfile: `FROM ghcr.io/kolodkin/aaiclick:v0.0.32`; CPU torch, transformers, scikit-learn, rasterio, pillow; package on `PYTHONPATH`.
- Script: spec "Script" steps 1–6; CSV paging `--limit 1000 --offset N` until a page has only the header.
- CI: `ubuntu-latest`, 60 min, push on `eurosat-scenes/**` + workflow file, `workflow_dispatch`; pytest first; then `sudo -E ./eurosat-scenes.sh --set train_per_class=10 --set eval_per_class=10 --set infer_tiles=200`; upload `out/`; on failure dump pods and worker logs.

- [ ] `bash -n`; README + SPEC.md ("Parallelism" verbatim, L1C vs L2A note); commit; push; watch CI to green, fix and repeat.
- [ ] Delete plan and spec, commit, push.
