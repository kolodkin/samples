EuroSAT Scenes on k3s — Design
---

# Intent

A samples project that runs an aaiclick pipeline on Kubernetes, installed with
the official Helm chart (`oci://ghcr.io/kolodkin/charts/aaiclick`). The
pipeline is based on aaiclick's `eurosat_landcover` example, taken to scale:
train on EuroSAT, then classify whole Sentinel-2 scenes, fanned out as task
Pods.

- **Goal**: one `./eurosat-scenes.sh` brings up k3s, installs the chart, runs
  the job and leaves a class-share report plus a land-cover map PNG.
- **Non-goals**: multi-node clusters, registries, `--build` from git,
  drawing every scene.
- **Anti-goal**: a custom aaiclick deployment — the chart is installed as
  published, only `values` are set.

# Approaches

| Option                         | Trade-off                                                   | Picked |
|--------------------------------|-------------------------------------------------------------|--------|
| k3s on the host                | Matches aaiclick's helm CI; Linux + root only               | yes    |
| kind                           | Portable (macOS), but not what aaiclick tests on            | no     |
| Image via `--build` + registry | No local docker build, but needs registry + GitHub App      | no     |
| Image built locally, imported  | `docker save \| k3s ctr images import -`, as in aaiclick CI | yes    |
| Map PNG drawn in a task        | Needs a file out of a Pod (`kubectl cp`, volume path)       | no     |
| Map rows exported, PNG local   | Existing `data query --csv`; Pillow on the host             | yes    |
| Report via worker log lines    | Text only; depends on log prefix format                     | no     |
| Report as one HTML file        | Reports stored as Objects, page built on the host           | yes    |

# Layout

```
eurosat-scenes/
├── eurosat_scenes/
│   ├── __init__.py      # tasks + @job
│   ├── __main__.py      # out/*.csv → out/report.html
│   ├── constants.py
│   ├── report.html.j2   # page layout
│   └── report.py        # report_training, report_inference
├── Dockerfile           # task image: aaiclick:v0.0.32 + this package
├── eurosat-scenes.sh
├── pyproject.toml
├── README.md
└── SPEC.md
```

# Job graph

Two phases, each ending in its own report task; the job returns
`[report_training, report_inference]`.

| Param             | Default                 | Meaning                                                         |
|-------------------|-------------------------|-----------------------------------------------------------------|
| `train_per_class` | `50`                    | Train-split tiles per class (1–1,195), or `"all"` (16,200)      |
| `eval_per_class`  | `50`                    | Validation and test tiles per class (1 to Pasture's count), or `"all"` |
| `infer_tiles`     | `2000`                  | Scene tiles classified, hash sample over all scenes, or `"all"` |
| `scenes`          | `1`                     | Sentinel-2 L2A scenes from Earth Search                         |
| `chunks`          | `4`                     | Parallel embed and classify tasks                               |
| `bbox`            | `[4.7, 52.2, 5.1, 52.5]` (Netherlands) | STAC search box                                  |
| `dates`           | `2025-06-01/2025-08-31` | STAC datetime range                                             |
| `max_cloud`       | `10`                    | Max `eo:cloud_cover`                                            |

## Training phase

- `load_dataset`: the three EuroSAT_RGB Parquet splits, as in eurosat_landcover.
- `select_samples`: hash-ordered `LIMIT n BY label` per split — `train_per_class`
  from train, `eval_per_class` from validation and test; `"all"` drops the limit.
- `embed_part` × `chunks`: CLIP vectors of the sampled tiles.
- `train`: fits logistic regression for each `C` in `[0.1, 1, 10, 100]`, keeps
  the best validation macro-F1, stores the job-scoped `model` (`label`,
  `weights`, `bias`, `c`).
- `report_training` (job-scoped `training_report`, one markdown cell): per split (train, validation, test) accuracy and macro-F1;
  per class precision, recall, F1, tiles; the chosen `C`; train − test accuracy
  gap; test confusion matrix (10×10) and top confused pairs.

## Inference phase

- `find_scenes`: stdlib `urllib` POST to
  `https://earth-search.aws.element84.com/v1/search`, least cloudy first; keeps
  `id` and the `visual` (TCI, 8-bit RGB, 10 m) COG URL.
- `select_tiles`: grid of 64×64 tiles per scene (171×171 = 29,241), sampled by
  `cityHash64(scene, row, col)` order, limit `infer_tiles`.
- `classify_part` × `chunks`: tiles where `cityHash64(scene, row, col) % chunks
  = chunk`, windowed `rasterio` reads in row order (GDAL block cache), CLIP
  from `GlobalCache("clip")`, scored with `model`. Rows: `scene`, `row`, `col`,
  `predicted`, `confidence`, `reference`, `png_b64` — the tile's PNG for the
  part's first 4 tiles per predicted class, empty otherwise.
- `reference`: the majority ESA WorldCover 2021 class (10 m, public COGs at
  `esa-worldcover.s3.eu-central-1.amazonaws.com/v200/2021/map/`) under the
  tile, read with `rasterio` from the tile's bounds in EPSG:4326; the file is
  picked by the tile centre's 3° cell.
- `report_inference` (job-scoped `inference_report`, one markdown cell):
  per-scene and total class share with mean confidence;
  WorldCover agreement (below); job-scoped `scene_map` (first scene: `row`,
  `col`, `predicted`) and
  `examples` (4 per predicted class, hash order: `predicted`, `confidence`,
  `png_b64`).

## WorldCover check

EuroSAT's 10 classes map to 5 WorldCover groups; agreement is measured per
group, on tiles whose reference falls in a group.

| Group     | EuroSAT classes                          | WorldCover classes   |
|-----------|------------------------------------------|----------------------|
| trees     | Forest                                   | 10 Tree cover        |
| cropland  | Annual Crop, Permanent Crop              | 40 Cropland          |
| grassland | Herbaceous Vegetation, Pasture           | 30 Grassland         |
| built-up  | Highway, Industrial, Residential         | 50 Built-up          |
| water     | River, SeaLake                           | 80 Permanent water   |

- Report: overall agreement, per-group precision, recall and tiles, and a
  5×5 predicted-vs-reference table.
- Tiles under other WorldCover classes (shrub, bare, snow, wetland,
  mangroves, moss) are counted and left out of the metrics.
- WorldCover is 2021, scenes are 2025: some disagreement is real change.

# Parallelism

Every task runs as its own Pod; the chart's one worker drives them all at
once. Two fan-outs and one branch overlap:

```
                                  +- embed_part 0 -+
load_dataset -> select_samples ---+- embed_part 1 -+--> collect -> train --+--> report_training
                                  +- embed_part N -+                       |
                                                                           v
                                                  +- classify_part 0 -+
find_scenes -> select_tiles --------------------->+- classify_part 1 -+--> collect -> report_inference
                                                  +- classify_part N -+
```

| Stage             | Fan-out       | Splits by                              | Waits for                             |
|-------------------|---------------|----------------------------------------|---------------------------------------|
| `embed_part`      | `chunks` Pods | `cityHash64(filename) % chunks`        | `select_samples`                      |
| `find_scenes`     | 1 Pod         | —                                      | nothing: runs beside the embed chain  |
| `classify_part`   | `chunks` Pods | `cityHash64(scene, row, col) % chunks` | `train` and `select_tiles`            |
| `report_training` | 1 Pod         | —                                      | `train`: runs beside `classify_part`  |
| everything else   | 1 Pod each    | — (ClickHouse does the work)           | its inputs                            |

- Peak: `chunks` Pods at a time (`embed_part`, then `classify_part`), plus
  the scene search beside the first wave and `report_training` beside the
  second.
- CLIP weights download once into the cache volume; every Pod after the first
  reads them from disk.
- On one k3s node the Pods share its cores: each embed/classify task sets
  torch to cores ÷ `chunks` threads, or `chunks` Pods each start one thread
  per core and run several times slower (measured in eurosat_landcover).
- More nodes or larger `chunks` speed up only the two fan-out stages.

SPEC.md carries this section as written; README names `chunks` only.

# Script

`eurosat-scenes.sh [--set KEY=VALUE ...]`, root on Linux:

1. Install k3s (`get.k3s.io`, traefik off) unless `kubectl` reaches a cluster.
2. `docker build` the task image `eurosat-scenes:local`, import into k3s.
3. `helm upgrade --install aaiclick oci://ghcr.io/kolodkin/charts/aaiclick
   --version 0.0.32 --set devDependencies.enabled=true --set cache.enabled=true
   --set cache.accessModes={ReadWriteOnce} --wait`.
4. `kubectl exec deploy/aaiclick-server --` `register-job
   eurosat_scenes.eurosat_scenes_pipeline --image eurosat-scenes:local`, then
   `run-job eurosat_scenes "$@"`, poll `job get` to COMPLETED/FAILED.
5. Page `data query <name> --scope job:eurosat_scenes --csv` for
   `training_report`, `inference_report`, `scene_map` and `examples` into
   `out/*.csv`.
6. `python -m eurosat_scenes out/` writes `out/report.html` from the Jinja2
   template `eurosat_scenes/report.html.j2`: one self-contained page — both
   markdown reports as HTML (`markdown` package, tables extension), the
   scene map and a 10 × 4 example grid (class name and confidence under
   each tile) embedded as base64 `data:` PNGs. CI uploads it
   as the run's artifact.

# Builder's calls

- Area default: one scene over the Netherlands, mixed crop/urban/water.
- The cluster stays up after the run; `k3s-uninstall.sh` removes it.
- EuroSAT tiles come from L1C, scenes are L2A TCI: the colour shift may cost
  accuracy; SPEC.md says so.
