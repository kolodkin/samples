EuroSAT Scenes — Technical Notes
---

# Pipeline

| Stage               | Where it runs | What it does                                                                                 |
|---------------------|---------------|----------------------------------------------------------------------------------------------|
| `load_dataset`      | ClickHouse    | Reads the three EuroSAT Parquet splits via `url()`, tags each row with its `split`           |
| `select_samples`    | ClickHouse    | Hash-ordered `LIMIT n BY label` per split                                                    |
| `embed_part`        | Python (CPU)  | CLIP ViT-B/32 vectors for its chunk of the sampled tiles                                     |
| `train`             | Python (CPU)  | Logistic regression for each `C` in 1–1,000; keeps the best validation macro-F1             |
| `evaluate`          | Python (CPU)  | Predicts every sampled train, validation and test tile                                       |
| `report_training`   | ClickHouse    | Accuracy, macro-F1, per-class precision / recall / F1, confusion matrix                      |
| `find_scenes`       | Python        | Earth Search STAC query: least cloudy L2A scenes under 10% no-data                           |
| `select_tiles`      | ClickHouse    | 171×171 tile grid per scene, hash sample of `infer_tiles`                                    |
| `classify_part`     | Python (CPU)  | Windowed COG reads, CLIP, the stored model; WorldCover class under each tile                 |
| `report_inference`  | ClickHouse    | Class share per scene, WorldCover agreement                                                  |
| `render_report`     | Python        | Both reports, the first scene's map and example tiles as one HTML page                       |

Each report is a one-cell job-scoped Object (one `String` column, one row). `render_report` builds
the page from `eurosat_scenes/report.html.j2`, images embedded as base64, and saves it the same way
as `report_html`; `eurosat-scenes.sh` copies that cell to `out/report.html` with
`aaiclick data export`, which writes a one-cell `String` object as raw bytes, so the host needs no Python.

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
  second — as many as fit: each task Pod requests 1 CPU and 1 GiB (aaiclick's
  default), so a 4-core node runs 3 and the rest wait Pending. The worker
  stops claiming at 10 Pending per job and claims more as Pods finish;
  `eurosat-scenes.sh` raises the worker's Pending timeout to 2 h so queued
  chunks are not failed.
- CLIP weights download once into the cache volume; every Pod after the first
  reads them from disk.
- On one k3s node the Pods share its cores: each embed/classify task sets
  torch to cores ÷ `chunks` threads, or `chunks` Pods each start one thread
  per core and run several times slower (measured in eurosat_landcover).
- More nodes or larger `chunks` speed up only the two fan-out stages.

# Tiles straight from the COG

Sentinel-2's 10 m true-colour image (`TCI`) is a 10,980 px Cloud-Optimized GeoTIFF. Each tile is a
64×64 `rasterio` window read over HTTP range requests; a chunk reads its tiles in row order, so the
GDAL block cache serves neighbours. No scene is downloaded whole. Tiles with a pixel that is 0 in
all three bands lie outside the swath and are skipped: CLIP calls black squares SeaLake.

# WorldCover check

Scenes have no labels. ESA WorldCover 2021 (10 m, public COGs) gives a reference: the majority
WorldCover class under each tile's footprint, read from the 3° file under the tile's centre.

| Group     | EuroSAT classes                    | WorldCover class   |
|-----------|------------------------------------|--------------------|
| trees     | Forest                             | 10 Tree cover      |
| cropland  | Annual Crop, Permanent Crop        | 40 Cropland        |
| grassland | Herbaceous Vegetation, Pasture     | 30 Grassland       |
| built-up  | Highway, Industrial, Residential   | 50 Built-up        |
| water     | River, SeaLake                     | 80 Permanent water |

Tiles under other WorldCover classes are counted and left out of the metrics. Expect the scene
agreement to sit well below the EuroSAT test accuracy:

- EuroSAT tiles come from L1C imagery with their own brightness scaling; the scenes are L2A
  true colour, so the classifier sees a shifted colour distribution.
- A 640 m tile is often mixed; EuroSAT tiles were picked to be one class.
- WorldCover is 2021; the scenes are newer.

# Cost

The first Pod downloads ~600 MB of CLIP weights into the chart's cache volume and ~175 MB of
EuroSAT Parquet; a scene costs its tiles' COG reads only. Embedding is the slow step: about
10–15 tiles/s per core on CPU.
