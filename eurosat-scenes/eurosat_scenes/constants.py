"""Constants for the EuroSAT scenes example."""

from typing import Literal

Split = Literal["train", "validation", "test"]
SPLITS: list[Split] = ["train", "validation", "test"]

# EuroSAT RGB on Hugging Face — the three splits together are the whole dataset (27,000 tiles).
SPLIT_URLS: dict[Split, str] = {
    split: f"https://huggingface.co/api/datasets/blanchon/EuroSAT_RGB/parquet/default/{split}/0.parquet"
    for split in SPLITS
}

# Hugging Face redirects twice (resolve URL, then a CDN) before serving the file.
REDIRECTS: dict[str, str | int] = {"max_http_get_redirects": 10}

# Label order as stored in the dataset's Parquet metadata.
CLASS_NAMES = [
    "Annual Crop",
    "Forest",
    "Herbaceous Vegetation",
    "Highway",
    "Industrial Buildings",
    "Pasture",
    "Permanent Crop",
    "Residential Buildings",
    "River",
    "SeaLake",
]

# Map and example-sheet colour per class, in CLASS_NAMES order.
CLASS_COLORS: list[tuple[int, int, int]] = [
    (230, 200, 60),  # Annual Crop
    (20, 110, 40),  # Forest
    (140, 200, 90),  # Herbaceous Vegetation
    (90, 90, 90),  # Highway
    (200, 60, 160),  # Industrial Buildings
    (190, 230, 130),  # Pasture
    (180, 120, 50),  # Permanent Crop
    (220, 50, 40),  # Residential Buildings
    (60, 140, 230),  # River
    (20, 60, 160),  # SeaLake
]

CLIP_MODEL = "openai/clip-vit-base-patch32"
EMBED_BATCH_SIZE = 128

# Pasture, the smallest class, in each split: every class can give exactly n tiles.
MAX_TRAIN_PER_CLASS = 1195
MAX_EVAL_PER_CLASS = 396  # test split; validation's smallest is 409

MAX_SCENES = 20
MAX_CHUNKS = 32

# Inverse regularization strengths tried (alpha = 1 / C); the best validation macro-F1 wins.
C_GRID = [1.0, 10.0, 100.0, 1000.0]

STAC_URL = "https://earth-search.aws.element84.com/v1/search"
STAC_COLLECTION = "sentinel-2-l2a"

# A scene's 10 m true-colour image is 10,980 px square: 171 whole 64 px tiles per side.
TILE = 64
GRID = 171

EXAMPLES_PER_CLASS = 4

WORLDCOVER_URL = "https://esa-worldcover.s3.eu-central-1.amazonaws.com/v200/2021/map"

# EuroSAT class → WorldCover group, and WorldCover class code → group.
Group = Literal["trees", "cropland", "grassland", "built-up", "water"]
GROUPS: list[Group] = ["trees", "cropland", "grassland", "built-up", "water"]
CLASS_GROUP: list[Group] = [
    "cropland",  # Annual Crop
    "trees",  # Forest
    "grassland",  # Herbaceous Vegetation
    "built-up",  # Highway
    "built-up",  # Industrial Buildings
    "grassland",  # Pasture
    "cropland",  # Permanent Crop
    "built-up",  # Residential Buildings
    "water",  # River
    "water",  # SeaLake
]
WORLDCOVER_GROUP: dict[int, Group] = {10: "trees", 40: "cropland", 30: "grassland", 50: "built-up", 80: "water"}
