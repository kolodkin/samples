#!/usr/bin/env bash
# IMDb Dataset Builder — distributed mode: ClickHouse + PostgreSQL servers at
# AAICLICK_CH_URL / AAICLICK_SQL_URL (provisioned locally by
# claudeai/setup_aaiclick when nothing answers there), with a worker executing
# the tasks.
#
# Writes out/imdb_report.md and out/imdb_curated.parquet, both copied out of the
# job's objects. PUBLISH_HF=true (with HF_TOKEN) uploads the Parquet to the
# Hugging Face dataset HF_REPO_ID.
#
# Usage: ./imdb-dataset-builder.sh [--set KEY=VALUE ...]
#   e.g. ./imdb-dataset-builder.sh --set limit=500000
set -euo pipefail
cd "$(dirname "$0")"
PYTHON="${PYTHON:-uv run python}"

export AAICLICK_SQL_URL="${AAICLICK_SQL_URL:-postgresql+asyncpg://aaiclick:secret@localhost:5432/aaiclick}"
export AAICLICK_CH_URL="${AAICLICK_CH_URL:-clickhouse://default:benchmark@localhost:8123/default}"
HF_REPO_ID="${HF_REPO_ID:-aaiclick/imdb-wikipedia-enriched}"
if [ "${PUBLISH_HF:-false}" = "true" ]; then : "${HF_TOKEN:?PUBLISH_HF=true requires HF_TOKEN}"; fi
../claudeai/setup_aaiclick

$PYTHON -m aaiclick background start & BG_PID=$!
$PYTHON -m aaiclick execution-worker start & WORKER_PID=$!
trap 'kill $WORKER_PID $BG_PID 2>/dev/null || true; wait 2>/dev/null || true' EXIT

$PYTHON -m aaiclick run-job imdb_dataset_builder.imdb_dataset_pipeline --progress "$@"
mkdir -p out
$PYTHON -m aaiclick data export imdb_report --scope job:imdb_dataset_pipeline > out/imdb_report.md
$PYTHON -m aaiclick data export imdb_curated --scope job:imdb_dataset_pipeline -o out/imdb_curated.parquet
printf '\n### Dataset Report\n\n'
cat out/imdb_report.md

if [ "${PUBLISH_HF:-false}" = "true" ]; then
  $PYTHON -m huggingface_hub.cli.hf upload "$HF_REPO_ID" out/imdb_curated.parquet data/imdb_curated.parquet --repo-type dataset
fi
