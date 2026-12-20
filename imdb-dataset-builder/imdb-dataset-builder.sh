#!/usr/bin/env bash
# IMDb Dataset Builder — local mode: one `aaiclick local start` process (server +
# workers) on embedded chdb + SQLite; no ClickHouse or PostgreSQL server.
#
# Usage: ./imdb-dataset-builder.sh [--set KEY=VALUE ...]
#   e.g. ./imdb-dataset-builder.sh --set limit=500000
set -euo pipefail
cd "$(dirname "$0")"
PYTHON="${PYTHON:-uv run python}"

unset AAICLICK_CH_URL AAICLICK_SQL_URL
export AAICLICK_REPORT_FILE="tmp/imdb_report.md"
$PYTHON -m aaiclick setup
$PYTHON -m aaiclick local start &
trap 'kill $!; wait' EXIT

$PYTHON -m aaiclick run-job imdb_dataset_builder.imdb_dataset_pipeline --progress "$@"
printf '\n### Dataset Report\n\n'
cat "$AAICLICK_REPORT_FILE"
