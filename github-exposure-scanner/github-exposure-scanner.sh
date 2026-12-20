#!/usr/bin/env bash
# GitHub Exposure Scanner — local mode: one `aaiclick local start` process (server +
# workers) on embedded chdb + SQLite; no ClickHouse or PostgreSQL server.
#
# Usage: ./github-exposure-scanner.sh [--set KEY=VALUE ...]
#   e.g. ./github-exposure-scanner.sh --set 'targets=["octocat/Hello-World"]' --set head_only=true
set -euo pipefail
cd "$(dirname "$0")"
PYTHON="${PYTHON:-uv run python}"

unset AAICLICK_CH_URL AAICLICK_SQL_URL
export AAICLICK_REPORT_FILE="tmp/ghx_report.md"
$PYTHON -m aaiclick setup
$PYTHON -m aaiclick local start &
trap 'kill $!; wait' EXIT

$PYTHON -m aaiclick run-job github_exposure_scanner.exposure_pipeline --progress "$@"
printf '\n### Exposure Report\n\n'
cat "$AAICLICK_REPORT_FILE"
