IMDb Dataset Builder
---

Large-scale data curation pipeline that loads IMDb title.basics (~10M rows) from the official dataset URL, profiles raw data, filters to quality movies (1950+, 40–300 min runtime, non-adult), normalizes genres via explode, enriches each title with Wikipedia plot text via Wikidata `P345` title resolution plus an `AggregatingMergeTree` merge against the Hugging Face `wikimedia/wikipedia` Parquet dump, and saves the curated dataset and a markdown report as job-scoped objects, which the runner copies to `out/` with `aaiclick data export`. It runs on a distributed backend (ClickHouse server + PostgreSQL orchestration), which the runner provisions through `claudeai/setup_aaiclick` — a backend already answering at `AAICLICK_CH_URL` / `AAICLICK_SQL_URL` is detected and reused, so pointing those at an existing cluster skips provisioning entirely. It can also be run from the GitHub UI via the `imdb-dataset-builder` workflow (manual dispatch, databases provided as service containers).

```bash
# Full dataset (~12.6M rows, default)
./imdb-dataset-builder.sh

# Quick sample (500k rows)
./imdb-dataset-builder.sh --set limit=500000

# Against an already-running cluster (probed, not provisioned)
AAICLICK_CH_URL=... AAICLICK_SQL_URL=... ./imdb-dataset-builder.sh --set limit=500000
```

Publishing is opt-in. Set `PUBLISH_HF=true` with `HF_TOKEN` to upload `out/imdb_curated.parquet` to the Hugging Face dataset `HF_REPO_ID` after the run — it requires the token, so the runner fails fast if it is unset. Pass `--set publish_airtable=true` with `AIRTABLE_API_KEY` + `AIRTABLE_BASE_ID` (table defaults to `IMDB`) to publish a ~200-row stratified-by-genre showcase sample to Airtable.
