IMDb Dataset Builder
---

Large-scale data curation pipeline that loads IMDb title.basics (~10M rows) from the official dataset URL, profiles raw data, filters to quality movies (1950+, 40–300 min runtime, non-adult), normalizes genres via explode, enriches each title with Wikipedia plot text via Wikidata `P345` title resolution plus an `AggregatingMergeTree` merge against the Hugging Face `wikimedia/wikipedia` Parquet dump, and optionally publishes a curated Parquet dataset to Hugging Face. It runs in local mode: one `aaiclick local start` process on embedded chdb + SQLite, no database server needed. It can also be run from the GitHub UI via the `imdb-dataset-builder` workflow (manual dispatch).

```bash
# Full dataset (~12.6M rows, default)
./imdb-dataset-builder.sh

# Quick sample (500k rows)
./imdb-dataset-builder.sh --set limit=500000
```

Publishing is opt-in. Pass `--set publish_hf=true` with `HF_TOKEN` set to publish the curated dataset to Hugging Face Hub — it requires the token, so the pipeline fails fast if it is unset. Pass `--set publish_airtable=true` with `AIRTABLE_API_KEY` + `AIRTABLE_BASE_ID` (table defaults to `IMDB`) to publish a ~200-row stratified-by-genre showcase sample to Airtable.
