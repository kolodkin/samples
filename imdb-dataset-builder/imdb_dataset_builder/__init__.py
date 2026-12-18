"""
IMDb Dataset Builder - Large-Scale Data Curation Example

Demonstrates aaiclick's data curation capabilities using real IMDb title data
loaded directly from the official IMDb datasets URL:

- URL Data Loading (create_object_from_url, TSVWithNames format)
- String Filtering (titleType, isAdult, missing value detection via \\N)
- Computed Columns (type casting with toUInt32OrNull, array splitting with splitByChar)
- Array Explode (one genre per row from comma-separated strings)
- Group By Aggregations (genre distribution analysis)
- Data Quality Profiling (countIf for missing runtime and out-of-range detection)
- TMDB Plot Enrichment (always on)
  - Static Hugging Face Parquet (HenryWaltson/TMDB-IMDB-Movies-Dataset)
    cross-references IMDb's tconst directly — no SPARQL needed
  - Inner join on tconst via Object.join (clean ⋈ tmdb)
  - Computed alias renames TMDB's `overview` → `plot` for the public schema
- Hugging Face Publishing (opt-in, on the host: imdb-dataset-builder.sh uploads the
  exported Parquet when PUBLISH_HF=true, requires HF_TOKEN)
- Airtable Showcase Publishing (opt-in via publish_airtable=True, also
  requires AIRTABLE_API_KEY + AIRTABLE_BASE_ID; ~200-row sample stratified
  by genre)

Data source: IMDb Non-Commercial Datasets (title.basics)
https://datasets.imdbws.com/title.basics.tsv.gz

License: IMDb Non-Commercial Use — https://developer.imdb.com/non-commercial-datasets/

Usage:
    # With a worker running, run the pipeline and block on its progress
    # (requires PostgreSQL or SQLite orchestration backend):
    python -m aaiclick execution-worker start &
    python -m aaiclick run-job imdb_dataset_builder.imdb_dataset_pipeline \
        --set limit=500000 --progress

    # Or execute the whole DAG in-process against embedded chdb + SQLite, no
    # worker — handy for debugging:
    python -m aaiclick setup
    python -m imdb_dataset_builder --params '{"limit": 500000}'

Environment variables:
    AIRTABLE_API_KEY     — Airtable personal access token (optional, gates upload)
    AIRTABLE_BASE_ID     — Airtable base id, e.g. appXXXXXXXX (optional, gates upload)
    AIRTABLE_TABLE_NAME  — Airtable table name (default "IMDB")
    IMDB_URL             — Override IMDb data URL (useful for local testing)
    IMDB_TMDB_URL        — Override TMDB enrichment Parquet URL
"""

from aaiclick.orchestration import job

from .airtable import publish_to_airtable, sample_for_airtable, validate_airtable_credentials
from .curate import analyze_genre_balance, build_clean_dataset, detect_quality_issues, normalize_genres
from .ingest import filter_movies, load_raw_data, profile_raw
from .report import generate_report
from .tmdb import enrich_with_tmdb, load_tmdb_dump, measure_enrichment


@job("imdb_dataset_builder")
def imdb_dataset_pipeline(
    limit: int | None = None,
    year_from: int = 1950,
    publish_airtable: bool = False,
):
    """
    IMDb Movie Dataset Builder Pipeline.

    Loads IMDb title.basics from the official dataset URL, profiles the raw
    data, filters to quality movies, detects data quality issues, normalizes
    genres, builds a clean curated dataset and generates a markdown report.
    The curated dataset (``imdb_curated``) and the report (``imdb_report``) are
    job-scoped objects; ``imdb-dataset-builder.sh`` copies them out with
    ``aaiclick data export`` and uploads the Parquet to Hugging Face when asked.

    All heavy computation stays inside ClickHouse — Python only orchestrates
    the SQL operations and receives small summary dicts.

    DAG Structure::

        load_raw_data ─┬─► profile_raw
                       └─► filter_movies ─┬─► detect_quality_issues
                                          ├─► normalize_genres ─► analyze_genre_balance
                                          └─► build_clean_dataset ─┬─► load_tmdb_dump ─┐
                                                                   │                   ▼
                                                                   └─► enrich_with_tmdb ─► measure_enrichment

        validate_airtable_credentials ─┬─► sample_for_airtable ─► publish_to_airtable
                                       └────────────────────────►

        All terminal tasks fan in to generate_report.

    Args:
        limit: Optional row limit. Defaults to ``None`` — the full ~12.6M-row
            dataset. Pass a value (e.g. ``500_000``) for a quick sample run.
        year_from: Earliest ``startYear`` to keep in the curated output. Defaults
            to 1950 — older entries have spottier metadata, and pre-1950 titles
            add only ~33k movies (~8%) on top of the 1950 cutoff.
        publish_airtable: Opt in to the Airtable showcase branch. Defaults to
            ``False`` — even with ``AIRTABLE_API_KEY`` / ``AIRTABLE_BASE_ID`` set,
            the Airtable tasks are skipped unless this is explicitly ``True``.

    Environment variables:
        AIRTABLE_API_KEY      — publish a 200-row showcase to Airtable
                                (also requires ``publish_airtable=True``)
        AIRTABLE_BASE_ID      — Airtable base id (required when AIRTABLE_API_KEY is set)
        AIRTABLE_TABLE_NAME   — Airtable table name (default "IMDB")
        IMDB_TMDB_URL         — override TMDB enrichment Parquet URL
    """
    raw = load_raw_data(limit=limit)
    profile = profile_raw(raw=raw)
    movies = filter_movies(raw=raw)

    quality_issues = detect_quality_issues(movies=movies, year_from=year_from)
    exploded = normalize_genres(movies=movies)
    clean = build_clean_dataset(movies=movies, year_from=year_from)
    genre_balance = analyze_genre_balance(exploded=exploded)

    tmdb = load_tmdb_dump(clean=clean)
    plots = enrich_with_tmdb(clean=clean, tmdb=tmdb)
    enrichment_stats = measure_enrichment(clean=clean, plots=plots)

    if publish_airtable:
        airtable_validation = validate_airtable_credentials()
        airtable_sample = sample_for_airtable(plots=plots, genre_balance=genre_balance, validation=airtable_validation)
        airtable_result = publish_to_airtable(sample=airtable_sample, validation=airtable_validation)
    else:
        airtable_result = None

    return generate_report(
        raw=raw,
        movies=movies,
        clean=clean,
        genre_balance=genre_balance,
        plots=plots,
        tmdb=tmdb,
        profile=profile,
        quality_issues=quality_issues,
        enrichment_stats=enrichment_stats,
        airtable_result=airtable_result,
    )


async def main(**kwargs):
    """Register the IMDb dataset builder pipeline job.

    ``**kwargs`` are forwarded to ``imdb_dataset_pipeline`` (e.g. ``limit``,
    ``year_from``), so the inline entry point can pass tuning via ``--params``.
    """
    created_job = await imdb_dataset_pipeline(**kwargs)
    print(f"Registered job: {created_job.name} (ID: {created_job.id})")
    return created_job

