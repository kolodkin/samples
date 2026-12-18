"""Curation tasks: quality checks, genre balance and the clean dataset."""

from aaiclick import cast
from aaiclick.data.object import Object
from aaiclick.orchestration import task

from .models import QualityIssues


@task
async def detect_quality_issues(movies: Object, year_from: int = 1950) -> QualityIssues:
    """
    Detect data quality issues in the movie subset.

    Uses a single count_if pass for missing runtime, then adds typed
    Computed columns to count runtime range and year violations.
    All counting is done inside ClickHouse.
    """
    total = await movies["tconst"].count().data()

    # Single-scan count for missing runtime
    missing_obj = await movies.count_if(r"runtimeMinutes = '\N'")
    missing_runtime = await missing_obj.data()

    # Add typed columns to count range violations
    typed = movies.with_columns(
        {
            "year_int": cast("startYear", "UInt32"),
            "runtime_int": cast("runtimeMinutes", "UInt32"),
        }
    )

    range_counts = await typed.count_if(
        {
            "short_runtime": r"runtimeMinutes != '\N' AND toUInt32OrNull(runtimeMinutes) < 40",
            "long_runtime": r"runtimeMinutes != '\N' AND toUInt32OrNull(runtimeMinutes) > 300",
            "pre_year": f"toUInt32OrNull(startYear) < {year_from}",
        }
    )
    range_data = await range_counts.data()

    return QualityIssues(
        total_movies=total,
        missing_runtime=missing_runtime,
        missing_runtime_pct=(missing_runtime / total * 100) if total > 0 else 0.0,
        short_runtime=range_data["short_runtime"],
        long_runtime=range_data["long_runtime"],
        year_from=year_from,
        pre_year=range_data["pre_year"],
        pre_year_pct=(range_data["pre_year"] / total * 100) if total > 0 else 0.0,
    )


@task
async def normalize_genres(movies: Object) -> Object:
    """
    Explode the ``genres`` array into one row per genre.

    ``filter_movies`` already converts ``genres`` to ``Array(String)``,
    so this task is a single ``explode`` on the existing array column.
    """
    exploded = movies.explode("genres")
    return await exploded.copy()


@task
async def analyze_genre_balance(exploded: Object) -> Object:
    """
    Compute genre distribution across all movies.

    Groups by the exploded ``genres`` element, counts titles per genre.
    Returns an Object with ``(genres, tconst_count)`` rows for the report.
    """
    return await exploded.group_by("genres").agg({"tconst": "count"})


@task
async def build_clean_dataset(movies: Object, year_from: int = 1950) -> Object:
    """
    Build the final curated dataset ready for publishing.

    Applies quality filters: removes missing runtime, clips to 40–300 min,
    filters to movies released in ``year_from`` or later, excludes
    Adult-genre movies. Returns the clean
    ``(tconst, primaryTitle, startYear, genres, runtimeMinutes)`` subset.
    """
    typed = movies.with_columns(
        {
            "year_int": cast("startYear", "UInt32"),
            "runtime_int": cast("runtimeMinutes", "UInt32"),
        }
    )
    clean = typed.where(r"runtimeMinutes != '\N'")
    clean = clean.where("runtime_int >= 40")
    clean = clean.where("runtime_int <= 300")
    clean = clean.where(f"year_int >= {year_from}")
    clean = clean.where("has(genres, 'Adult') = 0")
    clean = clean[["tconst", "primaryTitle", "startYear", "genres", "runtimeMinutes"]]
    return await clean.copy(name="clean", scope="job")
