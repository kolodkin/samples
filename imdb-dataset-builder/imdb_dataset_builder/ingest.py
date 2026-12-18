"""Ingest tasks: load IMDb title.basics, profile it, filter to movies."""

from aaiclick import ORIENT_DICT, create_object_from_url
from aaiclick.data.models import ColumnInfo, Computed
from aaiclick.data.object import Object
from aaiclick.orchestration import task

from .constants import IMDB_COLUMNS, IMDB_URL
from .models import RawProfile


@task
async def load_raw_data(limit: int | None = None) -> Object:
    """
    Load IMDb title.basics dataset from official URL.

    Data flows directly into ClickHouse via the url() table function —
    no Python memory used for the bulk data. The gzip TSV is streamed
    and parsed natively by ClickHouse.

    All columns are loaded as String because ClickHouse TSVWithNames
    format treats \\N as a literal string, not NULL.

    Args:
        limit: Optional row limit for fast demos. Set to None for full ~12.6M rows.
    """
    # Force all columns as String — TSV \N values must remain as the
    # literal string r"\N", not be cast to NULL or int by type inference.
    all_string = {col: ColumnInfo("String") for col in IMDB_COLUMNS}
    return await create_object_from_url(
        url=IMDB_URL,
        columns=IMDB_COLUMNS,
        format="TSVWithNames",
        limit=limit,
        column_types=all_string,
    )


@task
async def profile_raw(raw: Object) -> RawProfile:
    """
    Profile the raw dataset: title type breakdown, adult content rate.

    Uses count_if for a single-scan count of total rows and adult titles.
    All aggregations run inside ClickHouse — Python only receives the
    small summary dict.
    """
    counts_obj = await raw.count_if(
        {
            "total": "1",
            "adult_count": "isAdult = '1'",
        }
    )
    counts = await counts_obj.data()
    total = counts["total"]
    adult_count = counts["adult_count"]

    type_obj = await raw.group_by("titleType").agg({"tconst": "count"})
    type_data = await type_obj.data(orient=ORIENT_DICT)
    type_counts = dict(zip(type_data["titleType"], type_data["tconst"], strict=False))

    return RawProfile(
        total_titles=total,
        by_type=type_counts,
        adult_count=adult_count,
        adult_pct=(adult_count / total * 100) if total > 0 else 0.0,
    )


@task
async def filter_movies(raw: Object) -> Object:
    """
    Filter to non-adult movies with known genres and start year, and convert
    ``genres`` from a comma-separated ``String`` into a native ``Array(String)``.

    All filter conditions push down as SQL WHERE clauses — ClickHouse
    executes them as a single filtered SELECT. The genres conversion uses
    a Computed column with ``splitByChar(',', genres)``; downstream tasks
    can then use first-class array operators (``has``, ``arrayJoin``, ...).
    """
    with_arr = (
        raw.where("titleType = 'movie'")
        .where("isAdult = '0'")
        .where(r"genres != '\N'")
        .where(r"startYear != '\N'")
        .with_columns({"genres_array": Computed("Array(String)", "splitByChar(',', genres)")})
    )
    # Project to drop the original String genres, materialize so the
    # new schema has only genres_array, then rename to the public name.
    projected = with_arr[
        [
            "tconst",
            "titleType",
            "primaryTitle",
            "originalTitle",
            "isAdult",
            "startYear",
            "endYear",
            "runtimeMinutes",
            "genres_array",
        ]
    ]
    materialized = await projected.copy()
    return await materialized.rename({"genres_array": "genres"}).copy()
