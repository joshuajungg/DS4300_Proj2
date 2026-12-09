"""Shared pieces for the Step 4 cleaning jobs: the neighbourhood join key, reading raw extracts,
flagging duplicates, and writing Iceberg tables."""

from pyspark.sql import Window
from pyspark.sql.functions import col, input_file_name, lit, lower, max as max_, regexp_extract, regexp_replace
from pyspark.sql.functions import row_number, to_date, translate, when

DATABASE = "clean"
# Floci's Glue rejects CREATE TABLE without a location, so the database and every table get one.
WAREHOUSE = f"s3://p2-lake/warehouse/{DATABASE}"

# Landmark neighbourhood names (after cleanup) that differ from Inside Airbnb's names.
NEIGHBOURHOOD_FIXES = {
    "fenway / kenmore": "fenway",
    "longwood": "longwood medical area",
    "seaport": "south boston waterfront",
    "government center": "downtown",
    "theater district": "downtown",
}

# Accented letters and the plain letter each one becomes (same position in both strings).
ACCENTED = "àáâãäåèéêëìíîïòóôõöùúûüýÿñç"
PLAIN = "aaaaaaeeeeiiiiooooouuuuyync"


def strip_whitespace(name):
    """Trim spaces, tabs and line breaks from both ends of a text column; blank becomes NULL."""
    stripped = regexp_replace(col(name), r"^\s+|\s+$", "")
    return when(stripped != "", stripped)


def add_neighbourhood_key(df, source_col):
    """Add neighbourhood_key, the join key shared by listings, landmarks and neighbourhoods.

    Trimmed, inner whitespace collapsed, lowercase, accents removed, then the landmark
    spellings in NEIGHBOURHOOD_FIXES mapped onto Inside Airbnb's names.
    """
    key = translate(lower(regexp_replace(strip_whitespace(source_col), r"\s+", " ")), ACCENTED, PLAIN)
    return df.withColumn("neighbourhood_key", key).replace(NEIGHBOURHOOD_FIXES, subset=["neighbourhood_key"])


def latest_raw(df):
    """Tag each row with the raw/<dataset>/<date_loaded>/ folder it came from; keep only the newest."""
    df = df.withColumn("date_loaded", to_date(regexp_extract(input_file_name(), r"/(\d{4}-\d{2}-\d{2})/", 1)))
    newest = df.agg(max_("date_loaded")).first()[0]
    return df.filter(col("date_loaded") == lit(newest))


def flag_duplicates(df, keys, order_by):
    """Remove exact copies, then flag every row after the first that repeats `keys`.

    Returns the flagged DataFrame (new column is_duplicate) and how many exact copies were removed.
    """
    deduped = df.dropDuplicates()
    first_wins = Window.partitionBy(*keys).orderBy(*order_by)
    flagged = deduped.withColumn("is_duplicate", row_number().over(first_wins) > 1)
    return flagged, df.count() - deduped.count()


def write_table(df, table):
    """Create clean.<table> at its own S3 location if needed, then replace its rows (safe to rerun)."""
    spark = df.sparkSession
    name = f"{DATABASE}.{table}"
    location = f"{WAREHOUSE}/{table}"
    columns = ", ".join(f"`{f.name}` {f.dataType.simpleString()}" for f in df.schema.fields)
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DATABASE} LOCATION '{WAREHOUSE}'")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {name} ({columns}) USING iceberg LOCATION '{location}'")
    df.writeTo(name).overwrite(lit(True))
    print(f"{name}: {spark.table(name).count()} rows -> {location}")
