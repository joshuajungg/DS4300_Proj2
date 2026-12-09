"""Clean the raw landmarks extract into the Iceberg table clean.landmarks.

    sh transform/run.sh clean_landmarks.py

Reads the newest s3://p2-lake/raw/landmarks/<date_loaded>/landmarks.csv (from extract/extract.py),
gives every column a type, trims text, adds neighbourhood_key, and flags repeated landmarks.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lower, to_date, to_timestamp, when

from common import add_neighbourhood_key, flag_duplicates, latest_raw, strip_whitespace, write_table

SOURCE = "s3a://p2-lake/raw/landmarks/*/landmarks.csv"
RAW_COLUMNS = [
    "unique_id", "neighborhood", "common_name", "status", "areas_under_jurisdiction", "petitioner",
    "study_report", "display_", "demolished", "date_designated_1", "created_user", "created_date",
    "last_edited_user", "last_edited_date", "shape_length", "shape_area", "shape_wkt",
]
# Read everything as text; each column's type is set on purpose below instead of guessed.
SCHEMA = ", ".join(f"{c} STRING" for c in RAW_COLUMNS)
# e.g. 6/26/2007 4:00:00 and 11/18/2026 21:15:06
DATETIME_FORMAT = "M/d/yyyy H:mm:ss"


def yes_no(name):
    """'Yes' -> true, 'No' -> false, blank -> NULL."""
    value = lower(strip_whitespace(name))
    return when(value == "yes", True).when(value == "no", False)


def main():
    spark = SparkSession.builder.appName("clean-landmarks").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    raw = latest_raw(
        spark.read.schema(SCHEMA)
        .option("header", "true")
        # Some areas_under_jurisdiction values have line breaks inside the quotes.
        .option("multiLine", "true")
        # Postgres writes a quote inside a value as "" rather than \".
        .option("escape", '"')
        .csv(SOURCE)
    )

    typed = raw.select(
        # Stored as 132.000000000000000; 22 landmarks have no id.
        col("unique_id").cast("double").cast("int").alias("unique_id"),
        strip_whitespace("common_name").alias("common_name"),
        strip_whitespace("neighborhood").alias("neighborhood"),
        strip_whitespace("status").alias("status"),
        strip_whitespace("areas_under_jurisdiction").alias("areas_under_jurisdiction"),
        strip_whitespace("petitioner").alias("petitioner"),
        strip_whitespace("study_report").alias("study_report"),
        yes_no("display_").alias("displayed"),
        yes_no("demolished").alias("demolished"),
        # A designation happens on a day; the time part carries no meaning.
        to_date(strip_whitespace("date_designated_1"), DATETIME_FORMAT).alias("date_designated"),
        strip_whitespace("created_user").alias("created_user"),
        to_timestamp(strip_whitespace("created_date"), DATETIME_FORMAT).alias("created_date"),
        strip_whitespace("last_edited_user").alias("last_edited_user"),
        to_timestamp(strip_whitespace("last_edited_date"), DATETIME_FORMAT).alias("last_edited_date"),
        col("shape_length").cast("double").alias("shape_length"),
        col("shape_area").cast("double").alias("shape_area"),
        strip_whitespace("shape_wkt").alias("shape_wkt"),
        "date_loaded",
    )
    keyed = add_neighbourhood_key(typed, "neighborhood")

    # A landmark mapped as two shapes appears twice (Blackstone Block Street Network). Keep both
    # rows so no shape is lost, but flag the extra one so landmark counts can skip it.
    # The row that has a shape_wkt is kept as the main one.
    landmarks, exact_copies = flag_duplicates(
        keyed,
        keys=["common_name", "neighbourhood_key"],
        order_by=[col("shape_wkt").isNull(), "unique_id", col("shape_area").desc()],
    )

    print(f"raw rows read: {raw.count()}")
    print(f"exact duplicate rows removed: {exact_copies}")
    print(f"rows flagged is_duplicate: {landmarks.filter(col('is_duplicate')).count()}")
    write_table(landmarks, "landmarks")

    spark.stop()


if __name__ == "__main__":
    main()
