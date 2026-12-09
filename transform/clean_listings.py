"""Clean the raw listings extract into the Iceberg table clean.listings.

    sh transform/run.sh clean_listings.py

Reads the newest s3://p2-lake/raw/listings/<date_loaded>/listings.csv (from extract/extract.py),
gives every column a type, adds neighbourhood_key, and removes repeated listings.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, regexp_replace, sum as sum_, when

from common import add_neighbourhood_key, latest_raw, strip_whitespace, write_table

SOURCE = "s3a://p2-lake/raw/listings/*/listings.csv"

# Every column's type, set on purpose instead of guessed.
TYPES = {
    "id": "bigint",
    "name": "string",
    "host_id": "bigint",
    "host_profile_id": "string",
    "host_name": "string",
    "neighbourhood_group": "string",
    "neighbourhood": "string",
    "latitude": "double",
    "longitude": "double",
    "room_type": "string",
    "price": "decimal(10,2)",
    "minimum_nights": "int",
    "number_of_reviews": "int",
    "last_review": "date",
    "reviews_per_month": "double",
    "calculated_host_listings_count": "int",
    "availability_365": "int",
    "number_of_reviews_ltm": "int",
    "license": "string",
}
SCHEMA = ", ".join(f"{c} STRING" for c in TYPES)


def converted(name, type_):
    """Column converted to its type. Price may look like "$1,250.00", so strip $ and commas first."""
    value = regexp_replace(col(name), r"[$,]", "") if name == "price" else col(name)
    return value.cast(type_)


def main():
    spark = SparkSession.builder.appName("clean-listings").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    raw = latest_raw(
        spark.read.schema(SCHEMA)
        .option("header", "true")
        # Some listing names have line breaks inside the quotes.
        .option("multiLine", "true")
        # Postgres writes a quote inside a value as "" rather than \".
        .option("escape", '"')
        .csv(SOURCE)
    )

    typed = raw.select(
        *[converted(c, t).alias(c) for c, t in TYPES.items()],
        "date_loaded",
    )

    # A value that was filled in but became NULL after converting means the type is wrong.
    failed = raw.select(
        *[
            sum_(when((strip_whitespace(c).isNotNull()) & converted(c, t).isNull(), 1).otherwise(0)).alias(c)
            for c, t in TYPES.items() if t != "string"
        ]
    ).first().asDict()

    keyed = add_neighbourhood_key(typed, "neighbourhood")

    # Flatten / explode: not needed, listings has no nested fields or lists.

    # A listing appearing twice would be counted twice in neighbourhood counts and prices,
    # so repeats are removed rather than flagged. Each listing is identified by its id.
    listings = keyed.dropDuplicates(["id"])

    rows_read = raw.count()
    print(f"raw rows read: {rows_read}")
    print(f"values that failed to convert: {sum(failed.values())} {failed}")
    print(f"distinct neighbourhood keys: {listings.select('neighbourhood_key').distinct().count()}")
    print(f"duplicate rows removed: {rows_read - listings.count()}")
    write_table(listings, "listings")

    spark.stop()


if __name__ == "__main__":
    main()
