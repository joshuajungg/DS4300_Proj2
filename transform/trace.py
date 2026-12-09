"""Step 6: follow three records through raw S3 -> clean tables -> curated table.

    sh transform/run.sh trace.py

The source-system stage is shown with psql / mongosh (see the deck); this covers the rest.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count

from common import latest_raw
from validate import read_raw_csv

LISTING_ID = "3781"                 # Harborside-Walk to subway, East Boston
LANDMARK_NAME = "Back Bay Fens"     # neighborhood "Fenway / Kenmore" in the source
NEIGHBOURHOOD = "Fenway"


def stage(title):
    print(f"\n{'=' * 10} {title} {'=' * 10}")


def main():
    spark = SparkSession.builder.appName("trace").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    stage("RAW (S3 raw/ files, every value still text)")
    read_raw_csv(spark, "listings").filter(col("id") == LISTING_ID) \
        .select("id", "name", "neighbourhood", "room_type", "price", "number_of_reviews_ltm", "date_loaded") \
        .show(truncate=False)
    read_raw_csv(spark, "landmarks").filter(col("common_name") == LANDMARK_NAME) \
        .select("unique_id", "common_name", "neighborhood", "status", "date_loaded") \
        .show(truncate=False)
    latest_raw(spark.read.json("s3a://p2-lake/raw/neighbourhoods/*/neighbourhoods.jsonl")) \
        .filter(col("properties.neighbourhood") == NEIGHBOURHOOD) \
        .select("properties.neighbourhood", "properties.neighbourhood_group", "geometry.type", "date_loaded") \
        .show(truncate=False)

    stage("CLEAN (Iceberg tables: typed, neighbourhood_key added)")
    spark.table("clean.listings").filter(col("id") == int(LISTING_ID)) \
        .select("id", "name", "neighbourhood", "neighbourhood_key", "room_type", "price", "number_of_reviews_ltm") \
        .show(truncate=False)
    spark.table("clean.landmarks").filter(col("common_name") == LANDMARK_NAME) \
        .select("unique_id", "common_name", "neighborhood", "neighbourhood_key", "status", "is_duplicate") \
        .show(truncate=False)
    spark.table("clean.neighbourhoods").filter(col("neighbourhood") == NEIGHBOURHOOD) \
        .select("neighbourhood", "neighbourhood_key", "geometry_type", "polygon_count", "point_count", "is_duplicate") \
        .show(truncate=False)
    spark.table("clean.neighbourhood_boundary_points").filter(col("neighbourhood_key") == "fenway") \
        .groupBy("neighbourhood_key").agg(count("*").alias("boundary_points")) \
        .show(truncate=False)

    stage("CURATED (curated.neighbourhood_summary: the rows these records count toward)")
    spark.table("curated.neighbourhood_summary") \
        .filter(col("neighbourhood_key").isin("east boston", "fenway")) \
        .show(truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
