"""Step 6: validate the pipeline from raw files to clean tables to the curated table.

    sh transform/run.sh validate.py
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, countDistinct, sum as sum_

from common import latest_raw


def read_raw_csv(spark, dataset):
    """Newest raw/<dataset>/<date>/<dataset>.csv, read the same way the cleaning jobs read it."""
    return latest_raw(
        spark.read.option("header", "true").option("multiLine", "true").option("escape", '"')
        .csv(f"s3a://p2-lake/raw/{dataset}/*/{dataset}.csv")
    )


def main():
    spark = SparkSession.builder.appName("validate").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    # Bullet 1: row counts from raw to clean to curated.
    raw = {
        "listings": read_raw_csv(spark, "listings").count(),
        "landmarks": read_raw_csv(spark, "landmarks").count(),
        "neighbourhoods": latest_raw(spark.read.json("s3a://p2-lake/raw/neighbourhoods/*/neighbourhoods.jsonl")).count(),
    }
    clean = {
        "listings": spark.table("clean.listings").count(),
        "landmarks": spark.table("clean.landmarks").count(),
        "neighbourhoods": spark.table("clean.neighbourhoods").count(),
    }
    usable = {  # clean rows that go into the curated table (flagged duplicates are left out)
        "listings": clean["listings"],
        "landmarks": spark.table("clean.landmarks").filter(~col("is_duplicate")).count(),
        "neighbourhoods": spark.table("clean.neighbourhoods").filter(~col("is_duplicate")).count(),
    }
    # The curated table has one row per neighbourhood; listings and landmarks are counted inside it.
    summary = spark.table("curated.neighbourhood_summary")
    totals = summary.agg(sum_("listing_count"), sum_("landmark_count")).first()
    curated = {
        "listings": totals[0],
        "landmarks": totals[1],
        "neighbourhoods": summary.count(),
    }

    print("Row counts: raw -> clean -> used in curated -> counted in curated.neighbourhood_summary")
    for dataset in raw:
        print(f"  {dataset:15} raw={raw[dataset]:>5}  clean={clean[dataset]:>5}  "
              f"used={usable[dataset]:>5}  curated={curated[dataset]:>5}")

    # Bullet 2: join keys in the curated table are never NULL and unique (one row per neighbourhood).
    keys = summary.agg(
        sum_(col("neighbourhood_key").isNull().cast("int")).alias("null_keys"),
        countDistinct("neighbourhood_key").alias("distinct_keys"),
    ).first()
    rows = summary.count()
    print("\nJoin key check on curated.neighbourhood_summary:")
    print(f"  NULL neighbourhood_key values: {keys['null_keys']} (expected 0) -> "
          f"{'PASS' if keys['null_keys'] == 0 else 'FAIL'}")
    print(f"  distinct keys: {keys['distinct_keys']} of {rows} rows (expected equal) -> "
          f"{'PASS' if keys['distinct_keys'] == rows else 'FAIL'}")

    spark.stop()


if __name__ == "__main__":
    main()
