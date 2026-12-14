"""Step 5: join the three clean datasets on neighbourhood_key and report what fails to join.

    sh transform/run.sh build_curated.py
"""

from math import cos, radians

from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import abs as abs_, coalesce, col, count, expr, lead, lit, posexplode, round as round_, sum as sum_, when

CURATED = "curated"
CURATED_WAREHOUSE = f"s3://p2-lake/warehouse/{CURATED}"

# Turning longitude/latitude degrees into kilometres around Boston (latitude about 42.32).
KM_PER_DEG_LON = 111.320 * cos(radians(42.32))
KM_PER_DEG_LAT = 110.574


def report(label, df, name_col):
    """Print how many rows failed to join, and which neighbourhood names they belong to."""
    names = sorted({r[0] for r in df.select(name_col).distinct().collect()})
    print(f"  {label}: {df.count()} rows {names}")


def neighbourhood_area_km2(polygons):
    """Area of each neighbourhood in km², from its polygons (shoelace formula).

    Each polygon's ordered points are unpacked here only for the calculation. Ring 0 of each
    polygon is the outer edge and adds area; later rings are holes and subtract it.
    """
    points = (
        polygons.select("neighbourhood_key", "polygon_index", posexplode("rings").alias("ring_index", "ring"))
        .select("*", posexplode("ring").alias("point_index", "point"))
        .select(
            "neighbourhood_key", "polygon_index", "ring_index", "point_index",
            col("point")[0].alias("longitude"), col("point")[1].alias("latitude"),
        )
    )
    ring = Window.partitionBy("neighbourhood_key", "polygon_index", "ring_index").orderBy("point_index")
    x = col("longitude") * KM_PER_DEG_LON
    y = col("latitude") * KM_PER_DEG_LAT
    edges = points.select(
        "neighbourhood_key", "polygon_index", "ring_index",
        (x * lead(y).over(ring) - lead(x).over(ring) * y).alias("cross"),
    )
    rings = edges.groupBy("neighbourhood_key", "polygon_index", "ring_index").agg(
        (abs_(sum_("cross")) / 2).alias("ring_area")
    )
    signed = when(col("ring_index") == 0, col("ring_area")).otherwise(-col("ring_area"))
    return rings.groupBy("neighbourhood_key").agg(sum_(signed).alias("area_km2"))


def write_curated(spark, df, table):
    """Replace curated.<table> with df, at its own S3 location (safe to rerun)."""
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {CURATED} LOCATION '{CURATED_WAREHOUSE}'")
    df.createOrReplaceTempView("to_write")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {CURATED}.{table}
        USING iceberg
        LOCATION '{CURATED_WAREHOUSE}/{table}'
        AS SELECT * FROM to_write
    """)
    print(f"{CURATED}.{table}: {spark.table(f'{CURATED}.{table}').count()} rows")


def main():
    spark = SparkSession.builder.appName("build-curated").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    listings = spark.table("clean.listings")
    # Flagged duplicates (Blackstone Block's second shape) would count a landmark twice.
    landmarks = spark.table("clean.landmarks").filter(~col("is_duplicate"))
    neighbourhoods = spark.table("clean.neighbourhoods").filter(~col("is_duplicate"))

    # Bullet 1: join the three datasets on the normalized key.
    # The neighbourhoods table is the hub: listings and landmarks each join to it.
    listings_joined = listings.join(neighbourhoods.select("neighbourhood_key"), "neighbourhood_key", "inner")
    landmarks_joined = landmarks.join(neighbourhoods.select("neighbourhood_key"), "neighbourhood_key", "inner")
    print(f"listings joined to a neighbourhood: {listings_joined.count()} of {listings.count()}")
    print(f"landmarks joined to a neighbourhood: {landmarks_joined.count()} of {landmarks.count()}")

    # Bullet 2: count the rows on each side that fail to join.
    print("\nRows that failed to join:")
    keys = neighbourhoods.select("neighbourhood_key")
    report("listings with no matching neighbourhood",
           listings.join(keys, "neighbourhood_key", "left_anti"), "neighbourhood")
    report("neighbourhoods with no listings",
           neighbourhoods.join(listings.select("neighbourhood_key"), "neighbourhood_key", "left_anti"), "neighbourhood")
    report("landmarks with no matching neighbourhood",
           landmarks.join(keys, "neighbourhood_key", "left_anti"), "neighborhood")
    report("neighbourhoods with no landmarks",
           neighbourhoods.join(landmarks.select("neighbourhood_key"), "neighbourhood_key", "left_anti"), "neighbourhood")

    # Bullet 3: one curated table that answers both business questions.
    area = neighbourhood_area_km2(spark.table("clean.neighbourhood_polygons"))

    listing_stats = listings.groupBy("neighbourhood_key").agg(
        count("*").alias("listing_count"),
        expr("percentile(price, 0.5)").alias("median_price"),
        # Proven demand: at least one review in the last 12 months.
        count(when(col("number_of_reviews_ltm") >= 1, True)).alias("active_listing_count"),
        expr("percentile(CASE WHEN number_of_reviews_ltm >= 1 THEN price END, 0.5)").alias("median_price_active"),
    )
    landmark_stats = landmarks.groupBy("neighbourhood_key").agg(count("*").alias("landmark_count"))

    summary = (
        neighbourhoods.select("neighbourhood_key", "neighbourhood")
        .join(area, "neighbourhood_key", "left")
        .join(listing_stats, "neighbourhood_key", "left")
        .join(landmark_stats, "neighbourhood_key", "left")
        .select(
            "neighbourhood_key",
            "neighbourhood",
            round_("area_km2", 3).alias("area_km2"),
            coalesce("landmark_count", lit(0)).alias("landmark_count"),
            round_(coalesce("landmark_count", lit(0)) / col("area_km2"), 3).alias("landmarks_per_km2"),
            coalesce("listing_count", lit(0)).alias("listing_count"),
            round_("median_price", 2).cast("decimal(10,2)").alias("median_price"),
            coalesce("active_listing_count", lit(0)).alias("active_listing_count"),
            round_("median_price_active", 2).cast("decimal(10,2)").alias("median_price_active"),
        )
    )

    print(f"\ntotal area of all neighbourhoods: {summary.agg(sum_('area_km2')).first()[0]:.1f} km²")
    summary.orderBy(col("landmarks_per_km2").desc()).show(30, truncate=False)
    write_curated(spark, summary, "neighbourhood_summary")

    spark.stop()


if __name__ == "__main__":
    main()
