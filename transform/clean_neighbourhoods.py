"""Clean the raw neighbourhoods extract into two Iceberg tables.

    sh transform/run.sh clean_neighbourhoods.py

clean.neighbourhoods                  one row per neighbourhood: name, group, shape size, neighbourhood_key
clean.neighbourhood_boundary_points   child table: one row per corner of a neighbourhood's boundary

The raw file (from extract/extract.py) is one GeoJSON feature per line:
    {"type": "Feature",
     "properties": {"neighbourhood": "Allston", "neighbourhood_group": null},
     "geometry": {"type": "MultiPolygon", "coordinates": [[[[-71.12, 42.27], ...]]]}}
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, flatten, posexplode, size

from common import add_neighbourhood_key, flag_duplicates, latest_raw, strip_whitespace, write_table

SOURCE = "s3a://p2-lake/raw/neighbourhoods/*/neighbourhoods.jsonl"
# MultiPolygon coordinates nest four deep: polygons > rings > points > [longitude, latitude].
SCHEMA = (
    "type STRING, "
    "properties STRUCT<neighbourhood: STRING, neighbourhood_group: STRING>, "
    "geometry STRUCT<type: STRING, coordinates: ARRAY<ARRAY<ARRAY<ARRAY<DOUBLE>>>>>"
)


def main():
    spark = SparkSession.builder.appName("clean-neighbourhoods").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    raw = latest_raw(spark.read.schema(SCHEMA).json(SOURCE))

    # Flatten: nested properties and geometry fields become plain columns.
    flat = raw.select(
        strip_whitespace("properties.neighbourhood").alias("neighbourhood"),
        # Empty for every Boston neighbourhood, kept so the table matches the source.
        strip_whitespace("properties.neighbourhood_group").alias("neighbourhood_group"),
        col("geometry.type").alias("geometry_type"),
        size("geometry.coordinates").alias("polygon_count"),
        size(flatten(flatten("geometry.coordinates"))).alias("point_count"),
        col("geometry.coordinates").alias("coordinates"),
        "date_loaded",
    )
    keyed = add_neighbourhood_key(flat, "neighbourhood")

    # Two features for the same neighbourhood would make joins on neighbourhood_key match twice.
    # The larger shape is kept as the main one.
    neighbourhoods, exact_copies = flag_duplicates(
        keyed, keys=["neighbourhood_key"], order_by=[col("point_count").desc()]
    )

    # Explode: one row per point, numbered so the shapes can be rebuilt in order. Ring 0 of a
    # polygon is its outer edge and any later rings are holes. Each ring ends on its starting
    # point, so that repeated point is part of the shape, not a duplicate.
    points = (
        neighbourhoods.filter(~col("is_duplicate"))
        .select("neighbourhood_key", "date_loaded", posexplode("coordinates").alias("polygon_index", "polygon"))
        .select("*", posexplode("polygon").alias("ring_index", "ring"))
        .select("*", posexplode("ring").alias("point_index", "point"))
        .select(
            "neighbourhood_key",
            "polygon_index",
            "ring_index",
            "point_index",
            col("point")[0].alias("longitude"),
            col("point")[1].alias("latitude"),
            "date_loaded",
        )
    )

    print(f"raw documents read: {raw.count()}")
    print(f"exact duplicate documents removed: {exact_copies}")
    print(f"rows flagged is_duplicate: {neighbourhoods.filter(col('is_duplicate')).count()}")
    write_table(neighbourhoods.drop("coordinates"), "neighbourhoods")
    write_table(points, "neighbourhood_boundary_points")

    spark.stop()


if __name__ == "__main__":
    main()
