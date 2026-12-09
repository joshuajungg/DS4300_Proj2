"""Step 4: clean the raw listings extract and write it as an Iceberg table."""
import unicodedata

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

DATE_LOADED = "2026-12-09"  # the raw/ folder date to read (from Step 3)
RAW_PATH = f"s3a://p2-lake/raw/listings/{DATE_LOADED}/listings.csv"

spark = SparkSession.builder.appName("clean_listings").getOrCreate()

# Bullet 1: read the raw file from S3
raw = (
    spark.read
    .option("header", True)      # first line is column names
    .option("multiLine", True)   # some listing names contain line breaks
    .option("escape", '"')       # quotes inside quoted text are doubled ("")
    .csv(RAW_PATH)
)
print("Rows read from S3:", raw.count())

# Bullet 2: set an explicit data type for every column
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


def converted(c, t):
    """Column c converted to type t. Price may look like "$1,250.00", so strip $ and commas first."""
    value = F.regexp_replace(F.col(c), r"[$,]", "") if c == "price" else F.col(c)
    return value.cast(t)


typed = raw.select(*[converted(c, t).alias(c) for c, t in TYPES.items()])
typed.printSchema()

# Check: a value that was filled in but became empty after converting means the type is wrong
checks = [
    F.sum(F.when((F.trim(F.col(c)) != "") & converted(c, t).isNull(), 1).otherwise(0)).alias(c)
    for c, t in TYPES.items() if t != "string"
]
print("Values that failed to convert (should all be 0):")
for c, failed in raw.select(*checks).first().asDict().items():
    print(f"  {c}: {failed}")

# Bullet 3: flatten nested JSON / explode arrays
# Not needed for listings: every column is a single flat value (no JSON, no lists).

# Bullet 4: normalize the join key
# Same rules in every cleaning script, so keys from different datasets match exactly.
@F.udf("string")
def remove_accents(text):
    if text is None:
        return None
    return "".join(ch for ch in unicodedata.normalize("NFKD", text) if not unicodedata.combining(ch))


def normalize_key(col):
    """Trim, lowercase, remove accents, and collapse repeated spaces."""
    return F.regexp_replace(remove_accents(F.lower(F.trim(col))), r"\s+", " ")


cleaned = typed.withColumn("neighbourhood_key", normalize_key(F.col("neighbourhood")))

print("Distinct neighbourhood keys:", cleaned.select("neighbourhood_key").distinct().count())
cleaned.select("neighbourhood", "neighbourhood_key").distinct().orderBy("neighbourhood_key").show(30, truncate=False)

# Bullet 5: check for duplicate records
before = cleaned.count()
exact_duplicates = before - cleaned.distinct().count()
duplicate_ids = before - cleaned.select("id").distinct().count()

deduped = cleaned.dropDuplicates(["id"])
after = deduped.count()

print("Duplicate check:")
print(f"  rows before:            {before}")
print(f"  exact duplicate rows:   {exact_duplicates}")
print(f"  rows sharing an id:     {duplicate_ids}")
print(f"  rows removed:           {before - after}")
print(f"  rows after:             {after}")

# Bullet 6: write the cleaned data as an Iceberg table
spark.sql("CREATE NAMESPACE IF NOT EXISTS glue.clean")
deduped.createOrReplaceTempView("listings_clean")
spark.sql("""
    CREATE OR REPLACE TABLE glue.clean.listings
    USING iceberg
    LOCATION 's3://p2-lake/warehouse/clean/listings'
    AS SELECT * FROM listings_clean
""")

print("Iceberg table glue.clean.listings rows:", spark.table("glue.clean.listings").count())
