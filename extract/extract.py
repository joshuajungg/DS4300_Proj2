import csv
import io
import json
import os
from datetime import date, datetime, timezone

import boto3
import psycopg2
from pymongo import MongoClient

# docker-compose.yml sets these to the other services' names; run on a laptop, they default to localhost.
POSTGRES = dict(host=os.environ.get("POSTGRES_HOST", "localhost"), port=5432, user="postgres", password="p2", dbname="postgres")
MONGO_URL = os.environ.get("MONGO_URL", "mongodb://localhost:27017")

BUCKET = "p2-lake"

# Baseline counts recorded in Step 2
STEP2_COUNTS = {"listings": 4368, "landmarks": 196, "neighbourhoods": 26}
s3 = boto3.client(
    "s3",
    endpoint_url=os.environ.get("AWS_ENDPOINT_URL", "http://localhost:4566"),
    aws_access_key_id="000000000000",
    aws_secret_access_key="test",
    region_name="us-east-1",
)


def extract_postgres_table(table):
    """Return the whole table as CSV text (with header) and its row count."""
    conn = psycopg2.connect(**POSTGRES)
    buffer = io.StringIO()
    with conn.cursor() as cur:
        cur.copy_expert(f"COPY (SELECT * FROM {table}) TO STDOUT WITH (FORMAT csv, HEADER true)", buffer)
    conn.close()

    text = buffer.getvalue()
    rows = sum(1 for _ in csv.reader(io.StringIO(text))) - 1  # minus the header line
    return text, rows


def extract_mongo_collection(collection):
    """Return every document as JSON Lines text (one document per line) and the document count."""
    client = MongoClient(MONGO_URL)
    # _id is an ID Mongo added when we loaded the data; it isn't part of the source file
    docs = list(client["p2"][collection].find({}, {"_id": 0}))
    client.close()

    text = "".join(json.dumps(doc) + "\n" for doc in docs)
    return text, len(docs)


def create_bucket_if_missing():
    existing = [b["Name"] for b in s3.list_buckets()["Buckets"]]
    if BUCKET not in existing:
        s3.create_bucket(Bucket=BUCKET)


def write_manifest(dataset, source_system, extract_time, filename, rows, date_loaded):
    """Save manifest.json next to the extract: where it came from, when, which file, how many rows."""
    manifest = {
        "dataset": dataset,
        "source_system": source_system,
        "extract_time": extract_time,
        "file_names": [filename],
        "row_count": rows,
    }
    key = f"raw/{dataset}/{date_loaded}/manifest.json"
    s3.put_object(Bucket=BUCKET, Key=key, Body=json.dumps(manifest, indent=2).encode("utf-8"))
    return key


def count_rows_in_s3(key):
    """Read a file back from S3 and count its rows (CSV minus header, or JSON Lines)."""
    text = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read().decode("utf-8")
    if key.endswith(".csv"):
        return sum(1 for _ in csv.reader(io.StringIO(text))) - 1
    return sum(1 for line in text.splitlines() if line.strip())


def upload(dataset, filename, text, date_loaded):
    """Save the extract in S3 at raw/<dataset>/<date_loaded>/<filename>."""
    key = f"raw/{dataset}/{date_loaded}/{filename}"
    s3.put_object(Bucket=BUCKET, Key=key, Body=text.encode("utf-8"))
    return key


if __name__ == "__main__":
    date_loaded = date.today().isoformat()  # e.g. 2026-12-09
    create_bucket_if_missing()

    sources = {
        # dataset: (source system, file name in S3, extract function)
        "listings": ("PostgreSQL table listings", "listings.csv", lambda: extract_postgres_table("listings")),
        "landmarks": ("PostgreSQL table landmarks", "landmarks.csv", lambda: extract_postgres_table("landmarks")),
        "neighbourhoods": ("MongoDB collection p2.neighbourhoods", "neighbourhoods.jsonl", lambda: extract_mongo_collection("neighbourhoods")),
    }
    for dataset, (source_system, filename, extract) in sources.items():
        extract_time = datetime.now(timezone.utc).isoformat(timespec="seconds")
        text, rows = extract()
        key = upload(dataset, filename, text, date_loaded)
        write_manifest(dataset, source_system, extract_time, filename, rows, date_loaded)
        print(f"{dataset}: {rows} rows -> s3://{BUCKET}/{key} (+ manifest.json)")

    print("\nCheck: S3 row counts vs. Step 2 baseline")
    for dataset, (_, filename, _) in sources.items():
        s3_rows = count_rows_in_s3(f"raw/{dataset}/{date_loaded}/{filename}")
        expected = STEP2_COUNTS[dataset]
        status = "MATCH" if s3_rows == expected else "MISMATCH"
        print(f"{dataset}: S3={s3_rows}, Step 2={expected} -> {status}")
