"""Step 7: serve the curated data through the Glue Data Catalog and Athena.

    python3 serve/athena_queries.py        (run_pipeline.sh runs it after Step 6)

1. Lists the tables registered in Glue. Registration needs no separate step: Spark's catalog is
   Glue's Iceberg endpoint, so every table the cleaning and curated jobs create is registered
   in Glue as it is created.
2. Saves the queries below as Athena saved (named) queries, replacing copies from earlier runs.
3. Runs each saved query and prints its results. Athena also keeps each result as a CSV file
   under s3://p2-lake/athena-results/.

Floci runs Athena's SQL on DuckDB instead of Trino. It accepts CREATE VIEW but doesn't keep the
view, so these are saved queries rather than views, and median() stands in for Trino's
approx_percentile(x, 0.5).
"""

import os
import time

import boto3

AWS = dict(
    endpoint_url=os.environ.get("AWS_ENDPOINT_URL", "http://localhost:4566"),
    aws_access_key_id="000000000000",
    aws_secret_access_key="test",
    region_name="us-east-1",
)
athena = boto3.client("athena", **AWS)
glue = boto3.client("glue", **AWS)

DATABASE = "curated"
RESULTS = "s3://p2-lake/athena-results/"
# Give up on a query that is still queued or running after this many seconds.
TIMEOUT_SECONDS = 600

# "Landmark-rich" means more landmarks per km² than Boston as a whole.
CITY = "city AS (SELECT sum(landmark_count) / sum(area_km2) AS landmarks_per_km2 FROM curated.neighbourhood_summary)"

QUERIES = [
    (
        "q1_landmark_density_ranking",
        "Q1: neighbourhoods ranked by landmarks per km², with each one's median listing price",
        """SELECT neighbourhood, landmark_count, area_km2, landmarks_per_km2, listing_count, median_price
FROM curated.neighbourhood_summary
ORDER BY landmarks_per_km2 DESC, neighbourhood""",
    ),
    (
        "q1_price_by_landmark_tier",
        "Q1: median listing price in landmark-rich neighbourhoods vs. those with few or no landmarks",
        f"""WITH {CITY},
tiers AS (
    SELECT s.neighbourhood_key,
           CASE WHEN s.landmark_count = 0 THEN 'no landmarks'
                WHEN s.landmarks_per_km2 > city.landmarks_per_km2 THEN 'landmark-rich'
                ELSE 'few landmarks' END AS landmark_tier
    FROM curated.neighbourhood_summary s CROSS JOIN city
)
SELECT t.landmark_tier,
       count(DISTINCT t.neighbourhood_key) AS neighbourhoods,
       count(l.id) AS listings,
       median(l.price) AS median_price
FROM tiers t
LEFT JOIN clean.listings l ON l.neighbourhood_key = t.neighbourhood_key
GROUP BY t.landmark_tier
ORDER BY median_price DESC""",
    ),
    (
        "q2_cheapest_active_in_landmark_rich",
        "Q2: landmark-rich neighbourhoods by median price of listings with a review in the last 12 months "
        "(at least 10 such listings, so a tiny sample can't come out on top)",
        f"""WITH {CITY}
SELECT s.neighbourhood, s.landmarks_per_km2, s.landmark_count, s.active_listing_count, s.median_price_active
FROM curated.neighbourhood_summary s CROSS JOIN city
WHERE s.landmarks_per_km2 > city.landmarks_per_km2
  AND s.active_listing_count >= 10
ORDER BY s.median_price_active, s.neighbourhood""",
    ),
]


def show_catalog():
    """The databases and tables registered in the Glue Data Catalog."""
    print("Glue Data Catalog:")
    for database in ("clean", "curated"):
        tables = glue.get_tables(DatabaseName=database)["TableList"]
        print(f"  {database}: {', '.join(sorted(t['Name'] for t in tables))}")


def save_queries():
    """Save every query in QUERIES as an Athena saved query; returns {name: saved query id}."""
    names = {name for name, _, _ in QUERIES}
    # Saved queries are told apart by id, not name, so delete earlier copies before saving again.
    for page in athena.get_paginator("list_named_queries").paginate():
        for query_id in page["NamedQueryIds"]:
            if athena.get_named_query(NamedQueryId=query_id)["NamedQuery"]["Name"] in names:
                athena.delete_named_query(NamedQueryId=query_id)
    saved = {
        name: athena.create_named_query(Name=name, Description=description, Database=DATABASE, QueryString=sql)["NamedQueryId"]
        for name, description, sql in QUERIES
    }
    print(f"\nSaved {len(saved)} Athena queries in database {DATABASE}: {', '.join(saved)}")
    return saved


def run(sql):
    """Run one query in Athena; returns its rows (column names first) and where the CSV result is."""
    query_id = athena.start_query_execution(
        QueryString=sql,
        QueryExecutionContext={"Database": DATABASE},
        ResultConfiguration={"OutputLocation": RESULTS},
    )["QueryExecutionId"]
    deadline = time.time() + TIMEOUT_SECONDS
    while True:
        execution = athena.get_query_execution(QueryExecutionId=query_id)["QueryExecution"]
        state = execution["Status"]["State"]
        if state not in ("QUEUED", "RUNNING"):
            break
        if time.time() > deadline:
            raise RuntimeError(f"Athena query {query_id} still {state} after {TIMEOUT_SECONDS}s")
        time.sleep(0.5)
    if state != "SUCCEEDED":
        raise RuntimeError(f"Athena query {query_id} {state}: {execution['Status'].get('StateChangeReason')}")
    rows = athena.get_query_results(QueryExecutionId=query_id)["ResultSet"]["Rows"]
    values = [[cell.get("VarCharValue", "NULL") for cell in row["Data"]] for row in rows]
    return values, execution["ResultConfiguration"]["OutputLocation"]


def print_table(rows):
    widths = [max(len(row[i]) for row in rows) for i in range(len(rows[0]))]
    for n, row in enumerate(rows):
        print("  " + "  ".join(value.ljust(width) for value, width in zip(row, widths)))
        if n == 0:
            print("  " + "  ".join("-" * width for width in widths))


def main():
    show_catalog()
    saved = save_queries()
    for name, query_id in saved.items():
        query = athena.get_named_query(NamedQueryId=query_id)["NamedQuery"]
        rows, location = run(query["QueryString"])
        print(f"\n{name}: {query['Description']}")
        print_table(rows)
        print(f"  ({len(rows) - 1} rows; result file {location})")


if __name__ == "__main__":
    main()
