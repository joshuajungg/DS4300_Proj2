#!/bin/sh
# Every step of the pipeline, in order. docker-compose.yml runs this in the pipeline container
# once PostgreSQL, MongoDB and Floci are healthy; Step 2 (loading the source systems) is done by
# the files in init/ when those databases first start.
set -eu

echo "===== Step 3: extract the source systems into s3://p2-lake/raw/"
python3 extract/extract.py

echo "===== Step 4: clean each dataset into the clean.* Iceberg tables"
spark-submit transform/clean_listings.py
spark-submit transform/clean_landmarks.py
spark-submit transform/clean_neighbourhoods.py

echo "===== Step 5: join into curated.neighbourhood_summary"
spark-submit transform/build_curated.py

echo "===== Step 6: validate, and trace three records"
spark-submit transform/validate.py
spark-submit transform/trace.py

echo "===== Step 7: serve through the Glue Data Catalog and Athena saved queries"
python3 serve/athena_queries.py

echo "===== Pipeline finished"
