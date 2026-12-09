#!/bin/sh
# Run one Step 4 Spark job from this folder in the class lab's Spark image, next to Floci.
#
#     sh transform/run.sh clean_landmarks.py
#
# Needs Floci running (lab folder: docker compose up -d floci). The container is deleted when the
# job ends (--rm); the tables it wrote stay in Floci.
set -eu

cd "$(dirname "$0")"
docker run --rm \
  --network intro-de-floci_lakehouse_net \
  -e AWS_ACCESS_KEY_ID=000000000000 \
  -e AWS_SECRET_ACCESS_KEY=test \
  -e AWS_REGION=us-east-1 \
  -e AWS_DEFAULT_REGION=us-east-1 \
  -v "$PWD:/home/iceberg/transform:ro" \
  intro-de-floci-spark-iceberg \
  spark-submit "/home/iceberg/transform/$1"
