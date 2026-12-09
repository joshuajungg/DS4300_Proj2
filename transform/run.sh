#!/bin/sh
# Run one pipeline script on its own, in the project's pipeline container (see docker-compose.yml).
#
#     sh transform/run.sh clean_landmarks.py
#
# Starts PostgreSQL, MongoDB and Floci first if they aren't running. The container is deleted
# when the job ends (--rm); the tables it wrote stay in Floci.
set -eu

cd "$(dirname "$0")/.."
docker compose run --rm pipeline spark-submit "transform/$1"
