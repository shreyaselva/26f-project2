#!/bin/sh
# Runs the Spark transformation steps in order. Started by the `transform`
# service in docker-compose.yaml; stops at the first job that fails.
set -eu
cd /home/iceberg/jobs

echo "[transform] Step 4: clean raw -> silver"
spark-submit clean.py

echo "[transform] Step 5: join silver -> gold"
spark-submit curate.py

echo "[transform] Step 6: validate"
spark-submit validate.py

echo "[transform] Step 7: Athena saved queries, views, results"
python3 serve_athena.py

echo "[transform] done"
