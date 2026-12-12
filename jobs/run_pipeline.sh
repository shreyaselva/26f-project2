#!/bin/sh
# Runs the Spark transformation steps in order. Started by the `transform`
# service in docker-compose.yaml; stops at the first job that fails.
set -eu
cd /home/iceberg/jobs

echo "[transform] Step 4: clean raw -> silver"
spark-submit clean.py

echo "[transform] done"
