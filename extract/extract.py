"""Step 3: extract every dataset from its source system into the bronze layer, unchanged.

    docker compose up extract        (runs automatically after bootstrap)

    RDS PostgreSQL movies-db/movielens  -> s3://lake/raw/movielens/<date>/{movies,ratings,tags,links}.csv
    s3://movies-source/tmdb/            -> s3://lake/raw/tmdb/<date>/movies.jsonl
    s3://movies-source/wikidata/        -> s3://lake/raw/wikidata/<date>/films.jsonl

Each dataset folder also gets a manifest.json (source system, extract time,
file names, row counts, match against the Step 2 baseline). Copies of the
manifests are written to docs/manifests/ for the report.

Safe to run twice on the same day: the day's folder for a dataset is emptied
before it is written, so a rerun replaces the files instead of adding a
second copy.
"""

import csv
import hashlib
import io
import json
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import boto3
import psycopg
from botocore.exceptions import ClientError

DB_INSTANCE = "movies-db"
DB_NAME = "movielens"
ETL_USER = "etluser"          # read-only login created by bootstrap
ETL_PASSWORD = "etlpassword"
SOURCE_BUCKET = "movies-source"
LAKE_BUCKET = "lake"
DOCS = Path(os.environ.get("DOCS_DIR", "/docs"))

POSTGRES_TABLES = ["movies", "ratings", "tags", "links"]
S3_DATASETS = {  # dataset -> source key in movies-source
    "tmdb": "tmdb/movies.jsonl",
    "wikidata": "wikidata/films.jsonl",
}

s3 = boto3.client("s3")


def log(message):
    print(f"[extract] {message}", flush=True)


def ensure_bucket(bucket):
    try:
        s3.head_bucket(Bucket=bucket)
    except ClientError:
        s3.create_bucket(Bucket=bucket)
        log(f"created s3://{bucket}")


def clear_prefix(prefix):
    """Delete everything under a prefix, so a same-day rerun never leaves duplicates behind."""
    deleted = 0
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=LAKE_BUCKET, Prefix=prefix):
        keys = [{"Key": o["Key"]} for o in page.get("Contents", [])]
        if keys:
            s3.delete_objects(Bucket=LAKE_BUCKET, Delete={"Objects": keys})
            deleted += len(keys)
    if deleted:
        log(f"removed {deleted} objects from an earlier run under s3://{LAKE_BUCKET}/{prefix}")


def put_file(key, body):
    s3.put_object(Bucket=LAKE_BUCKET, Key=key, Body=body)
    return {"file": key.rsplit("/", 1)[-1], "s3_key": f"s3://{LAKE_BUCKET}/{key}",
            "bytes": len(body), "sha256": hashlib.sha256(body).hexdigest()}


def count_csv_rows(body):
    """Count data records (not lines), so a quoted field containing a newline still counts once."""
    return sum(1 for _ in csv.reader(io.StringIO(body.decode("utf-8")))) - 1  # minus header


def count_jsonl_rows(body):
    return sum(1 for line in body.decode("utf-8").splitlines() if line.strip())


def write_manifest(dataset, prefix, manifest):
    body = json.dumps(manifest, indent=2).encode("utf-8")
    s3.put_object(Bucket=LAKE_BUCKET, Key=f"{prefix}manifest.json", Body=body)
    out = DOCS / "manifests" / f"{dataset}_{manifest['load_date']}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_bytes(body + b"\n")


def rds_endpoint():
    rds = boto3.client("rds")
    return rds.describe_db_instances(DBInstanceIdentifier=DB_INSTANCE)["DBInstances"][0]["Endpoint"]


def extract_movielens(load_date, baseline):
    prefix = f"raw/movielens/{load_date}/"
    clear_prefix(prefix)
    endpoint = rds_endpoint()
    extracted_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    files = []
    with psycopg.connect(host=endpoint["Address"], port=endpoint["Port"], dbname=DB_NAME,
                         user=ETL_USER, password=ETL_PASSWORD) as conn:
        # One REPEATABLE READ transaction: all four tables come from the same snapshot.
        conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        with conn.cursor() as cur:
            for table in POSTGRES_TABLES:
                buf = io.BytesIO()
                # COPY ... TO STDOUT: the table exactly as stored, as CSV with a header row.
                with cur.copy(f"COPY {table} TO STDOUT WITH (FORMAT csv, HEADER true)") as copy:
                    for chunk in copy:
                        buf.write(chunk)
                body = buf.getvalue()
                entry = put_file(f"{prefix}{table}.csv", body)
                entry["source_table"] = f"{DB_NAME}.public.{table}"
                entry["rows"] = count_csv_rows(body)
                entry["baseline_rows"] = baseline["rds_postgres"].get(f"movielens.{table}")
                entry["matches_baseline"] = entry["rows"] == entry["baseline_rows"]
                files.append(entry)
                log(f"{table}: {entry['rows']} rows -> {entry['s3_key']}")
    return finish("movielens", prefix, load_date, extracted_at, files,
                  f"Amazon RDS for PostgreSQL (instance {DB_INSTANCE}, database {DB_NAME})")


def extract_s3_dataset(dataset, source_key, load_date, baseline):
    prefix = f"raw/{dataset}/{load_date}/"
    clear_prefix(prefix)
    extracted_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    # Read the object and write the same bytes: no parsing, no transformation.
    body = s3.get_object(Bucket=SOURCE_BUCKET, Key=source_key)["Body"].read()
    entry = put_file(f"{prefix}{source_key.rsplit('/', 1)[-1]}", body)
    entry["source_object"] = f"s3://{SOURCE_BUCKET}/{source_key}"
    entry["rows"] = count_jsonl_rows(body)
    entry["baseline_rows"] = baseline["s3_movies_source"].get(source_key)
    entry["matches_baseline"] = entry["rows"] == entry["baseline_rows"]
    log(f"{dataset}: {entry['rows']} documents -> {entry['s3_key']}")
    return finish(dataset, prefix, load_date, extracted_at, [entry],
                  f"Amazon S3 (bucket {SOURCE_BUCKET}, JSON Lines)")


def finish(dataset, prefix, load_date, extracted_at, files, source_system):
    manifest = {
        "dataset": dataset,
        "source_system": source_system,
        "load_date": load_date,
        "extract_started_at": extracted_at,
        "extract_finished_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "s3_prefix": f"s3://{LAKE_BUCKET}/{prefix}",
        "format": "csv (header row)" if dataset == "movielens" else "jsonl (one JSON document per line)",
        "transformation": "none (byte-for-byte export of the source)",
        "files": files,
        "total_rows": sum(f["rows"] for f in files),
        "all_counts_match_baseline": all(f["matches_baseline"] for f in files),
    }
    write_manifest(dataset, prefix, manifest)
    return manifest


def main():
    load_date = datetime.now(timezone(timedelta(hours=-5))).strftime("%Y-%m-%d")
    ensure_bucket(LAKE_BUCKET)
    baseline = json.loads(s3.get_object(Bucket=SOURCE_BUCKET, Key="_baseline_counts.json")["Body"].read())

    manifests = [extract_movielens(load_date, baseline)]
    for dataset, key in S3_DATASETS.items():
        manifests.append(extract_s3_dataset(dataset, key, load_date, baseline))

    log("row counts vs. Step 2 baseline:")
    ok = True
    for m in manifests:
        for f in m["files"]:
            status = "OK" if f["matches_baseline"] else "MISMATCH"
            ok &= f["matches_baseline"]
            log(f"  {m['dataset']}/{f['file']}: extracted {f['rows']}, baseline {f['baseline_rows']} -> {status}")
    if not ok:
        sys.exit("[extract] row counts do not match the baseline")
    log("done")


if __name__ == "__main__":
    main()
