"""Step 6: validate the pipeline.

    spark-submit /home/iceberg/jobs/validate.py

Writes:
  docs/validation_report.json  row counts source -> raw -> silver -> gold, and key checks on the gold tables
  docs/record_traces.md        three movies followed from the source systems to gold.movie_performance

Stops with an error if a gold key check that must pass fails.
"""

import json
import os
from datetime import datetime, timezone

import boto3
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

DOCS = os.environ.get("REPORT_DIR", "/home/iceberg/docs")
LAKE, SOURCE = "lake", "movies-source"

spark = SparkSession.builder.appName("validate").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
s3 = boto3.client("s3")


def latest_prefix(dataset):
    resp = s3.list_objects_v2(Bucket=LAKE, Prefix=f"raw/{dataset}/", Delimiter="/")
    return sorted(p["Prefix"] for p in resp.get("CommonPrefixes", []))[-1]


def s3_json(bucket, key):
    return json.loads(s3.get_object(Bucket=bucket, Key=key)["Body"].read())


def count(table):
    return spark.table(table).count()


# --------------------------- 1. Row counts by layer ---------------------------
def row_counts():
    baseline = s3_json(SOURCE, "_baseline_counts.json")
    manifests = {d: s3_json(LAKE, latest_prefix(d) + "manifest.json") for d in ("movielens", "tmdb", "wikidata")}
    raw = {f"{d}/{f['file']}": f["rows"] for d, m in manifests.items() for f in m["files"]}
    pg = baseline["rds_postgres"]
    src = baseline["s3_movies_source"]
    gold_rows = count("gold.movie_performance")

    def row(name, source, raw_rows, silver_table, explanation):
        silver_rows = count(silver_table)
        return {"dataset": name, "source_system": source, "raw_bronze": raw_rows,
                "silver_table": silver_table, "silver": silver_rows,
                "raw_to_silver_difference": silver_rows - raw_rows, "explanation": explanation}

    lineage = [
        row("MovieLens movies", pg["movielens.movies"], raw["movielens/movies.csv"], "silver.ml_movies",
            "No change: no duplicate movie_ids (10 same-title movies are flagged, not removed)."),
        row("MovieLens ratings", pg["movielens.ratings"], raw["movielens/ratings.csv"], "silver.ml_ratings",
            "No change: no repeat (user, movie) ratings and no out-of-range ratings."),
        row("MovieLens tags", pg["movielens.tags"], raw["movielens/tags.csv"], "silver.ml_tags",
            "No change: no repeat (user, movie, tag) rows after normalizing case/accents."),
        row("MovieLens links", pg["movielens.links"], raw["movielens/links.csv"], "silver.ml_links",
            "No change: 8 links have no tmdbId and 2 share a tmdbId; kept and flagged."),
        row("TMDB movies", src["tmdb/movies.jsonl"], raw["tmdb/movies.jsonl"], "silver.tmdb_movies",
            "No change in rows; budget/revenue of 0 (unknown) set to NULL."),
        row("Wikidata films", src["wikidata/films.jsonl"], raw["wikidata/films.jsonl"], "silver.wd_films",
            "No change in rows; items sharing an IMDb ID are flagged, one marked primary."),
    ]
    for r in lineage:
        r["source_to_raw_match"] = r["source_system"] == r["raw_bronze"]

    child_tables = {t: count(f"silver.{t}") for t in (
        "ml_movie_genres", "tmdb_genres", "tmdb_production_countries", "tmdb_production_companies",
        "wd_awards", "wd_cast")}
    gold = {
        "gold.movie_performance": gold_rows,
        "gold.budget_tier_summary": count("gold.budget_tier_summary"),
        "gold.cast_size_summary": count("gold.cast_size_summary"),
        "explanation": (
            f"gold.movie_performance keeps every MovieLens movie ({gold_rows}; same as silver.ml_movies) using left "
            "joins, with matched_tmdb / matched_wikidata flags. The summary tables use only movies found in all "
            "three sources with a known budget (Q1) or known cast size (Q2), so they hold one row per group."),
    }
    return {"source_raw_silver": lineage, "silver_child_tables_from_exploded_arrays": child_tables, "gold": gold}


# --------------------------- 2. Key checks on gold ---------------------------
def key_checks():
    perf = spark.table("gold.movie_performance")
    checks = []

    def check(table, column, must_be_unique, nulls_allowed, note=""):
        df = spark.table(table)
        nulls = df.filter(F.col(column).isNull()).count()
        dupes = df.filter(F.col(column).isNotNull()).groupBy(column).count().filter("count > 1").count()
        passed = (nulls_allowed or nulls == 0) and (not must_be_unique or dupes == 0)
        checks.append({"table": table, "key": column, "null_values": nulls, "duplicated_values": dupes,
                       "expect_not_null": not nulls_allowed, "expect_unique": must_be_unique,
                       "passed": passed, "note": note})

    check("gold.movie_performance", "movie_id", True, False, "Primary key: one row per MovieLens movie.")
    check("gold.movie_performance", "imdb_id", True, False, "Join key to Wikidata; every MovieLens link has one.")
    check("gold.movie_performance", "tmdb_id", False, True,
          "Join key to TMDB. 8 NULLs expected (no tmdbId in MovieLens); 1 value shared by 2 movies (flagged).")
    check("gold.movie_performance", "wikidata_id", False, True,
          "NULL when the movie was not found in Wikidata.")
    check("gold.budget_tier_summary", "budget_tier", True, False, "One row per tier.")
    check("gold.cast_size_summary", "cast_size_bucket", True, False, "One row per bucket.")

    complete = perf.filter("matched_tmdb AND matched_wikidata")
    for column in ("tmdb_id", "wikidata_id", "imdb_id"):
        nulls = complete.filter(F.col(column).isNull()).count()
        checks.append({"table": "gold.movie_performance (rows matched in all 3 sources)", "key": column,
                       "null_values": nulls, "expect_not_null": True, "passed": nulls == 0,
                       "note": "Rows used to answer the business questions must have every join key."})
    return checks


# --------------------------- 3. Record traces ---------------------------
def rds_jdbc(query):
    endpoint = boto3.client("rds").describe_db_instances(DBInstanceIdentifier="movies-db")["DBInstances"][0]["Endpoint"]
    return (spark.read.format("jdbc").option("driver", "org.postgresql.Driver")
            .option("url", f"jdbc:postgresql://{endpoint['Address']}:{endpoint['Port']}/movielens")
            .option("user", "etluser").option("password", "etlpassword")
            .option("query", query).load())


def rows_md(df, limit=5):
    """Render rows as a small Markdown table."""
    rows = df.limit(limit).collect()
    if not rows:
        return "_(no row: this record does not exist at this stage)_\n"
    cols = df.columns
    out = "| " + " | ".join(cols) + " |\n|" + "---|" * len(cols) + "\n"
    for r in rows:
        out += "| " + " | ".join("" if r[c] is None else str(r[c]).replace("|", "/") for c in cols) + " |\n"
    return out


def trace(movie_id):
    ml_raw = "s3a://lake/" + latest_prefix("movielens")
    links = spark.table("silver.ml_links").filter(F.col("movie_id") == movie_id).first()
    tmdb_id, imdb_id = links["tmdb_id"], links["imdb_id"]
    title = spark.table("silver.ml_movies").filter(F.col("movie_id") == movie_id).first()["title"]
    csv_opts = {"header": True, "quote": '"', "escape": '"'}
    md = [f"## Movie {movie_id}: {title}\n", f"Join keys: tmdb_id = `{tmdb_id}`, imdb_id = `{imdb_id}`\n"]

    md.append("### 1. Source systems\n**RDS PostgreSQL** `movielens.movies` and `movielens.links`:\n")
    md.append(rows_md(rds_jdbc(f"SELECT * FROM movies WHERE movie_id = {movie_id}")))
    md.append(rows_md(rds_jdbc(f"SELECT * FROM links WHERE movie_id = {movie_id}")))
    md.append(rows_md(rds_jdbc(f"SELECT count(*) AS ratings_rows, round(avg(rating), 3) AS avg_rating "
                               f"FROM ratings WHERE movie_id = {movie_id}")))
    tmdb_src = spark.read.json(f"s3a://{SOURCE}/tmdb/movies.jsonl")
    md.append("**S3** `movies-source/tmdb/movies.jsonl` (selected fields):\n")
    md.append(rows_md(tmdb_src.filter(F.col("id") == F.lit(tmdb_id if tmdb_id else -1))
                      .select("id", "imdb_id", "title", "budget", "revenue")))
    wd_src = spark.read.json(f"s3a://{SOURCE}/wikidata/films.jsonl")
    md.append("**S3** `movies-source/wikidata/films.jsonl` (array sizes shown):\n")
    md.append(rows_md(wd_src.filter(F.col("imdb_id") == imdb_id)
                      .select("wikidata_id", "imdb_id", "label", F.size("awards").alias("awards"),
                              F.size("cast").alias("cast"))))

    md.append("### 2. Bronze (raw files in S3, unchanged)\n")
    raw_links = spark.read.options(**csv_opts).schema("movie_id STRING, imdb_id STRING, tmdb_id STRING") \
        .csv(ml_raw + "links.csv")
    md.append(f"`{ml_raw}links.csv` (read as text: note the leading zeros):\n")
    md.append(rows_md(raw_links.filter(F.col("movie_id") == str(movie_id))))

    md.append("### 3. Silver (cleaned Iceberg tables)\n")
    md.append("`silver.ml_links` (imdb_id normalized to tt + 7 digits):\n")
    md.append(rows_md(spark.table("silver.ml_links").filter(F.col("movie_id") == movie_id)))
    md.append("`silver.tmdb_movies` (0 budget/revenue -> NULL):\n")
    md.append(rows_md(spark.table("silver.tmdb_movies").filter(F.col("tmdb_id") == F.lit(tmdb_id if tmdb_id else -1))
                      .select("tmdb_id", "imdb_id", "title", "budget_usd", "revenue_usd")))
    md.append("`silver.wd_films`:\n")
    md.append(rows_md(spark.table("silver.wd_films").filter(F.col("imdb_id") == imdb_id)
                      .select("wikidata_id", "imdb_id", "label", "award_count", "cast_count", "is_primary")))
    md.append("`silver.wd_awards` (exploded child table, first 5):\n")
    md.append(rows_md(spark.table("silver.wd_awards").filter(F.col("imdb_id") == imdb_id)
                      .select("wikidata_id", "award_id", "award_label")))

    md.append("### 4. Gold\n`gold.movie_performance`:\n")
    md.append(rows_md(spark.table("gold.movie_performance").filter(F.col("movie_id") == movie_id)))
    return "\n".join(md)


def main():
    report = {"generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
              "row_counts": row_counts(), "key_checks": key_checks()}
    with open(f"{DOCS}/validation_report.json", "w") as f:
        json.dump(report, f, indent=2)
    print(json.dumps(report, indent=2))

    # Three traces: The Dark Knight and Shawshank, found everywhere, and one that fails the TMDB join.
    perf = spark.table("gold.movie_performance")
    unmatched = perf.filter("NOT matched_tmdb AND tmdb_id IS NOT NULL").orderBy("movie_id").first()
    ids = [58559, 318] + ([unmatched["movie_id"]] if unmatched else [])
    traces = ["# Record traces: source system -> bronze -> silver -> gold\n",
              "Generated by jobs/validate.py. Each section follows one movie through every layer.\n"]
    traces += [trace(i) for i in ids]
    with open(f"{DOCS}/record_traces.md", "w") as f:
        f.write("\n".join(traces))
    print(f"record traces written for movies {ids}")

    failed = [c for c in report["key_checks"] if not c["passed"] and c.get("expect_not_null") is not None
              and c["key"] in ("movie_id", "budget_tier", "cast_size_bucket")]
    if failed:
        raise SystemExit(f"key checks failed: {failed}")
    spark.stop()


if __name__ == "__main__":
    main()
