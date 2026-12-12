"""Step 4: clean the raw (bronze) files into silver Iceberg tables.

    spark-submit /home/iceberg/jobs/clean.py

Reads the newest s3://lake/raw/<dataset>/<date>/ folder of each dataset and writes:

  MovieLens   silver.ml_movies, silver.ml_movie_genres, silver.ml_ratings,
              silver.ml_tags, silver.ml_links
  TMDB        silver.tmdb_movies, silver.tmdb_genres,
              silver.tmdb_production_countries, silver.tmdb_production_companies
  Wikidata    silver.wd_films, silver.wd_awards, silver.wd_cast

Every column gets an explicit type, nested JSON is flattened, arrays become
child tables, join keys are normalized, and duplicates are removed or flagged.
Counts go to docs/cleaning_report.json for the report.
"""

import json
import os
import unicodedata
from datetime import datetime, timezone

import boto3
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.utils import AnalysisException

LAKE = "lake"
REPORT_PATH = os.environ.get("REPORT_DIR", "/home/iceberg/docs") + "/cleaning_report.json"

spark = SparkSession.builder.appName("clean-to-silver").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
report = {"generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "tables": {}}


# --- Helpers ----------------------------------------------------------------------
def latest_raw_prefix(dataset):
    """Return s3a://lake/raw/<dataset>/<newest date>/ ."""
    resp = boto3.client("s3").list_objects_v2(Bucket=LAKE, Prefix=f"raw/{dataset}/", Delimiter="/")
    dates = sorted(p["Prefix"] for p in resp.get("CommonPrefixes", []))
    if not dates:
        raise SystemExit(f"No raw files for {dataset}; run the extract step first.")
    return f"s3a://{LAKE}/{dates[-1]}"


def read_csv(dataset, filename, schema):
    # Postgres COPY writes RFC 4180 CSV: quotes inside a field are doubled (""),
    # so the escape character is " (Spark's default is \).
    return (spark.read.schema(schema)
            .option("header", True).option("quote", '"').option("escape", '"').option("multiLine", True)
            .csv(latest_raw_prefix(dataset) + filename))


def read_jsonl(dataset, filename, schema):
    return spark.read.schema(schema).json(latest_raw_prefix(dataset) + filename)


@F.udf("string")
def normalize_text(s):
    """Join-key / matching form of a name: accents removed, lower case, single spaces."""
    if s is None:
        return None
    no_accents = "".join(c for c in unicodedata.normalize("NFKD", s) if not unicodedata.combining(c))
    return " ".join(no_accents.lower().split()) or None


def normalize_imdb(column):
    """'  TT0114709 ' -> 'tt0114709'; '114709' -> 'tt0114709'. Restores leading zeros to 7 digits.

    lpad would cut an 8-digit ID down to 7, so only pad IDs shorter than 7 digits.
    """
    digits = F.regexp_replace(F.lower(F.trim(column)), r"^tt", "")
    padded = F.when(F.length(digits) < 7, F.lpad(digits, 7, "0")).otherwise(digits)
    return F.when(digits.rlike(r"^\d+$"), F.concat(F.lit("tt"), padded))


def array_size(column):
    """Number of elements, with a missing array counted as 0 (Spark's size() returns -1 for NULL)."""
    return F.coalesce(F.when(F.col(column).isNotNull(), F.size(column)), F.lit(0))


def flag_duplicates(df, keys, name="is_duplicate"):
    """Add a boolean column that is true when more than one row shares the key."""
    w = Window.partitionBy(*keys)
    return df.withColumn(name, F.count(F.lit(1)).over(w) > 1)


def keep_first(df, keys, order):
    """Keep one row per key (the first by `order`); return (deduplicated df, rows removed)."""
    w = Window.partitionBy(*keys).orderBy(*order)
    kept = df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
    return kept, df.count() - kept.count()


def save(df, table, raw_rows, comment, **stats):
    """Write a silver Iceberg table (created on first run, fully replaced after) and log its counts."""
    name = f"silver.{table}"
    columns = ", ".join(f"`{f.name}` {f.dataType.simpleString()}" for f in df.schema.fields)
    try:
        existing = [(f.name, f.dataType.simpleString()) for f in spark.table(name).schema.fields]
    except AnalysisException:
        existing = None  # first run: table doesn't exist yet
    if existing is not None and existing != [(f.name, f.dataType.simpleString()) for f in df.schema.fields]:
        spark.sql(f"DROP TABLE {name}")  # the job's columns changed: rebuild the table
    safe_comment = comment.replace("'", "")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {name} ({columns}) USING iceberg "
              f"TBLPROPERTIES ('format-version' = '2', 'comment' = '{safe_comment}')")
    df.writeTo(name).overwrite(F.lit(True))
    clean_rows = spark.table(name).count()
    report["tables"][name] = {"input_rows": raw_rows, "clean_rows": clean_rows, "row_means": comment, **stats}
    print(f"{name}: {raw_rows} in -> {clean_rows} out {stats if stats else ''}")


# --- MovieLens ----------------------------------------------------------------------
def clean_movielens():
    movies_raw = read_csv("movielens", "movies.csv", "movie_id INT, title STRING, genres STRING").cache()
    year = r"\s*\((\d{4})\)\s*$"  # titles end in "(1995)"
    movies = movies_raw.select(
        "movie_id",
        F.trim(F.regexp_replace("title", year, "")).alias("title"),
        F.regexp_extract("title", year, 1).cast("int").alias("release_year"),
        normalize_text(F.regexp_replace("title", year, "")).alias("title_normalized"),
    )
    movies, removed = keep_first(movies, ["movie_id"], ["title"])
    # Same title + year under two movie_ids: flag, don't delete (both may have ratings).
    movies = flag_duplicates(movies, ["title_normalized", "release_year"], "is_duplicate_title")
    flagged = movies.filter("is_duplicate_title").count()
    save(movies, "ml_movies", movies_raw.count(), "one MovieLens movie",
         duplicates_removed=removed, duplicate_titles_flagged=flagged)

    # Pipe-separated genres -> child table, one row per (movie, genre).
    genres = (movies_raw
              .select("movie_id", F.explode(F.split("genres", r"\|")).alias("genre"))
              .select("movie_id", F.trim("genre").alias("genre"))
              .filter("genre <> '(no genres listed)' AND genre <> ''")
              .dropDuplicates(["movie_id", "genre"]))
    save(genres, "ml_movie_genres", movies_raw.count(), "one genre of one MovieLens movie")

    ratings_raw = read_csv("movielens", "ratings.csv",
                           "user_id INT, movie_id INT, rating DECIMAL(2,1), rated_at BIGINT")
    ratings = ratings_raw.select("user_id", "movie_id", "rating",
                                 F.timestamp_seconds("rated_at").alias("rated_at"))
    invalid = ratings.filter("rating IS NULL OR rating < 0.5 OR rating > 5.0").count()
    ratings = ratings.filter("rating BETWEEN 0.5 AND 5.0")
    # One rating per user per movie: keep the most recent if a user rated twice.
    ratings, removed = keep_first(ratings, ["user_id", "movie_id"], [F.col("rated_at").desc()])
    save(ratings, "ml_ratings", ratings_raw.count(), "one rating by one user for one movie",
         duplicates_removed=removed, invalid_ratings_removed=invalid)

    tags_raw = read_csv("movielens", "tags.csv", "user_id INT, movie_id INT, tag STRING, tagged_at BIGINT")
    tags = tags_raw.select("user_id", "movie_id", F.trim("tag").alias("tag"),
                           normalize_text("tag").alias("tag_normalized"),
                           F.timestamp_seconds("tagged_at").alias("tagged_at")).filter("tag_normalized IS NOT NULL")
    # The same tag from the same user on the same movie (ignoring case/accents) counts once.
    tags, removed = keep_first(tags, ["user_id", "movie_id", "tag_normalized"], ["tagged_at"])
    save(tags, "ml_tags", tags_raw.count(), "one tag one user gave one movie", duplicates_removed=removed)

    links_raw = read_csv("movielens", "links.csv", "movie_id INT, imdb_id STRING, tmdb_id STRING")
    links = links_raw.select(
        "movie_id",
        F.trim("imdb_id").alias("imdb_id_raw"),
        normalize_imdb(F.col("imdb_id")).alias("imdb_id"),          # join key to Wikidata
        F.trim("tmdb_id").cast("bigint").alias("tmdb_id"),          # join key to TMDB
    )
    links, removed = keep_first(links, ["movie_id"], ["imdb_id"])
    links = flag_duplicates(links, ["tmdb_id"], "is_duplicate_tmdb_id")
    links = links.withColumn("is_duplicate_tmdb_id", F.col("is_duplicate_tmdb_id") & F.col("tmdb_id").isNotNull())
    save(links, "ml_links", links_raw.count(), "the external IDs of one MovieLens movie",
         duplicates_removed=removed,
         duplicate_tmdb_ids_flagged=links.filter("is_duplicate_tmdb_id").count(),
         missing_tmdb_id=links.filter("tmdb_id IS NULL").count())


# --- TMDB -----------------------------------------------------------------------------
TMDB_SCHEMA = """
    id BIGINT, imdb_id STRING, title STRING, original_title STRING, original_language STRING,
    release_date STRING, status STRING, adult BOOLEAN, budget BIGINT, revenue BIGINT,
    runtime INT, popularity DOUBLE, vote_average DOUBLE, vote_count INT,
    belongs_to_collection STRUCT<id: BIGINT, name: STRING>,
    genres ARRAY<STRUCT<id: INT, name: STRING>>,
    production_companies ARRAY<STRUCT<id: BIGINT, name: STRING, origin_country: STRING>>,
    production_countries ARRAY<STRUCT<iso_3166_1: STRING, name: STRING>>
"""


def clean_tmdb():
    raw = read_jsonl("tmdb", "movies.jsonl", TMDB_SCHEMA).cache()
    raw_rows = raw.count()
    # TMDB redirects merged IDs, so two requested IDs can return the same movie.
    base, removed = keep_first(raw.filter("id IS NOT NULL"), ["id"], [F.col("vote_count").desc_nulls_last()])
    base = base.cache()

    movies = base.select(
        F.col("id").alias("tmdb_id"),
        normalize_imdb(F.col("imdb_id")).alias("imdb_id"),
        F.trim("title").alias("title"),
        normalize_text("title").alias("title_normalized"),
        F.trim("original_title").alias("original_title"),
        F.lower(F.trim("original_language")).alias("original_language"),
        F.to_date(F.nullif(F.trim("release_date"), F.lit(""))).alias("release_date"),
        F.trim("status").alias("status"),
        "adult",
        # TMDB stores an unknown budget/revenue as 0; make that NULL so it doesn't drag averages down.
        F.when(F.col("budget") > 0, F.col("budget")).alias("budget_usd"),
        F.when(F.col("revenue") > 0, F.col("revenue")).alias("revenue_usd"),
        F.when(F.col("runtime") > 0, F.col("runtime")).alias("runtime_min"),
        "popularity",
        F.col("vote_average").cast("decimal(4,2)").alias("vote_average"),
        "vote_count",
        F.col("belongs_to_collection.id").alias("collection_id"),      # nested object flattened
        F.col("belongs_to_collection.name").alias("collection_name"),
    )
    save(movies, "tmdb_movies", raw_rows, "one TMDB movie", duplicates_removed=removed,
         zero_budget_set_null=base.filter("budget = 0").count(),
         zero_revenue_set_null=base.filter("revenue = 0").count())

    genres = (base.select(F.col("id").alias("tmdb_id"), F.explode("genres").alias("g"))
              .select("tmdb_id", F.col("g.id").alias("genre_id"), F.trim("g.name").alias("genre_name"))
              .dropDuplicates(["tmdb_id", "genre_id"]))
    save(genres, "tmdb_genres", raw_rows, "one genre of one TMDB movie")

    countries = (base.select(F.col("id").alias("tmdb_id"), F.explode("production_countries").alias("c"))
                 .select("tmdb_id", F.upper(F.trim("c.iso_3166_1")).alias("country_code"),
                         F.trim("c.name").alias("country_name"))
                 .dropDuplicates(["tmdb_id", "country_code"]))
    save(countries, "tmdb_production_countries", raw_rows, "one production country of one TMDB movie")

    companies = (base.select(F.col("id").alias("tmdb_id"), F.explode("production_companies").alias("c"))
                 .select("tmdb_id", F.col("c.id").alias("company_id"), F.trim("c.name").alias("company_name"),
                         F.upper(F.nullif(F.trim("c.origin_country"), F.lit(""))).alias("origin_country"))
                 .dropDuplicates(["tmdb_id", "company_id"]))
    save(companies, "tmdb_production_companies", raw_rows, "one production company of one TMDB movie")


# --- Wikidata ---------------------------------------------------------------------------
WIKIDATA_SCHEMA = """
    wikidata_id STRING, label STRING, imdb_id STRING, tmdb_ids ARRAY<STRING>,
    awards ARRAY<STRUCT<id: STRING, label: STRING>>,
    `cast` ARRAY<STRUCT<id: STRING, label: STRING>>
"""


def clean_wikidata():
    raw = read_jsonl("wikidata", "films.jsonl", WIKIDATA_SCHEMA).cache()
    raw_rows = raw.count()
    base, removed = keep_first(raw.filter("wikidata_id IS NOT NULL"), ["wikidata_id", "imdb_id"], ["label"])
    base = base.withColumn("imdb_id_norm", normalize_imdb(F.col("imdb_id"))).cache()

    films = base.select(
        F.upper(F.trim("wikidata_id")).alias("wikidata_id"),
        F.col("imdb_id_norm").alias("imdb_id"),
        F.trim("label").alias("label"),
        normalize_text("label").alias("label_normalized"),
        F.element_at("tmdb_ids", 1).cast("bigint").alias("tmdb_id"),
        array_size("tmdb_ids").alias("tmdb_id_count"),
        array_size("awards").alias("award_count"),
        array_size("cast").alias("cast_count"),
    )
    # Two Wikidata items can carry the same IMDb ID. Flag them, and mark one as primary
    # (the more complete item) so the curated join has exactly one row per IMDb ID.
    films = flag_duplicates(films, ["imdb_id"], "is_duplicate_imdb_id")
    w = Window.partitionBy("imdb_id").orderBy(F.col("cast_count").desc(), F.col("award_count").desc(), "wikidata_id")
    films = films.withColumn("is_primary", F.row_number().over(w) == 1)
    save(films, "wd_films", raw_rows, "one Wikidata film item with one IMDb ID", duplicates_removed=removed,
         duplicate_imdb_ids_flagged=films.filter("is_duplicate_imdb_id").count(),
         films_with_awards=films.filter("award_count > 0").count(),
         films_with_cast=films.filter("cast_count > 0").count())

    def child(array, id_col, label_col):
        return (base.select(F.upper(F.trim("wikidata_id")).alias("wikidata_id"),
                            F.col("imdb_id_norm").alias("imdb_id"), F.explode(array).alias("x"))
                .select("wikidata_id", "imdb_id", F.upper(F.trim("x.id")).alias(id_col),
                        F.trim("x.label").alias(label_col),
                        normalize_text("x.label").alias(f"{label_col}_normalized"))
                .dropDuplicates(["wikidata_id", "imdb_id", id_col]))

    save(child("awards", "award_id", "award_label"), "wd_awards", raw_rows,
         "one award received by one Wikidata film")
    save(child("cast", "actor_id", "actor_name"), "wd_cast", raw_rows,
         "one cast member of one Wikidata film")


def main():
    for layer in ("silver", "gold"):
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {layer} LOCATION 's3://warehouse/{layer}'")
    clean_movielens()
    clean_tmdb()
    clean_wikidata()

    os.makedirs(os.path.dirname(REPORT_PATH), exist_ok=True)
    with open(REPORT_PATH, "w") as f:
        json.dump(report, f, indent=2)
    print(f"cleaning report written to {REPORT_PATH}")
    spark.stop()


if __name__ == "__main__":
    main()
