"""Step 5: join the three cleaned datasets and build the curated (gold) Iceberg tables.

    spark-submit /home/iceberg/jobs/curate.py

Join keys (normalized in Step 4):
  MovieLens ml_links.tmdb_id  = TMDB tmdb_movies.tmdb_id
  MovieLens ml_links.imdb_id  = Wikidata wd_films.imdb_id   ('tt' + 7+ digits)

Tables:
  gold.movie_performance    one row per MovieLens movie, with its TMDB money figures and Wikidata awards/cast
  gold.budget_tier_summary  one row per budget tier             (business question 1)
  gold.cast_size_summary    one row per cast-size bucket        (business question 2)

Join failure counts and their likely causes go to docs/join_report.json.
"""

import json
import os
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.utils import AnalysisException

DOCS = os.environ.get("REPORT_DIR", "/home/iceberg/docs")
MIN_RATINGS = 10  # a movie's average rating only counts in summaries if it has at least this many ratings

spark = SparkSession.builder.appName("curate-to-gold").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
tables_report = {}


def save(df, table, row_means):
    """Write a gold Iceberg table (created on first run, fully replaced after)."""
    name = f"gold.{table}"
    columns = ", ".join(f"`{f.name}` {f.dataType.simpleString()}" for f in df.schema.fields)
    try:
        existing = [(f.name, f.dataType.simpleString()) for f in spark.table(name).schema.fields]
    except AnalysisException:
        existing = None
    if existing is not None and existing != [(f.name, f.dataType.simpleString()) for f in df.schema.fields]:
        spark.sql(f"DROP TABLE {name}")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {name} ({columns}) USING iceberg "
              f"TBLPROPERTIES ('format-version' = '2', 'comment' = '{row_means.replace(chr(39), '')}')")
    df.writeTo(name).overwrite(F.lit(True))
    rows = spark.table(name).count()
    tables_report[name] = {"rows": rows, "row_means": row_means}
    print(f"{name}: {rows} rows")


def main():
    spark.sql("CREATE DATABASE IF NOT EXISTS gold LOCATION 's3://warehouse/gold'")

    movies = spark.table("silver.ml_movies")
    links = spark.table("silver.ml_links")
    ratings = spark.table("silver.ml_ratings")
    tmdb = spark.table("silver.tmdb_movies")
    wd = spark.table("silver.wd_films")
    awards = spark.table("silver.wd_awards")

    # ---------- Join diagnostics: rows on each side that fail to join ----------
    links_with_tmdb = links.filter("tmdb_id IS NOT NULL")
    tmdb_ids = tmdb.select("tmdb_id")
    wd_primary = wd.filter("is_primary")

    ml_no_tmdb_id = links.filter("tmdb_id IS NULL").count()
    ml_tmdb_not_found = links_with_tmdb.join(tmdb_ids, "tmdb_id", "left_anti").count()
    tmdb_not_in_ml = tmdb.join(links_with_tmdb.select("tmdb_id"), "tmdb_id", "left_anti").count()
    ml_imdb_not_in_wd = links.join(wd_primary.select("imdb_id"), "imdb_id", "left_anti").count()
    wd_not_in_ml = wd.join(links.select("imdb_id"), "imdb_id", "left_anti").count()
    ml_movies_no_link = movies.join(links, "movie_id", "left_anti").count()
    ml_movies_no_ratings = movies.join(ratings.select("movie_id").distinct(), "movie_id", "left_anti").count()

    # Cross-checks: do the two external sources agree with MovieLens about which movie is which?
    l, t, w = links.alias("l"), tmdb.alias("t"), wd_primary.alias("w")
    lt = l.join(t, F.col("l.tmdb_id") == F.col("t.tmdb_id"))
    tmdb_imdb_disagrees = lt.filter("t.imdb_id IS NOT NULL AND t.imdb_id <> l.imdb_id").count()
    lw = l.join(w, F.col("l.imdb_id") == F.col("w.imdb_id"))
    wd_tmdb_disagrees = lw.filter("w.tmdb_id IS NOT NULL AND l.tmdb_id IS NOT NULL AND w.tmdb_id <> l.tmdb_id").count()

    join_report = {
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "row_counts": {
            "silver.ml_movies": movies.count(), "silver.ml_links": links.count(),
            "silver.tmdb_movies": tmdb.count(), "silver.wd_films (primary rows)": wd_primary.count(),
        },
        "failed_joins": {
            "MovieLens -> TMDB": {
                "movielens_links_with_no_tmdb_id": ml_no_tmdb_id,
                "movielens_tmdb_ids_not_found_in_tmdb": ml_tmdb_not_found,
                "hypothesis": "MovieLens has no tmdbId for a few movies; others were deleted or merged on TMDB "
                              "since MovieLens was published (the API returned 404, or redirected a merged ID to "
                              "a different movie ID).",
            },
            "TMDB -> MovieLens": {
                "tmdb_movies_not_matched_to_movielens": tmdb_not_in_ml,
                "hypothesis": "We requested only MovieLens tmdbIds, so these are merged IDs: TMDB answered with the "
                              "surviving movie, whose ID differs from the one MovieLens stores.",
            },
            "MovieLens -> Wikidata": {
                "movielens_imdb_ids_not_found_in_wikidata": ml_imdb_not_in_wd,
                "hypothesis": "Wikidata is crowd-sourced: obscure films have no item, or their item lacks an IMDb ID "
                              "(P345); some IMDb IDs were also merged/redirected on IMDb and Wikidata stores the new one.",
            },
            "Wikidata -> MovieLens": {
                "wikidata_items_not_matched_to_movielens": wd_not_in_ml,
                "hypothesis": "Should be ~0, since Wikidata was queried with MovieLens IMDb IDs; any rows here would "
                              "come from key normalization differences.",
            },
            "MovieLens internal": {
                "movies_without_links_row": ml_movies_no_link,
                "movies_without_any_rating": ml_movies_no_ratings,
            },
        },
        "cross_checks": {
            "tmdb_imdb_id_differs_from_movielens_imdb_id": tmdb_imdb_disagrees,
            "wikidata_tmdb_id_differs_from_movielens_tmdb_id": wd_tmdb_disagrees,
            "note": "Rows where two sources disagree about the same movie's ID; usually merged/re-issued IDs.",
        },
    }
    print(json.dumps(join_report["failed_joins"], indent=2))

    # ---------- gold.movie_performance ----------
    rating_stats = ratings.groupBy("movie_id").agg(
        F.round(F.avg("rating"), 3).cast("decimal(4,3)").alias("avg_rating"),
        F.count(F.lit(1)).alias("num_ratings"),
    )
    award_stats = awards.groupBy("wikidata_id", "imdb_id").agg(
        F.count(F.lit(1)).alias("award_count"),
        F.sum(F.when(F.col("award_label_normalized").startswith("academy award for"), 1).otherwise(0))
         .alias("oscar_wins"),
    )

    perf = (
        movies.alias("m")
        .join(links.alias("l"), "movie_id", "left")
        .join(rating_stats.alias("r"), "movie_id", "left")
        .join(tmdb.alias("t"), F.col("l.tmdb_id") == F.col("t.tmdb_id"), "left")
        .join(wd_primary.alias("w"), F.col("l.imdb_id") == F.col("w.imdb_id"), "left")
        .join(award_stats.alias("a"),
              (F.col("w.wikidata_id") == F.col("a.wikidata_id")) & (F.col("w.imdb_id") == F.col("a.imdb_id")), "left")
        .select(
            F.col("movie_id"),  # USING-join column: one merged movie_id
            F.col("m.title"),
            F.col("m.release_year"),
            F.col("l.imdb_id"),
            F.col("l.tmdb_id"),
            F.col("w.wikidata_id"),
            F.coalesce(F.col("r.num_ratings"), F.lit(0)).cast("bigint").alias("num_ratings"),
            F.col("r.avg_rating"),
            F.col("t.budget_usd"),
            F.col("t.revenue_usd"),
            F.when(F.col("t.budget_usd").isNotNull() & F.col("t.revenue_usd").isNotNull(),
                   F.round(F.col("t.revenue_usd") / F.col("t.budget_usd"), 3)).cast("decimal(12,3)").alias("roi"),
            F.when(F.col("t.budget_usd").isNull(), "unknown")
             .when(F.col("t.budget_usd") < 5_000_000, "1: under $5M")
             .when(F.col("t.budget_usd") < 20_000_000, "2: $5M-$20M")
             .when(F.col("t.budget_usd") < 50_000_000, "3: $20M-$50M")
             .when(F.col("t.budget_usd") < 100_000_000, "4: $50M-$100M")
             .otherwise("5: $100M+").alias("budget_tier"),
            F.when(F.col("w.wikidata_id").isNotNull(), F.coalesce(F.col("a.award_count"), F.lit(0)))
             .cast("int").alias("award_count"),
            F.when(F.col("w.wikidata_id").isNotNull(), F.coalesce(F.col("a.oscar_wins"), F.lit(0)))
             .cast("int").alias("oscar_wins"),
            F.when(F.col("w.cast_count") > 0, F.col("w.cast_count")).cast("int").alias("cast_size"),
            F.when(F.coalesce(F.col("w.cast_count"), F.lit(0)) <= 0, "unknown")
             .when(F.col("w.cast_count") <= 5, "1: 1-5")
             .when(F.col("w.cast_count") <= 10, "2: 6-10")
             .when(F.col("w.cast_count") <= 20, "3: 11-20")
             .otherwise("4: 21+").alias("cast_size_bucket"),
            F.col("t.tmdb_id").isNotNull().alias("matched_tmdb"),
            F.col("w.wikidata_id").isNotNull().alias("matched_wikidata"),
            F.coalesce(F.col("l.is_duplicate_tmdb_id"), F.lit(False)).alias("shares_tmdb_id"),
        )
    )
    save(perf, "movie_performance",
         "one MovieLens movie with its MovieLens rating stats, TMDB budget/revenue, and Wikidata awards and cast size")

    perf = spark.table("gold.movie_performance")
    dupes = perf.groupBy("movie_id").count().filter("count > 1").count()
    if dupes:
        raise SystemExit(f"gold.movie_performance has {dupes} duplicate movie_id values")

    # Only movies found in all three sources are used to answer the questions.
    complete = perf.filter("matched_tmdb AND matched_wikidata")
    rated = F.col("num_ratings") >= MIN_RATINGS

    # ---------- gold.budget_tier_summary (Q1) ----------
    q1 = (complete.filter("budget_tier <> 'unknown'").groupBy("budget_tier").agg(
        F.count(F.lit(1)).alias("movies"),
        F.round(F.avg(F.when(rated, F.col("avg_rating"))), 3).cast("decimal(4,3)").alias("avg_movielens_rating"),
        F.sum(F.when(rated, 1).otherwise(0)).alias("movies_with_10plus_ratings"),
        F.round(F.avg("award_count"), 2).cast("decimal(8,2)").alias("avg_awards_per_movie"),
        F.round(100 * F.avg(F.when(F.col("award_count") > 0, 1).otherwise(0)), 1).cast("decimal(5,1)")
         .alias("pct_movies_with_award"),
        F.sum("oscar_wins").alias("total_oscar_wins"),
        F.round(F.avg("budget_usd")).cast("bigint").alias("avg_budget_usd"),
    ).orderBy("budget_tier"))
    save(q1, "budget_tier_summary",
         "one budget tier (TMDB budget) with average MovieLens rating and Wikidata award statistics")

    # ---------- gold.cast_size_summary (Q2) ----------
    q2 = (complete.filter("cast_size_bucket <> 'unknown'").groupBy("cast_size_bucket").agg(
        F.count(F.lit(1)).alias("movies"),
        F.round(F.avg("cast_size"), 1).cast("decimal(6,1)").alias("avg_cast_size"),
        F.sum(F.when(F.col("revenue_usd").isNotNull(), 1).otherwise(0)).alias("movies_with_revenue"),
        F.round(F.avg("revenue_usd")).cast("bigint").alias("avg_revenue_usd"),
        F.percentile_approx("revenue_usd", 0.5).cast("bigint").alias("median_revenue_usd"),
        F.round(F.avg("num_ratings"), 1).cast("decimal(10,1)").alias("avg_num_movielens_ratings"),
        F.round(F.avg(F.when(rated, F.col("avg_rating"))), 3).cast("decimal(4,3)").alias("avg_movielens_rating"),
    ).orderBy("cast_size_bucket"))
    save(q2, "cast_size_summary",
         "one cast-size bucket (Wikidata cast members) with TMDB revenue and MovieLens audience statistics")

    join_report["curated_tables"] = tables_report
    join_report["movies_in_all_three_sources"] = complete.count()
    with open(f"{DOCS}/join_report.json", "w") as f:
        json.dump(join_report, f, indent=2)
    print(f"join report written to {DOCS}/join_report.json")
    spark.stop()


if __name__ == "__main__":
    main()
