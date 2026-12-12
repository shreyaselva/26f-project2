"""Step 7: serve the gold tables through Athena.

    python3 /home/iceberg/jobs/serve_athena.py

1. Confirms the gold tables are registered in the Glue Data Catalog (Spark's Iceberg
   catalog is Glue, so writing them in Step 5 registered them).
2. Saves each business-question query as an Athena saved (named) query.
3. Creates an Athena view for each query (if the Athena engine accepts CREATE VIEW).
4. Runs every query and writes the results to docs/athena_results/ (CSV + one Markdown file).
"""

import csv
import json
import os
import sys
import time

import boto3

DATABASE = "gold"
OUTPUT = "s3://athena-results/"
OUT_DIR = os.path.join(os.environ.get("REPORT_DIR", "/home/iceberg/docs"), "athena_results")

glue = boto3.client("glue")
athena = boto3.client("athena")

# name -> (business question, description, SQL)
QUERIES = {
    "q1_budget_tiers": (
        "Q1", "Average MovieLens rating and Wikidata awards for each TMDB budget tier",
        """SELECT budget_tier, movies, movies_with_10plus_ratings, avg_movielens_rating,
       avg_awards_per_movie, pct_movies_with_award, total_oscar_wins, avg_budget_usd
FROM budget_tier_summary
ORDER BY budget_tier"""),
    "q1_budget_correlation": (
        "Q1", "Correlation of budget with rating and with award count (films in all 3 sources, 10+ ratings)",
        """SELECT COUNT(*) AS movies,
       ROUND(CORR(CAST(budget_usd AS DOUBLE), CAST(avg_rating AS DOUBLE)), 3) AS corr_budget_vs_rating,
       ROUND(CORR(CAST(budget_usd AS DOUBLE), CAST(award_count AS DOUBLE)), 3) AS corr_budget_vs_awards
FROM movie_performance
WHERE matched_tmdb AND matched_wikidata AND budget_usd IS NOT NULL AND num_ratings >= 10"""),
    "q1_top_awarded_films": (
        "Q1", "Most-awarded films with their budget and MovieLens rating",
        """SELECT title, release_year, budget_tier, budget_usd, avg_rating, num_ratings, award_count, oscar_wins
FROM movie_performance
WHERE matched_tmdb AND matched_wikidata AND budget_usd IS NOT NULL
ORDER BY oscar_wins DESC, award_count DESC, num_ratings DESC
LIMIT 10"""),
    "q2_cast_size_buckets": (
        "Q2", "TMDB revenue and MovieLens audience for each Wikidata cast-size bucket",
        """SELECT cast_size_bucket, movies, avg_cast_size, movies_with_revenue, avg_revenue_usd,
       median_revenue_usd, avg_num_movielens_ratings, avg_movielens_rating
FROM cast_size_summary
ORDER BY cast_size_bucket"""),
    "q2_cast_size_correlation": (
        "Q2", "Correlation of cast size with revenue and with number of MovieLens ratings",
        """SELECT COUNT(*) AS movies,
       ROUND(CORR(CAST(cast_size AS DOUBLE), CAST(revenue_usd AS DOUBLE)), 3) AS corr_cast_vs_revenue,
       ROUND(CORR(CAST(cast_size AS DOUBLE), CAST(num_ratings AS DOUBLE)), 3) AS corr_cast_vs_num_ratings
FROM movie_performance
WHERE matched_tmdb AND matched_wikidata AND cast_size IS NOT NULL AND revenue_usd IS NOT NULL"""),
}


def log(message):
    print(f"[athena] {message}", flush=True)


def run(sql):
    """Start a query, wait for it, and return (columns, rows). Raises on failure."""
    qid = athena.start_query_execution(
        QueryString=sql, QueryExecutionContext={"Database": DATABASE},
        ResultConfiguration={"OutputLocation": OUTPUT})["QueryExecutionId"]
    while True:
        status = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]
        if status["State"] in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(1)
    if status["State"] != "SUCCEEDED":
        raise RuntimeError(status.get("StateChangeReason", status["State"]))

    columns, rows, token = None, [], None
    while True:
        kwargs = {"QueryExecutionId": qid, **({"NextToken": token} if token else {})}
        page = athena.get_query_results(**kwargs)
        if columns is None:
            columns = [c["Name"] for c in page["ResultSet"]["ResultSetMetadata"].get("ColumnInfo", [])]
        rows += [[d.get("VarCharValue") for d in r["Data"]] for r in page["ResultSet"]["Rows"]]
        token = page.get("NextToken")
        if not token:
            break
    if rows and columns and rows[0] == columns:  # Athena returns the header as the first row of a SELECT
        rows = rows[1:]
    return columns, rows


def save_named_queries():
    """Create one saved query per business-question query; skip names that already exist."""
    existing = set()
    try:
        ids = athena.list_named_queries().get("NamedQueryIds", [])
        if ids:
            existing = {q["Name"] for q in athena.batch_get_named_query(NamedQueryIds=ids)["NamedQueries"]}
    except Exception as e:  # listing is optional; creating is what matters
        log(f"could not list saved queries ({e}); creating them anyway")
    for name, (question, description, sql) in QUERIES.items():
        if name in existing:
            log(f"saved query {name} already exists")
            continue
        athena.create_named_query(Name=name, Database=DATABASE, QueryString=sql,
                                  Description=f"{question}: {description}")
        log(f"saved query {name}")


def create_views():
    """Create a view per query. Returns the names that worked."""
    created = []
    for name, (_, _, sql) in QUERIES.items():
        view = f"v_{name}"
        try:
            run(f"CREATE OR REPLACE VIEW {view} AS {sql}")
            created.append(view)
            log(f"view {DATABASE}.{view} created")
        except Exception as e:
            log(f"view {view} not created ({e}); the saved query still answers the question")
    return created


def to_markdown(columns, rows):
    out = "| " + " | ".join(columns) + " |\n|" + "---|" * len(columns) + "\n"
    for r in rows:
        out += "| " + " | ".join("" if v is None else v for v in r) + " |\n"
    return out


def main():
    tables = [t["Name"] for t in glue.get_tables(DatabaseName=DATABASE)["TableList"]]
    log(f"Glue Data Catalog, database {DATABASE}: {tables}")
    missing = {"movie_performance", "budget_tier_summary", "cast_size_summary"} - set(tables)
    if missing:
        sys.exit(f"[athena] gold tables missing from Glue: {missing}")

    save_named_queries()
    views = create_views()

    os.makedirs(OUT_DIR, exist_ok=True)
    md = ["# Athena query results\n", f"Database `{DATABASE}`. Glue tables: {', '.join(tables)}.\n",
          f"Views created: {', '.join(views) if views else 'none (saved queries used instead)'}.\n"]
    failures = []
    for name, (question, description, sql) in QUERIES.items():
        try:
            columns, rows = run(sql)
        except Exception as e:
            failures.append(name)
            log(f"{name} FAILED: {e}")
            continue
        with open(os.path.join(OUT_DIR, f"{name}.csv"), "w", newline="") as f:
            csv.writer(f).writerows([columns] + rows)
        md.append(f"## {question}: {description}\nSaved query `{name}`\n\n```sql\n{sql}\n```\n\n"
                  + to_markdown(columns, rows))
        log(f"{name}: {len(rows)} rows")
        print(to_markdown(columns, rows), flush=True)

    with open(os.path.join(OUT_DIR, "athena_results.md"), "w") as f:
        f.write("\n".join(md))
    with open(os.path.join(OUT_DIR, "summary.json"), "w") as f:
        json.dump({"glue_tables": tables, "views": views, "saved_queries": list(QUERIES),
                   "failed_queries": failures}, f, indent=2)
    if failures:
        sys.exit(f"[athena] queries failed: {failures}")
    log("done")


if __name__ == "__main__":
    main()
