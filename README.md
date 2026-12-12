# DS 4300 Project 2: Movies

An ELT pipeline that combines **MovieLens** ratings, **TMDB** budgets and revenue, and **Wikidata** awards and cast to answer two questions:

1. Do higher-budget films earn higher ratings and more awards?
2. Do films with larger casts gross more commercially?

The full plan is in [`docs/plan.md`](docs/plan.md).

## Architecture

| Layer | Where | Built by |
|---|---|---|
| Source systems | RDS PostgreSQL `movies-db` (MovieLens); S3 bucket `movies-source` (TMDB + Wikidata JSON Lines) | `bootstrap/bootstrap.py` |
| Bronze | `s3://lake/raw/<dataset>/<YYYY-MM-DD>/` + `manifest.json` | `extract/extract.py` |
| Silver | Iceberg tables in Glue database `silver` | `jobs/clean.py` (Spark) |
| Gold | Iceberg tables in Glue database `gold`: `movie_performance`, `budget_tier_summary`, `cast_size_summary` | `jobs/curate.py` (Spark) |
| Validation | `docs/validation_report.json`, `docs/record_traces.md` | `jobs/validate.py` (Spark) |
| Serve | Athena views `v_q1_*`, `v_q2_*` and saved queries | `jobs/serve_athena.py` |

All AWS services (S3, RDS, Glue, Athena) are emulated locally by Floci.

## How to run

Requirements: Docker Desktop (running).

1. Create your `.env` file:
   ```bash
   cp .env.example .env
   ```
2. Get the data (choose one):
   - **Option A (recommended, no API key needed):** download `ds4300-project2-cache.zip` from **https://drive.google.com/file/d/1gI7lgmqY2t5S5vlYttWaXJbJNaeZNtr4/view?usp=sharing** into this folder, then unzip it so the folders are `data/cache/tmdb/`, `data/cache/wikidata/` and `data/cache/ml-latest-small.zip`:
     ```bash
     unzip ds4300-project2-cache.zip
     ```
   - **Option B:** get a free TMDB "API Read Access Token" at https://www.themoviedb.org/settings/api and add it to `.env`:
     ```
     TMDB_API_TOKEN=your_token_here
     ```
     MovieLens and Wikidata need no key. A run with no cache takes about 30 minutes because of API rate limits.
3. Run the whole pipeline:
   ```bash
   docker compose up --build
   ```
   The services run in order: `floci` -> `bootstrap` -> `extract` -> `transform` (clean -> curate -> validate -> Athena). It is finished when the logs print `[transform] done`.
4. To start over from nothing:
   ```bash
   docker compose down -v
   ```

## Outputs (written to `docs/`)

| File | What it shows |
|---|---|
| `baseline_counts.json` | Row counts in the source systems |
| `manifests/*.json` | Bronze manifests: files, bytes, sha256, row counts vs. source |
| `cleaning_report.json` | Silver tables: rows in/out, duplicates, NULL conversions, what a row means |
| `join_report.json` | Failed joins on each side, with reasons |
| `validation_report.json` | Row counts raw -> silver -> gold, key NULL/uniqueness checks |
| `record_traces.md` | 3 movies traced by hand from source to gold |
| `athena_results/` | Results of the Athena views (CSV + `athena_results.md`) |

## Data sources and licenses

- MovieLens latest-small, GroupLens Research (https://grouplens.org/datasets/movielens/)
- TMDB API. This product uses the TMDB API but is not endorsed or certified by TMDB.
- Wikidata Query Service (CC0)

## Credits

Docker/Spark/Floci configuration adapted from the DS 4300 course repo (NU-DS4300/intro-DE-floci).
