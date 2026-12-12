# DS 4300 Project 2 — Plan

## Datasets
| # | Dataset | Source | Format | Join key |
|---|---------|--------|--------|----------|
| 1 | MovieLens latest-small | https://files.grouplens.org/datasets/movielens/ml-latest-small.zip | CSV (movies, ratings, tags, links) | movieId (internal); imdbId / tmdbId via links.csv |
| 2 | TMDB movie details | https://api.themoviedb.org/3/movie/{tmdbId} | JSON (one per movie) | id = links.tmdbId |
| 3 | Wikidata film facts | https://query.wikidata.org/sparql (SPARQL, CC0 license) | JSON | P345 (IMDb ID) = 'tt' + lpad(links.imdbId, 7, '0'); P4947 (TMDB ID) as cross-check |

### Third dataset
- **Source:** Wikidata Query Service (Wikimedia Foundation)
- **Name:** Wikidata film entities: awards received (P166), cast members (P161)
- **Join key:** IMDb ID (P345) to MovieLens `links.imdbId`. MovieLens stores imdbId as a number with the leading zeros dropped, so it is rebuilt as 'tt' + a zero-padded 7-digit string.

## Business Questions
1. **Do higher-budget films earn higher ratings and more awards?** Grouping films by budget tier (TMDB budget), how do average MovieLens ratings and award wins (Wikidata) change?
2. **Do films with larger casts gross more commercially and draw bigger audiences?** How does cast size (Wikidata cast members) relate to box-office revenue (TMDB) and audience reach (number of MovieLens ratings)?

## Initial Pipeline Plan
**Infrastructure:** Floci (local AWS emulator: S3, RDS, Glue, Athena) + spark-iceberg container, adapted from the DS 4300 class repo.

**Source systems**
- Amazon RDS for PostgreSQL <- MovieLens CSVs: already in linked tables (movieId keys), so a relational database fits.
- Amazon S3 source bucket `movies-source` <- TMDB and Wikidata API responses as JSON Lines: nested, semi-structured JSON, the same approach used for page-view events in the class lab.

**Medallion layers**
- Bronze: raw extracts at `s3://lake/raw/<dataset>/<YYYY-MM-DD>/` + `manifest.json` (source system, extract time, file names, row counts). Python (boto3 + psycopg). Re-runs on the same day are safe: the day's prefix is deleted before writing.
- Silver: cleaned Iceberg tables in Glue database `silver` (Spark). Explicit schemas; TMDB genres and Wikidata awards/cast exploded into child tables (`movie_genres`, `movie_awards`, `movie_cast`); join keys normalized (trim, case, zero-pad imdbId); duplicates removed and counted.
- Gold: curated Iceberg tables in Glue database `gold` (Spark): `movie_performance` (one row per movie: budget, revenue, budget tier, average rating, number of ratings, award wins, cast size) and `budget_tier_summary` (one row per budget tier).

**Serve:** Athena views over the gold tables, at least one per business question.

**Orchestration:** `docker compose up` runs in order: floci -> bootstrap (download sources, load RDS + S3) -> extract to bronze -> Spark clean -> Spark curate -> validate -> Athena views.

## Known limitations
- Wikidata usually lists only notable/top-billed cast, so "cast size" means notable cast members. TMDB's full credits count can be used as a cross-check.

## Responsible API use
- TMDB: throttled to ~5 requests/second; every response saved locally and never fetched twice.
- Wikidata: ~20 batched SPARQL queries (~500 IDs each) per property, with a descriptive User-Agent header.
