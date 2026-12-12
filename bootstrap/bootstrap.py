"""Step 2: set up the source systems and fill them.

    docker compose up bootstrap      (runs automatically with `docker compose up`)

1. MovieLens latest-small (CSV)  -> Amazon RDS for PostgreSQL `movies-db`, database `movielens`
2. TMDB movie details (JSON API) -> S3 source bucket `movies-source`, tmdb/movies.jsonl
3. Wikidata films (SPARQL JSON)  -> S3 source bucket `movies-source`, wikidata/films.jsonl
4. Baseline row/document counts  -> docs/baseline_counts.json and s3://movies-source/_baseline_counts.json

Every download is cached under data/cache/ (mounted from the repo's data/
folder, which is git-ignored), so a rerun never calls TMDB or Wikidata again
for something it already has. Safe to rerun: populated tables are left alone
and the S3 objects are rewritten at fixed keys.
"""

import csv
import io
import json
import os
import sys
import threading
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

import boto3
import psycopg
import requests
from botocore.exceptions import ClientError

# --- Configuration -----------------------------------------------------------
DB_INSTANCE = "movies-db"
DB_NAME = "movielens"
MASTER_USER = "postgresuser"
MASTER_PASSWORD = "postgrespw"
SOURCE_BUCKET = "movies-source"

CACHE = Path(os.environ.get("CACHE_DIR", "/data/cache"))
DOCS = Path(os.environ.get("DOCS_DIR", "/docs"))

MOVIELENS_URL = "https://files.grouplens.org/datasets/movielens/ml-latest-small.zip"
MOVIELENS_TABLES = {  # table -> (csv file in the zip, columns in CSV order)
    "movies": ("movies.csv", ["movie_id", "title", "genres"]),
    "ratings": ("ratings.csv", ["user_id", "movie_id", "rating", "rated_at"]),
    "tags": ("tags.csv", ["user_id", "movie_id", "tag", "tagged_at"]),
    "links": ("links.csv", ["movie_id", "imdb_id", "tmdb_id"]),
}

TMDB_URL = "https://api.themoviedb.org/3/movie/{}"
TMDB_TOKEN = os.environ.get("TMDB_API_TOKEN", "").strip()
TMDB_WORKERS = 4
TMDB_MAX_PER_SECOND = 8  # TMDB allows ~50/s; stay well under it

WIKIDATA_URL = "https://query.wikidata.org/sparql"
WIKIDATA_BATCH = 200
WIKIDATA_MIN_BATCH = 25  # a batch that keeps timing out is split in half down to this size
# Wikidata's policy asks automated clients for a descriptive User-Agent.
USER_AGENT = "DS4300-course-project/1.0 (educational ELT pipeline; python-requests)"

WIKIDATA_QUERIES = {
    # One row per (film, IMDb ID, TMDB ID): the film's identity.
    "base": """
        SELECT ?film ?filmLabel ?imdb ?tmdb WHERE {
          VALUES ?imdb { %s }
          ?film wdt:P345 ?imdb .
          OPTIONAL { ?film wdt:P4947 ?tmdb . }
          # Many film titles now live under Wikidata's multilingual "mul" label, not "en".
          SERVICE wikibase:label { bd:serviceParam wikibase:language "en,mul". }
        }""",
    # One row per award the film received (P166). rdfs:label is much faster than
    # the label SERVICE on large result sets.
    "awards": """
        SELECT ?film ?imdb ?award ?awardLabel WHERE {
          VALUES ?imdb { %s }
          ?film wdt:P345 ?imdb ;
                wdt:P166 ?award .
          OPTIONAL { ?award rdfs:label ?awardLabel . FILTER(LANG(?awardLabel) = "en") }
        }""",
    # One row per cast member (P161).
    "cast": """
        SELECT ?film ?imdb ?actor ?actorLabel WHERE {
          VALUES ?imdb { %s }
          ?film wdt:P345 ?imdb ;
                wdt:P161 ?actor .
          OPTIONAL { ?actor rdfs:label ?actorLabel . FILTER(LANG(?actorLabel) = "en") }
        }""",
}


def log(message):
    print(f"[bootstrap] {message}", flush=True)


# --- 1. MovieLens -> RDS PostgreSQL --------------------------------------------
def download_movielens():
    """Download the MovieLens zip once; later runs reuse the cached copy."""
    path = CACHE / "ml-latest-small.zip"
    if path.exists():
        log(f"MovieLens zip cached at {path}")
    else:
        log(f"downloading {MOVIELENS_URL}")
        resp = requests.get(MOVIELENS_URL, timeout=120)
        resp.raise_for_status()
        path.write_bytes(resp.content)
    return path


def ensure_rds_instance():
    """Create the RDS instance if needed and return its endpoint once it is available."""
    rds = boto3.client("rds")
    try:
        rds.create_db_instance(
            DBInstanceIdentifier=DB_INSTANCE,
            Engine="postgres",
            DBInstanceClass="db.t3.micro",
            AllocatedStorage=20,
            DBName=DB_NAME,
            MasterUsername=MASTER_USER,
            MasterUserPassword=MASTER_PASSWORD,
        )
        log(f"creating RDS instance {DB_INSTANCE}")
    except ClientError as e:
        if e.response["Error"]["Code"] not in ("DBInstanceAlreadyExists", "DBInstanceAlreadyExistsFault"):
            raise
        log(f"RDS instance {DB_INSTANCE} exists")

    while True:
        db = rds.describe_db_instances(DBInstanceIdentifier=DB_INSTANCE)["DBInstances"][0]
        if db["DBInstanceStatus"] == "available":
            endpoint = db["Endpoint"]
            log(f"RDS instance available at {endpoint['Address']}:{endpoint['Port']}")
            return endpoint
        time.sleep(2)


def connect(endpoint):
    """Connect as the master user, waiting for Postgres inside the instance to accept connections."""
    deadline = time.monotonic() + 120
    while True:
        try:
            return psycopg.connect(
                host=endpoint["Address"], port=endpoint["Port"], dbname=DB_NAME,
                user=MASTER_USER, password=MASTER_PASSWORD, autocommit=True,
            )
        except psycopg.OperationalError:
            if time.monotonic() > deadline:
                raise
            time.sleep(2)


def load_movielens(conn, zip_path):
    """Create the tables and bulk-load each CSV as-is with COPY (no transformation)."""
    with conn.cursor() as cur:
        cur.execute(Path(__file__).with_name("schema.sql").read_text())
        with zipfile.ZipFile(zip_path) as zf:
            for table, (filename, columns) in MOVIELENS_TABLES.items():
                cur.execute(f"SELECT count(*) FROM {table}")
                if cur.fetchone()[0] > 0:
                    log(f"table {table} already populated")
                    continue
                data = zf.read(f"ml-latest-small/{filename}")
                sql = f"COPY {table} ({', '.join(columns)}) FROM STDIN WITH (FORMAT csv, HEADER true)"
                with cur.copy(sql) as copy:
                    copy.write(data)
                log(f"loaded {filename} into {table}")


def postgres_counts(conn):
    with conn.cursor() as cur:
        counts = {}
        for table in MOVIELENS_TABLES:
            cur.execute(f"SELECT count(*) FROM {table}")
            counts[table] = cur.fetchone()[0]
        return counts


def read_links(zip_path):
    """Return (tmdb_ids, imdb_ids) from links.csv, read as text so leading zeros survive."""
    with zipfile.ZipFile(zip_path) as zf:
        text = zf.read("ml-latest-small/links.csv").decode("utf-8")
    tmdb_ids, imdb_ids = [], []
    for row in csv.DictReader(io.StringIO(text)):
        if row["tmdbId"].strip():
            tmdb_ids.append(int(row["tmdbId"]))
        if row["imdbId"].strip():
            imdb_ids.append("tt" + row["imdbId"].strip().zfill(7))
    return sorted(set(tmdb_ids)), sorted(set(imdb_ids))


# --- S3 helpers ----------------------------------------------------------------
def ensure_bucket(s3, bucket):
    try:
        s3.head_bucket(Bucket=bucket)
    except ClientError:
        s3.create_bucket(Bucket=bucket)
        log(f"created s3://{bucket}")


def put_jsonl(s3, key, docs):
    """Write documents as JSON Lines at a fixed key, so a rerun overwrites instead of duplicating."""
    body = "\n".join(json.dumps(d, ensure_ascii=False) for d in docs).encode("utf-8")
    s3.put_object(Bucket=SOURCE_BUCKET, Key=key, Body=body)
    log(f"wrote {len(docs)} documents to s3://{SOURCE_BUCKET}/{key}")


# --- 2. TMDB -> S3 -----------------------------------------------------------------
class RateLimiter:
    """Allow at most `per_second` calls per second across all threads."""

    def __init__(self, per_second):
        self.interval = 1.0 / per_second
        self.lock = threading.Lock()
        self.next_time = time.monotonic()

    def wait(self):
        with self.lock:
            now = time.monotonic()
            if now < self.next_time:
                time.sleep(self.next_time - now)
            self.next_time = max(now, self.next_time) + self.interval


def fetch_tmdb(session, limiter, tmdb_id, cache_dir):
    """Fetch one movie, using the cache when possible. Returns (status, document or None)."""
    path = cache_dir / f"{tmdb_id}.json"
    if path.exists():
        cached = json.loads(path.read_text())
        return cached["status"], cached.get("body")

    for attempt in range(5):
        limiter.wait()
        try:
            resp = session.get(TMDB_URL.format(tmdb_id), params={"language": "en-US"}, timeout=30)
        except requests.RequestException:
            time.sleep(2 ** attempt)
            continue
        if resp.status_code == 429:  # too many requests: back off and retry
            time.sleep(int(resp.headers.get("Retry-After", 2 ** attempt)))
            continue
        if resp.status_code >= 500:
            time.sleep(2 ** attempt)
            continue
        body = resp.json() if resp.status_code == 200 else None
        # Cache 404s too, so a movie TMDB doesn't have is never requested again.
        path.write_text(json.dumps({"status": resp.status_code, "body": body}))
        return resp.status_code, body
    return "error", None


def load_tmdb(s3, tmdb_ids):
    cache_dir = CACHE / "tmdb"
    cache_dir.mkdir(parents=True, exist_ok=True)
    missing = [i for i in tmdb_ids if not (cache_dir / f"{i}.json").exists()]

    if missing and not TMDB_TOKEN:
        sys.exit(
            f"[bootstrap] {len(missing)} TMDB movies are not cached and TMDB_API_TOKEN is not set. "
            "Add TMDB_API_TOKEN=<API Read Access Token> to .env, then rerun."
        )

    session = requests.Session()
    session.headers.update({"Authorization": f"Bearer {TMDB_TOKEN}", "Accept": "application/json"})
    if missing:
        # Check the token once before starting thousands of requests.
        check = session.get(TMDB_URL.format(missing[0]), timeout=30)
        if check.status_code == 401:
            sys.exit("[bootstrap] TMDB rejected the token (401). Use the 'API Read Access Token' in .env.")
        est = len(missing) / TMDB_MAX_PER_SECOND / 60
        log(f"fetching {len(missing)} TMDB movies ({len(tmdb_ids) - len(missing)} cached), about {est:.0f} min")

    limiter = RateLimiter(TMDB_MAX_PER_SECOND)
    docs, statuses = [], {}
    done = 0
    with ThreadPoolExecutor(TMDB_WORKERS) as pool:
        for status, body in pool.map(lambda i: fetch_tmdb(session, limiter, i, cache_dir), tmdb_ids):
            statuses[str(status)] = statuses.get(str(status), 0) + 1
            if body is not None:
                docs.append(body)
            done += 1
            if done % 500 == 0:
                log(f"TMDB progress: {done}/{len(tmdb_ids)}")

    log(f"TMDB responses by HTTP status: {statuses}")
    put_jsonl(s3, "tmdb/movies.jsonl", docs)
    return len(docs), statuses


# --- 3. Wikidata -> S3 -------------------------------------------------------------
class SparqlFailed(Exception):
    pass


def run_sparql(session, query, attempts=3):
    for attempt in range(attempts):
        try:
            resp = session.post(WIKIDATA_URL, data={"query": query}, timeout=90)
        except requests.RequestException:
            time.sleep(5 * (attempt + 1))
            continue
        if resp.status_code == 429:
            time.sleep(int(resp.headers.get("Retry-After", 30)))
            continue
        if resp.status_code >= 500:
            time.sleep(5 * (attempt + 1))
            continue
        resp.raise_for_status()
        try:
            return resp.json()["results"]["bindings"]
        except ValueError:
            # Wikidata stops a query at 60 s but still answers 200 with the JSON
            # cut off part-way. Treat that as a timeout.
            log("Wikidata response was cut off (query timeout); retrying")
            time.sleep(5 * (attempt + 1))
    raise SparqlFailed()


def fetch_batch(session, name, template, batch):
    """Run one query for a batch of IMDb IDs, splitting the batch in half if it keeps timing out."""
    values = " ".join(f'"{i}"' for i in batch)
    try:
        return run_sparql(session, template % values)
    except SparqlFailed:
        if len(batch) <= WIKIDATA_MIN_BATCH:
            raise RuntimeError(f"Wikidata '{name}' query failed even for {len(batch)} IDs")
        half = len(batch) // 2
        log(f"splitting a {len(batch)}-ID '{name}' batch in two")
        time.sleep(1.5)
        left = fetch_batch(session, name, template, batch[:half])
        time.sleep(1.5)
        return left + fetch_batch(session, name, template, batch[half:])


def qid(uri):
    return uri.rsplit("/", 1)[-1]  # http://www.wikidata.org/entity/Q123 -> Q123


def load_wikidata(s3, imdb_ids):
    cache_dir = CACHE / "wikidata"
    cache_dir.mkdir(parents=True, exist_ok=True)
    session = requests.Session()
    session.headers.update({"User-Agent": USER_AGENT, "Accept": "application/sparql-results+json"})

    batches = [imdb_ids[i:i + WIKIDATA_BATCH] for i in range(0, len(imdb_ids), WIKIDATA_BATCH)]
    rows = {name: [] for name in WIKIDATA_QUERIES}
    fetched = 0
    for name, template in WIKIDATA_QUERIES.items():
        for n, batch in enumerate(batches):
            # Batch size is in the file name, so changing it never mixes up cached batches.
            path = cache_dir / f"{name}_b{WIKIDATA_BATCH}_{n:03d}.json"
            if not path.exists():
                path.write_text(json.dumps(fetch_batch(session, name, template, batch)))
                fetched += 1
                time.sleep(1.5)  # be polite between queries
                if fetched % 10 == 0:
                    log(f"Wikidata progress: {fetched} queries run")
            rows[name].extend(json.loads(path.read_text()))
    log(f"Wikidata: ran {fetched} SPARQL queries ({len(batches) * len(WIKIDATA_QUERIES) - fetched} cached)")

    # One document per (Wikidata item, IMDb ID), with awards and cast as nested arrays.
    films = {}
    for r in rows["base"]:
        key = (qid(r["film"]["value"]), r["imdb"]["value"])
        film = films.setdefault(key, {
            "wikidata_id": key[0],
            "label": r.get("filmLabel", {}).get("value"),
            "imdb_id": key[1],
            "tmdb_ids": [],
            "awards": [],
            "cast": [],
        })
        if "tmdb" in r and r["tmdb"]["value"] not in film["tmdb_ids"]:
            film["tmdb_ids"].append(r["tmdb"]["value"])
    for name, field, label in (("awards", "award", "awardLabel"), ("cast", "actor", "actorLabel")):
        for r in rows[name]:
            film = films.get((qid(r["film"]["value"]), r["imdb"]["value"]))
            if film is None:
                continue
            entry = {"id": qid(r[field]["value"]), "label": r.get(label, {}).get("value")}
            if entry not in film[name]:
                film[name].append(entry)

    docs = list(films.values())
    put_jsonl(s3, "wikidata/films.jsonl", docs)
    return len(docs)


# --- 4. Baseline counts --------------------------------------------------------------
def save_baseline(s3, counts):
    body = json.dumps(counts, indent=2)
    s3.put_object(Bucket=SOURCE_BUCKET, Key="_baseline_counts.json", Body=body.encode())
    DOCS.mkdir(parents=True, exist_ok=True)
    (DOCS / "baseline_counts.json").write_text(body + "\n")
    log("baseline counts:\n" + body)


def main():
    CACHE.mkdir(parents=True, exist_ok=True)
    s3 = boto3.client("s3")
    ensure_bucket(s3, SOURCE_BUCKET)

    zip_path = download_movielens()
    endpoint = ensure_rds_instance()
    with connect(endpoint) as conn:
        load_movielens(conn, zip_path)
        pg_counts = postgres_counts(conn)

    tmdb_ids, imdb_ids = read_links(zip_path)
    tmdb_docs, tmdb_statuses = load_tmdb(s3, tmdb_ids)
    wikidata_docs = load_wikidata(s3, imdb_ids)

    save_baseline(s3, {
        "recorded_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "rds_postgres": {f"movielens.{t}": c for t, c in pg_counts.items()},
        "s3_movies_source": {
            "tmdb/movies.jsonl": tmdb_docs,
            "wikidata/films.jsonl": wikidata_docs,
        },
        "notes": {
            "distinct_tmdb_ids_requested": len(tmdb_ids),
            "tmdb_http_status_counts": tmdb_statuses,
            "distinct_imdb_ids_queried_in_wikidata": len(imdb_ids),
        },
    })
    log("done")


if __name__ == "__main__":
    main()
