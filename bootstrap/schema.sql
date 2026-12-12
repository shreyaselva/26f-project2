-- MovieLens latest-small schema. Column types follow the CSV files as published:
-- imdb_id stays TEXT so the leading zeros in links.csv are kept exactly as the
-- source has them. Runs on every bootstrap start, so every statement is idempotent.

CREATE TABLE IF NOT EXISTS movies
(
    movie_id INT PRIMARY KEY,
    title    TEXT,
    genres   TEXT
);

CREATE TABLE IF NOT EXISTS ratings
(
    user_id    INT,
    movie_id   INT,
    rating     NUMERIC(2, 1),
    rated_at   BIGINT   -- Unix seconds, as in ratings.csv
);

CREATE TABLE IF NOT EXISTS tags
(
    user_id   INT,
    movie_id  INT,
    tag       TEXT,
    tagged_at BIGINT    -- Unix seconds, as in tags.csv
);

CREATE TABLE IF NOT EXISTS links
(
    movie_id INT PRIMARY KEY,
    imdb_id  TEXT,      -- e.g. '0114709': leading zeros kept
    tmdb_id  INT        -- blank in a few rows -> NULL
);

-- Read-only login for the extract step (least privilege, as in the class lab).
DO
$$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'readonly') THEN
        CREATE ROLE readonly;
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'etluser') THEN
        CREATE USER etluser WITH PASSWORD 'etlpassword';
    END IF;
END
$$;

GRANT CONNECT ON DATABASE movielens TO readonly;
GRANT USAGE ON SCHEMA public TO readonly;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO readonly;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO readonly;
GRANT readonly TO etluser;
