import os

import pandas as pd
import psycopg2

SCHEMA = """
CREATE TABLE IF NOT EXISTS movies (
    movie_id INT PRIMARY KEY,
    title TEXT,
    genres TEXT
);
CREATE TABLE IF NOT EXISTS ratings_history (
    user_id INT,
    movie_id INT,
    rating REAL,
    ts BIGINT
);
CREATE TABLE IF NOT EXISTS events (
    event_id BIGSERIAL PRIMARY KEY,
    user_id INT,
    movie_id INT,
    rating REAL,
    source TEXT,
    received_at TIMESTAMPTZ DEFAULT now(),
    model_version TEXT,
    hit_knn BOOLEAN,
    hit_popular BOOLEAN,
    latency_ms REAL
);
CREATE TABLE IF NOT EXISTS recommendations (
    id BIGSERIAL PRIMARY KEY,
    user_id INT,
    model_version TEXT,
    movie_ids INT[],
    created_at TIMESTAMPTZ DEFAULT now()
);
CREATE TABLE IF NOT EXISTS model_versions (
    version TEXT PRIMARY KEY,
    n_interactions INT,
    n_items INT,
    published_at TIMESTAMPTZ DEFAULT now()
);
CREATE TABLE IF NOT EXISTS mart_quality (
    bucket TIMESTAMPTZ,
    model_version TEXT,
    events INT,
    hit_rate_knn REAL,
    hit_rate_popular REAL,
    coverage REAL,
    PRIMARY KEY (bucket, model_version)
);
CREATE INDEX IF NOT EXISTS events_received_at_idx ON events (received_at);
CREATE INDEX IF NOT EXISTS recommendations_created_at_idx ON recommendations (created_at);
"""


def connect():
    return psycopg2.connect(
        host=os.environ["POSTGRES_HOST"],
        port=os.environ["POSTGRES_PORT"],
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    )


def query(conn, sql, params=None):
    with conn.cursor() as cur:
        cur.execute(sql, params)
        columns = [c.name for c in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=columns)


def load_interactions(conn):
    return query(conn, """
        SELECT user_id, movie_id FROM (
            SELECT user_id, movie_id, 0 AS part, ts AS ord FROM ratings_history
            UNION ALL
            SELECT user_id, movie_id, 1 AS part, event_id AS ord FROM events
        ) t
        ORDER BY part, ord
    """)