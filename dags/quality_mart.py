from datetime import datetime, timedelta

from airflow.decorators import dag, task

MART_SQL = """
WITH ev AS (
    SELECT date_bin('5 minutes', received_at, TIMESTAMPTZ '2000-01-01') AS bucket, model_version,
           count(*) AS events, avg(hit_knn::int) AS hit_rate_knn, avg(hit_popular::int) AS hit_rate_popular
    FROM events
    GROUP BY 1, 2
),
rec AS (
    SELECT date_bin('5 minutes', created_at, TIMESTAMPTZ '2000-01-01') AS bucket, model_version,
           count(DISTINCT movie_id) AS items
    FROM recommendations, unnest(movie_ids) AS x(movie_id)
    GROUP BY 1, 2
)
INSERT INTO mart_quality
SELECT ev.bucket, ev.model_version, ev.events, ev.hit_rate_knn, ev.hit_rate_popular,
       coalesce(rec.items, 0)::real / (SELECT count(*) FROM movies)
FROM ev LEFT JOIN rec USING (bucket, model_version)
ON CONFLICT (bucket, model_version) DO UPDATE SET
    events = EXCLUDED.events,
    hit_rate_knn = EXCLUDED.hit_rate_knn,
    hit_rate_popular = EXCLUDED.hit_rate_popular,
    coverage = EXCLUDED.coverage
"""


@dag(schedule=timedelta(minutes=5), start_date=datetime(2026, 1, 1), catchup=False, max_active_runs=1,
     tags=["recsys"])
def quality_mart():
    @task
    def build_mart():
        import db

        conn = db.connect()
        with conn.cursor() as cur:
            cur.execute(MART_SQL)
            print(f"upserted {cur.rowcount} rows into mart_quality")
        conn.commit()
        conn.close()

    build_mart()


quality_mart()