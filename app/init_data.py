import logging
import os
from pathlib import Path

import pandas as pd
from psycopg2.extras import execute_values

import db
import model

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s init: %(message)s")
log = logging.getLogger()

DATA_DIR = Path(os.environ.get("DATA_DIR", "/data"))
MODELS_DIR = Path(os.environ.get("MODELS_DIR", "/models"))


def main():
    conn = db.connect()
    with conn.cursor() as cur:
        cur.execute(db.SCHEMA)
        cur.execute("SELECT count(*) FROM movies")
        loaded = cur.fetchone()[0] > 0
    conn.commit()

    if not loaded:
        movies = pd.read_csv(DATA_DIR / "movies.csv")
        ratings = pd.read_csv(DATA_DIR / "ratings.csv")
        history, future = model.split_ratings(ratings)
        with conn.cursor() as cur:
            execute_values(cur, "INSERT INTO movies VALUES %s", movies.itertuples(index=False))
            execute_values(cur, "INSERT INTO ratings_history VALUES %s", history.itertuples(index=False))
        conn.commit()
        log.info("loaded %d movies, %d history ratings, %d future events left for the simulator",
                 len(movies), len(history), len(future))

    if not (MODELS_DIR / "latest.txt").exists():
        interactions = db.load_interactions(conn)
        version = model.publish(model.train(interactions), MODELS_DIR, conn, len(interactions))
        log.info("initial model %s trained on %d interactions", version, len(interactions))
    conn.close()


if __name__ == "__main__":
    main()