import os
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd

MIN_ITEM_COUNT = 5
N_NEIGHBORS = 50
HISTORY_LEN = 50
TOP_K = 10
SPLIT_QUANTILE = 0.8


def split_ratings(ratings):
    split_ts = ratings["timestamp"].quantile(SPLIT_QUANTILE)
    history = ratings[ratings["timestamp"] <= split_ts]
    future = ratings[ratings["timestamp"] > split_ts].sort_values("timestamp")
    return history, future


def train(interactions):
    counts = interactions["movie_id"].value_counts()
    items = counts[counts >= MIN_ITEM_COUNT].index.to_numpy()
    df = interactions[interactions["movie_id"].isin(items)].drop_duplicates(["user_id", "movie_id"])

    users = pd.Index(df["user_id"].unique())
    item_index = pd.Index(items)
    matrix = np.zeros((len(users), len(items)), dtype=np.float32)
    matrix[users.get_indexer(df["user_id"]), item_index.get_indexer(df["movie_id"])] = 1

    co_counts = matrix.T @ matrix
    norms = np.sqrt(np.diag(co_counts))
    similarity = co_counts / np.outer(norms, norms)
    np.fill_diagonal(similarity, 0)

    neighbors = np.argsort(-similarity, axis=1)[:, :N_NEIGHBORS]
    sims = np.take_along_axis(similarity, neighbors, axis=1)
    popular = counts.index[:100].to_numpy()
    return {"items": items, "neighbors": neighbors, "sims": sims, "popular": popular}


def publish(knn, models_dir, conn, n_interactions):
    version = datetime.now().strftime("%Y%m%dT%H%M%S")
    models_dir = Path(models_dir)
    np.savez(models_dir / f"{version}.npz", **knn)
    tmp = models_dir / "latest.tmp"
    tmp.write_text(version)
    os.replace(tmp, models_dir / "latest.txt")
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO model_versions (version, n_interactions, n_items) VALUES (%s, %s, %s)",
            (version, n_interactions, len(knn["items"])),
        )
    conn.commit()
    return version


class KnnModel:
    def __init__(self, models_dir, version):
        data = np.load(Path(models_dir) / f"{version}.npz")
        self.version = version
        self.items = data["items"]
        self.neighbors = data["neighbors"]
        self.sims = data["sims"]
        self.popular = data["popular"]
        self.index = {int(m): i for i, m in enumerate(self.items)}

    def popular_recs(self, history, k=TOP_K):
        seen = set(history)
        return [int(m) for m in self.popular if m not in seen][:k]

    def recommend(self, history, k=TOP_K):
        scores = np.zeros(len(self.items), dtype=np.float32)
        for movie_id in history[-HISTORY_LEN:]:
            i = self.index.get(movie_id)
            if i is not None:
                scores[self.neighbors[i]] += self.sims[i]
        for movie_id in set(history):
            i = self.index.get(movie_id)
            if i is not None:
                scores[i] = 0

        top = np.argsort(-scores)[:k]
        recs = [int(self.items[i]) for i in top if scores[i] > 0]
        for movie_id in self.popular_recs(history, k):
            if len(recs) == k:
                break
            if movie_id not in recs:
                recs.append(movie_id)
        return recs