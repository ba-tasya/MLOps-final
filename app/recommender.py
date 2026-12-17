import json
import logging
import os
import threading
import time
from contextlib import asynccontextmanager
from pathlib import Path

from confluent_kafka import Consumer, Producer
from fastapi import FastAPI, HTTPException
from prometheus_client import Counter, Gauge, Histogram, make_asgi_app
from pydantic import BaseModel

import db
import model

Path("/app/logs").mkdir(exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s recommender: %(message)s",
    handlers=[logging.FileHandler("/app/logs/recommender.log"), logging.StreamHandler()],
)
log = logging.getLogger()

MODELS_DIR = Path(os.environ.get("MODELS_DIR", "/models"))
KAFKA_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = os.environ.get("KAFKA_EVENTS_TOPIC", "events")

EVENTS = Counter("recsys_events_total", "Processed watch events")
HITS = Counter("recsys_hits_total", "Events where the watched movie was in the top-10 shown before", ["model"])
PROCESSING = Histogram("recsys_processing_seconds", "Time to process one event",
                       buckets=[0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25])
ERRORS = Counter("recsys_errors_total", "Events that failed to process")
RELOADS = Counter("recsys_model_reloads_total", "Model reloads without restart")
REQUESTS = Counter("recsys_api_requests_total", "API requests", ["endpoint"])
USERS = Gauge("recsys_known_users", "Users with history in memory")
HITS.labels("knn")
HITS.labels("popular")

lock = threading.Lock()
state = {"model": None, "histories": {}, "titles": {}}


def load_state():
    conn = db.connect()
    titles = db.query(conn, "SELECT movie_id, title FROM movies")
    interactions = db.load_interactions(conn)
    conn.close()
    state["titles"] = dict(zip(titles["movie_id"], titles["title"]))
    for user_id, movie_id in interactions.itertuples(index=False):
        state["histories"].setdefault(user_id, []).append(movie_id)
    USERS.set(len(state["histories"]))
    log.info("loaded %d users and %d interactions", len(state["histories"]), len(interactions))


def watch_model():
    while True:
        latest = MODELS_DIR / "latest.txt"
        if latest.exists():
            version = latest.read_text().strip()
            current = state["model"]
            if current is None or current.version != version:
                new_model = model.KnnModel(MODELS_DIR, version)
                with lock:
                    state["model"] = new_model
                RELOADS.inc()
                log.info("model %s loaded", version)
        time.sleep(5)


def process_event(conn, event):
    start = time.perf_counter()
    user_id, movie_id = int(event["user_id"]), int(event["movie_id"])
    with lock:
        knn = state["model"]
        history = state["histories"].setdefault(user_id, [])
        hit_knn = movie_id in knn.recommend(history)
        hit_popular = movie_id in knn.popular_recs(history)
        history.append(movie_id)
        recs = knn.recommend(history)
    latency = time.perf_counter() - start

    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO events (user_id, movie_id, rating, source, model_version, hit_knn, hit_popular, latency_ms) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
            (user_id, movie_id, event.get("rating"), event.get("source"), knn.version, hit_knn, hit_popular,
             latency * 1000),
        )
        cur.execute(
            "INSERT INTO recommendations (user_id, model_version, movie_ids) VALUES (%s, %s, %s)",
            (user_id, knn.version, recs),
        )
    conn.commit()

    EVENTS.inc()
    HITS.labels("knn").inc(hit_knn)
    HITS.labels("popular").inc(hit_popular)
    PROCESSING.observe(latency)
    USERS.set(len(state["histories"]))


def consume():
    while state["model"] is None:
        time.sleep(1)
    conn = db.connect()
    consumer = Consumer({
        "bootstrap.servers": KAFKA_SERVERS,
        "group.id": "recommender",
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe([TOPIC])
    log.info("consuming topic %s", TOPIC)
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            log.error("kafka error: %s", msg.error())
            continue
        try:
            process_event(conn, json.loads(msg.value()))
        except Exception:
            ERRORS.inc()
            conn.rollback()
            log.exception("failed to process event %s", msg.value())


class WatchEvent(BaseModel):
    user_id: int
    movie_id: int
    rating: float = 4.0


@asynccontextmanager
async def lifespan(app):
    load_state()
    threading.Thread(target=watch_model, daemon=True).start()
    threading.Thread(target=consume, daemon=True).start()
    yield


app = FastAPI(title="Movie recommender", description="item-kNN recommendations for MovieLens users", lifespan=lifespan)
app.mount("/metrics", make_asgi_app())
producer = Producer({"bootstrap.servers": KAFKA_SERVERS})


@app.get("/health")
def health():
    current = state["model"]
    return {"status": "ok" if current else "loading", "model_version": current.version if current else None}


@app.get("/recommendations/{user_id}")
def recommendations(user_id: int, k: int = model.TOP_K):
    REQUESTS.labels("recommendations").inc()
    if state["model"] is None:
        raise HTTPException(503, "model is not loaded yet")
    with lock:
        knn = state["model"]
        history = list(state["histories"].get(user_id, []))
        recs = knn.recommend(history, k)
    return {
        "user_id": user_id,
        "model_version": knn.version,
        "history_len": len(history),
        "items": [{"movie_id": m, "title": state["titles"].get(m)} for m in recs],
    }


@app.post("/events")
def send_event(event: WatchEvent):
    REQUESTS.labels("events").inc()
    if event.movie_id not in state["titles"]:
        raise HTTPException(404, "unknown movie_id")
    payload = event.model_dump() | {"source": "ui"}
    producer.produce(TOPIC, key=str(event.user_id), value=json.dumps(payload))
    if producer.flush(5) > 0:
        raise HTTPException(503, "kafka is not available")
    log.info("event from ui: %s", payload)
    return {"status": "queued", "event": payload}