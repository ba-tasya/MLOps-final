import json
import logging
import os
import time

import pandas as pd
from confluent_kafka import Producer

import model

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s simulator: %(message)s")
log = logging.getLogger()

DATA_DIR = os.environ.get("DATA_DIR", "/data")
TOPIC = os.environ.get("KAFKA_EVENTS_TOPIC", "events")
INTERVAL = float(os.environ.get("SEND_INTERVAL_SECONDS", "0.2"))


def main():
    _, future = model.split_ratings(pd.read_csv(f"{DATA_DIR}/ratings.csv"))
    producer = Producer({"bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")})
    log.info("sending %d events every %.2f s", len(future), INTERVAL)

    for i, row in enumerate(future.itertuples(index=False), start=1):
        event = {"user_id": int(row.userId), "movie_id": int(row.movieId), "rating": float(row.rating),
                 "source": "simulator"}
        producer.produce(TOPIC, key=str(event["user_id"]), value=json.dumps(event))
        producer.poll(0)
        if i % 500 == 0:
            log.info("sent %d events", i)
        time.sleep(INTERVAL)
    producer.flush()
    log.info("all events sent")


if __name__ == "__main__":
    main()