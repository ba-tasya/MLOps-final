import os
from datetime import datetime, timedelta

from airflow.decorators import dag, task


@dag(schedule=timedelta(minutes=10), start_date=datetime(2026, 1, 1), catchup=False, max_active_runs=1,
     tags=["recsys"])
def retrain_model():
    @task
    def train_and_publish():
        import db
        import model

        conn = db.connect()
        interactions = db.load_interactions(conn)
        version = model.publish(model.train(interactions), os.environ["MODELS_DIR"], conn, len(interactions))
        conn.close()
        print(f"published model {version} trained on {len(interactions)} interactions")
        return version

    train_and_publish()


retrain_model()