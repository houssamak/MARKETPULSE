"""Small Spark-side jobs used by Airflow without Docker socket access."""

import json
import sys
from datetime import UTC, datetime


def refresh_gold() -> None:
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    from analytics.gold import refresh
    from analytics.storage import Storage
    from config.spark import create_spark_session

    spark = create_spark_session("MarketPulse Airflow Gold")
    try:
        store = Storage.from_env()
        silver = DeltaTable.forPath(spark, store.silver.as_uri())
        latest = silver.history(1).first()
        source_id = silver.detail().first().id
        earliest_version = silver.history().agg(F.min("version")).first()[0]
        gold_path = store.uri("daily")
        rebuild = not DeltaTable.isDeltaTable(spark, gold_path)
        reason = "Gold daily absent"
        if not rebuild:
            target = DeltaTable.forPath(spark, gold_path)
            metadata = json.loads(target.history(1).first().userMetadata or "{}")
            stored_version = metadata.get("version")
            if (metadata.get("silver_id") != source_id or
                    not isinstance(stored_version, int) or
                    stored_version > latest.version or
                    stored_version < earliest_version):
                rebuild = True
                reason = "Identité Silver modifiée ou version source indisponible"
        if rebuild:
            print(f"Reconstruction Gold: {reason}")
        report = refresh(spark, store, rebuild=rebuild, now=datetime.now(UTC))
        print(json.dumps(report, default=str, ensure_ascii=False))
    finally:
        spark.stop()


def train_real() -> None:
    from analytics.features import features, split
    from analytics.model import train
    from analytics.storage import Storage
    from config.spark import create_spark_session

    spark = create_spark_session("MarketPulse Airflow train real")
    try:
        store = Storage.from_env()
        daily = store.read(spark, "daily")
        try:
            datasets = split(features(daily))
        except ValueError as error:
            if "Historique insuffisant" not in str(error):
                raise
            print(f"Réentraînement ignoré: {error}")
            return
        empty = [name for name, frame in datasets.items() if not frame.take(1)]
        if empty:
            print("Réentraînement ignoré; jeux temporels vides: " + ", ".join(empty))
            return
        report = train(spark, store, "real")
        print(json.dumps(report, default=str, ensure_ascii=False))
    finally:
        spark.stop()


def publish_postgres() -> None:
    from analytics.storage import Storage
    from config.spark import create_spark_session
    from postgres_publisher import publish_gold

    spark = create_spark_session("MarketPulse PostgreSQL publication")
    try:
        report = publish_gold(spark, Storage.from_env())
        print(json.dumps(report, default=str, ensure_ascii=False))
    finally:
        spark.stop()


def main() -> None:
    actions = {
        "refresh-gold": refresh_gold,
        "train-real": train_real,
        "publish-postgres": publish_postgres,
    }
    if len(sys.argv) != 2 or sys.argv[1] not in actions:
        raise SystemExit("Usage: spark_jobs.py refresh-gold|train-real|publish-postgres")
    actions[sys.argv[1]]()


if __name__ == "__main__":
    main()
