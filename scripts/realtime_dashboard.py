"""Run the existing Kafka->Bronze job with transactional PostgreSQL publication."""

import argparse


def main() -> None:
    from config.paths import LakehousePaths, settings
    from config.spark import create_spark_session
    from lakehouse.streaming import consume
    from scripts.publish_realtime import publish, publish_existing

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--available-now", action="store_true")
    arguments = parser.parse_args()
    paths, env = LakehousePaths.from_env(), settings()
    spark = create_spark_session("MarketPulse realtime dashboard", extra_packages=[
        "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.5",
    ])
    try:
        publish_existing(spark, paths)
        consume(spark, paths, env.get("MP_KAFKA_BOOTSTRAP_SERVERS") or "kafka:9092",
                env.get("MP_KAFKA_TOPIC") or "marketpulse.bars.v1", arguments.available_now,
                on_bronze_batch=publish)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
