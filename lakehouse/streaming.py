"""Read Kafka envelopes and commit Bronze micro-batches by Kafka offset."""

import argparse
from collections.abc import Callable

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, functions as F

from config.paths import LakehousePaths, settings
from config.spark import create_spark_session
from contracts.spark_schemas import RAW_STREAM
from lakehouse.historical import _METADATA


def decode(messages: DataFrame) -> DataFrame:
    """Keep the original Kafka value when the envelope cannot be decoded."""
    raw = messages.withColumn("wire", F.col("value").cast("string")).withColumn(
        "meta", F.from_json("wire", _METADATA)
    )
    valid = F.array_contains(F.json_object_keys("wire"), "payload")
    for field in _METADATA:
        valid &= F.col(f"meta.{field.name}").isNotNull()
    payload = F.coalesce(F.get_json_object("wire", "$.payload"), F.lit("null"))
    meta = []
    for field in _METADATA:
        fallback = F.coalesce("timestamp", F.current_timestamp()) if field.name == "received_at" else F.lit("unknown")
        if field.name == "event_id":
            fingerprint = F.sha2(F.concat_ws(":", "topic", "partition", "offset"), 256)
            fallback = F.regexp_replace(F.substring(fingerprint, 1, 32),
                                        r"^(.{8})(.{4})(.{4})(.{4})(.{12})$", "$1-$2-$3-$4-$5")
        meta.append(F.when(valid, F.col(f"meta.{field.name}")).otherwise(fallback).alias(field.name))
    return raw.select(
        *meta, F.when(valid, payload).otherwise(F.coalesce("wire", F.lit("null"))).alias("raw_payload"),
        F.col("topic").alias("kafka_topic"), F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"), F.col("timestamp").alias("kafka_timestamp"),
    ).select(*RAW_STREAM.fieldNames())


def run(available_now: bool) -> None:
    paths = LakehousePaths.from_env()
    env = settings()
    spark = create_spark_session(
        "MarketPulse Bronze streaming",
        extra_packages=["org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.5"],
    )
    try:
        consume(spark, paths, env.get("MP_KAFKA_BOOTSTRAP_SERVERS") or "localhost:9092",
                env.get("MP_KAFKA_TOPIC") or "marketpulse.bars.v1", available_now)
    finally:
        spark.stop()


def consume(spark: SparkSession, paths: LakehousePaths, brokers: str, topic: str,
            available_now: bool, on_bronze_batch: Callable[[DataFrame], object] | None = None) -> None:
    """Use persistent offsets and de-duplicate retries by topic, partition and offset."""
    destination = paths.bronze_stream.as_uri()

    def write(batch: DataFrame, _batch_id: int) -> None:
        if batch.isEmpty():
            return
        rows = batch.withColumn("received_date", F.to_date("received_at"))
        if DeltaTable.isDeltaTable(spark, destination):
            (DeltaTable.forPath(spark, destination).alias("stored")
             .merge(rows.alias("incoming"), "stored.kafka_topic = incoming.kafka_topic AND "
                    "stored.kafka_partition = incoming.kafka_partition AND stored.kafka_offset = incoming.kafka_offset")
             .whenNotMatchedInsertAll().execute())
        else:
            rows.write.format("delta").partitionBy("received_date").save(destination)
        if on_bronze_batch is not None:
            # A failed publication fails the batch: retry uses the same transport key.
            on_bronze_batch(rows)

    query = None
    try:
        messages = (spark.readStream.format("kafka")
                    .option("kafka.bootstrap.servers", brokers)
                    .option("subscribe", topic)
                    .option("startingOffsets", "earliest")
                    .option("maxOffsetsPerTrigger", 10000).load())
        writer = (decode(messages).writeStream.foreachBatch(write)
                  .option("checkpointLocation", (paths.checkpoints / "bronze-stream").as_uri()))
        if available_now:
            writer = writer.trigger(availableNow=True)
        query = writer.start()
        query.awaitTermination()
    finally:
        if query and query.isActive:
            query.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--available-now", action="store_true")
    run(parser.parse_args().available_now)
