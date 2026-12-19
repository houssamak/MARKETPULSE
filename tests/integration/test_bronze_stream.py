"""Kafka offsets, malformed messages and restart with real Spark and Delta."""

import os
from itertools import islice
from uuid import uuid4

import pytest
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from config.paths import LakehousePaths
from config.spark import create_spark_session
from ingestion.realtime import replay, spool
from lakehouse.streaming import consume

BROKERS = os.getenv("MP_TEST_KAFKA_BROKERS")


@pytest.mark.skipif(not BROKERS, reason="Set MP_TEST_KAFKA_BROKERS to an isolated Kafka")
def test_stream_restart(tmp_path, monkeypatch) -> None:
    original = LakehousePaths.from_env()
    inbox = os.getenv("MP_TEST_NIFI_SPOOL")
    topic = "marketpulse.bars.v1" if inbox else "marketpulse.test." + uuid4().hex
    if not inbox:
        admin = AdminClient({"bootstrap.servers": BROKERS})
        admin.create_topics(
            [NewTopic(topic, num_partitions=2, replication_factor=1)]
        )[topic].result(timeout=30)
    producer = Producer({"bootstrap.servers": BROKERS})
    sample = tmp_path / "replay.jsonl"
    with next(original.raw_history.rglob("*.jsonl")).open(encoding="utf-8") as stream:
        sample.write_text("".join(islice(stream, 5)), encoding="utf-8")
    seen = []
    if inbox:
        from pathlib import Path
        send = spool(Path(inbox))
    else:
        send = lambda value: producer.produce(topic, value.model_dump_json(), key=value.kafka_key)

    def emit(value):
        seen.append(str(value.event_id))
        send(value)

    assert replay([sample], 100000, emit) == 5
    producer.produce(topic, b"{malformed", key=b"test")
    assert producer.flush(15) == 0
    monkeypatch.setenv("MP_DATA_ROOT", str(tmp_path))
    paths = LakehousePaths.from_env()
    spark = create_spark_session("Test Bronze Kafka", warehouse=paths.warehouse,
                                 extra_packages=["org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.5"])
    try:
        if inbox:
            # Wait for NiFi to finish consuming the files before taking available offsets.
            import time
            deadline = time.monotonic() + 60
            while any((Path(inbox) / f"{key}.json").exists() for key in seen):
                if time.monotonic() >= deadline:
                    pytest.fail("NiFi still has replay files pending")
                time.sleep(1)
            time.sleep(3)
        consume(spark, paths, BROKERS, topic, True)
        stored = spark.read.format("delta").load(paths.bronze_stream.as_uri())
        count = stored.count()
        assert stored.where(stored.event_id.isin(seen)).where("acquisition_mode = 'replay'").count() == 5
        assert stored.where("raw_payload = '{malformed' AND provider = 'unknown'").count() >= 1
        assert stored.where("kafka_timestamp IS NULL").count() == 0
        position_columns = ("kafka_topic", "kafka_partition", "kafka_offset")
        before = set(stored.select(*position_columns).collect())
        assert len(before) == count
        consume(spark, paths, BROKERS, topic, True)
        restarted = spark.read.format("delta").load(paths.bronze_stream.as_uri())
        positions = restarted.select(*position_columns).collect()
        assert before.issubset(positions) and len(set(positions)) == len(positions)
        if not inbox:
            assert len(positions) == count
        assert (paths.checkpoints / "bronze-stream" / "offsets").is_dir()
    finally:
        spark.stop()
