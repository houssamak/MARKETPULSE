"""Verify that NiFi publishes replayed Alpaca records with the expected Kafka keys."""

import os
import time
from itertools import islice
from pathlib import Path
from uuid import uuid4

from confluent_kafka import Consumer, KafkaError
from pydantic import ValidationError

from config.paths import LakehousePaths
from contracts.envelope import MarketEventEnvelope
from ingestion.realtime import replay, spool


def main() -> None:
    paths = LakehousePaths.from_env()
    source = next(paths.raw_history.rglob("*.jsonl"))
    inbox = Path(os.environ["MP_NIFI_SPOOL"])
    sample = inbox.parent / "verify-replay.jsonl"
    with source.open(encoding="utf-8") as stream:
        sample.write_text("".join(islice(stream, 12)), encoding="utf-8")
    events = []
    send = spool(inbox)

    def enqueue(value: MarketEventEnvelope) -> None:
        events.append(value.event_id)
        send(value)

    assert replay([sample], 1_000_000, enqueue) == 12
    expected = set(events)
    consumer = Consumer({
        "bootstrap.servers": os.environ.get("MP_KAFKA_BOOTSTRAP_SERVERS", "localhost:19092"),
        "group.id": str(uuid4()), "auto.offset.reset": "earliest", "enable.auto.commit": False,
    })
    consumer.subscribe([os.environ.get("MP_KAFKA_TOPIC", "marketpulse.bars.v1")])
    received = {}
    try:
        deadline = time.monotonic() + 90
        while set(received) != expected and time.monotonic() < deadline:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                if message.error().code() == KafkaError.UNKNOWN_TOPIC_OR_PART:
                    continue
                raise RuntimeError(str(message.error()))
            try:
                value = MarketEventEnvelope.model_validate_json(message.value())
            except ValidationError:
                continue
            if value.event_id not in expected:
                continue
            assert value.acquisition_mode == "replay" and message.key() == value.kafka_key
            received[value.event_id] = (message.partition(), message.offset())
    finally:
        consumer.close()
    if set(received) != expected:
        raise AssertionError(f"Kafka a reçu {len(received)} des {len(expected)} événements attendus")
    assert len(set(received.values())) == len(expected)
    print(f"NiFi → Kafka : {len(received)} événements, partitions et offsets {sorted(received.values())}")


if __name__ == "__main__":
    main()
