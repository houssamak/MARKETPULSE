"""Validate console parsing without Kafka, credentials or Spark."""

import json

import pytest

from scripts.verify_realtime import console_records


def envelope() -> dict:
    return {"event_id": "6b391451-9953-4343-947e-01d7a6ef859b", "provider": "alpaca",
            "feed": "iex", "acquisition_mode": "replay", "event_type": "bar",
            "schema_version": "1.0.0", "received_at": "2026-12-29T00:00:00Z",
            "payload": {"symbol": "AAPL", "bar": {"t": "2026-12-18T14:30:00Z"}}}


def test_console_records_keep_coordinates_and_original_payload():
    event = envelope()
    rows = console_records("Partition:1\tOffset:42\tAAPL\t" + json.dumps(event))
    assert rows[0]["partition"] == 1 and rows[0]["offset"] == 42
    assert rows[0]["mode"] == "replay" and rows[0]["payload"] == event["payload"]


def test_console_records_refuse_a_wrong_kafka_key():
    with pytest.raises(ValueError, match="key"):
        console_records("Partition:0\tOffset:1\tMSFT\t" + json.dumps(envelope()))


def test_console_records_refuse_broken_json():
    with pytest.raises(ValueError):
        console_records("Partition:0\tOffset:1\tAAPL\t{broken")
