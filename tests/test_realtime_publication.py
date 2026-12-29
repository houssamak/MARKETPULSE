"""Normalization and transport upsert, without Spark or external services."""

import json
from datetime import datetime, timezone
from unittest.mock import MagicMock

import pytest

from scripts.publish_realtime import COLUMNS, normalize, upsert


def bronze_row(**changes):
    row = {"kafka_topic": "bars", "kafka_partition": 0, "kafka_offset": 12,
           "event_id": "event", "provider": "alpaca", "feed": "iex", "acquisition_mode": "replay",
           "event_type": "bar", "received_at": datetime(2026, 12, 29), "schema_version": "1.0.0",
           "raw_payload": json.dumps({"symbol": " aapl ", "bar": {
               "t": "2024-12-19T09:30:00-05:00", "o": 10, "h": 12, "l": 9,
               "c": 11, "v": 5, "n": 2, "vw": 10.5}})}
    return {**row, **changes}


def test_normalization_retains_old_market_time_and_replay_provenance():
    original = bronze_row()
    result = dict(zip(COLUMNS, normalize(original), strict=True))
    assert result["symbol"] == "AAPL" and result["validation_status"] == "valid"
    assert result["market_at"] == datetime(2024, 12, 19, 14, 30, tzinfo=timezone.utc)
    assert result["received_at"] == datetime(2026, 12, 29, tzinfo=timezone.utc)
    assert result["acquisition_mode"] == "replay" and result["raw_payload"] == original["raw_payload"]


@pytest.mark.parametrize("volume,status", [(5.0, "valid"), (5.5, "invalid"), (-1.0, "invalid"), (True, "invalid")])
def test_live_sdk_counts_are_never_truncated(volume, status):
    row = bronze_row(acquisition_mode="live")
    payload = json.loads(row["raw_payload"])
    payload["bar"]["v"] = volume
    row["raw_payload"] = json.dumps(payload)
    result = dict(zip(COLUMNS, normalize(row), strict=True))
    assert result["validation_status"] == status
    if status == "valid":
        assert type(result["volume"]) is int


def test_invalid_payload_remains_visible_without_fabricated_prices():
    result = dict(zip(COLUMNS, normalize(bronze_row(raw_payload="{broken")), strict=True))
    assert result["kafka_offset"] == 12 and result["raw_payload"] == "{broken"
    assert result["validation_status"] == "invalid" and result["close"] is None
    assert result["validation_errors"] == ["PAYLOAD"]


def test_upsert_coalesces_retries_and_never_deletes_market_history(monkeypatch):
    captured = []
    conn = MagicMock()
    cursor = conn.cursor.return_value.__enter__.return_value
    cursor.rowcount = 1
    def execute(cursor, sql, rows, **kwargs):
        captured.append((sql, rows))
    monkeypatch.setattr("psycopg2.extras.execute_values", execute)
    row = normalize(bronze_row())
    assert upsert(conn, [row, row]) == 1
    sql, rows = captured[0]
    assert len(rows) == 1
    assert "ON CONFLICT (kafka_topic, kafka_partition, kafka_offset)" in sql
    assert "IS DISTINCT FROM" in sql and "DELETE" not in sql and "TRUNCATE" not in sql


def test_empty_batch_does_not_clear_the_last_available_data(monkeypatch):
    execute = MagicMock()
    monkeypatch.setattr("psycopg2.extras.execute_values", execute)
    assert upsert(MagicMock(), []) == 0
    execute.assert_not_called()


@pytest.mark.parametrize("fail_publication", [False, True])
def test_stream_publication_follows_bronze_and_propagates_failure(tmp_path, monkeypatch, fail_publication):
    from types import SimpleNamespace
    from lakehouse.streaming import consume

    order, callback = [], {}
    spark, batch, rows, stream, query, target = (MagicMock() for _ in range(6))
    batch.isEmpty.return_value = False
    batch.withColumn.return_value = rows
    monkeypatch.setattr("lakehouse.streaming.F.to_date", lambda value: value)
    monkeypatch.setattr("lakehouse.streaming.decode", lambda frame: stream)
    monkeypatch.setattr("lakehouse.streaming.DeltaTable.isDeltaTable", lambda *args: True)
    monkeypatch.setattr("lakehouse.streaming.DeltaTable.forPath", lambda *args: target)
    target.alias.return_value.merge.return_value.whenNotMatchedInsertAll.return_value.execute.side_effect = lambda: order.append("bronze")
    writer = stream.writeStream
    writer.foreachBatch.side_effect = lambda function: callback.update(write=function) or writer
    writer.option.return_value = writer
    writer.trigger.return_value = writer
    writer.start.return_value = query
    query.awaitTermination.side_effect = lambda: callback["write"](batch, 0)
    query.isActive = True
    def publish_batch(frame):
        assert frame is rows
        order.append("postgres")
        if fail_publication:
            raise RuntimeError("Publication unavailable")
    paths = SimpleNamespace(bronze_stream=tmp_path / "bronze", checkpoints=tmp_path / "checkpoints")
    if fail_publication:
        with pytest.raises(RuntimeError, match="Publication unavailable"):
            consume(spark, paths, "fake:9092", "bars", True, on_bronze_batch=publish_batch)
    else:
        consume(spark, paths, "fake:9092", "bars", True, on_bronze_batch=publish_batch)
    assert order == ["bronze", "postgres"]
    query.stop.assert_called_once()
