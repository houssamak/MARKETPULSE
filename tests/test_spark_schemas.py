"""Compare Spark storage contracts to the models without starting a JVM."""

from pathlib import Path

import pytest

from config.paths import LakehousePaths, settings
from config.spark import create_spark_session
from contracts.instrument import Instrument
from contracts.market_bar import MarketBar
from contracts.quarantine import QuarantineRecord
from contracts.spark_schemas import (
    INSTRUMENTS, MARKET_BARS, QUARANTINE, RAW_HISTORY, RAW_STREAM, spark_row,
)


def test_bronze_payload_and_metadata() -> None:
    history = {"event_id", "raw_payload", "event_type", "provider", "feed",
               "acquisition_mode", "received_at", "schema_version"}
    assert set(RAW_HISTORY.names) == history
    assert set(RAW_STREAM.names) == history | {
        "kafka_topic", "kafka_partition", "kafka_offset", "kafka_timestamp",
    }
    assert RAW_STREAM.fields[:len(history)] == RAW_HISTORY.fields
    assert RAW_STREAM["kafka_offset"].dataType.simpleString() == "bigint"
    assert RAW_STREAM["kafka_partition"].dataType.simpleString() == "int"
    assert RAW_STREAM["kafka_timestamp"].nullable
    assert all(not field.nullable for field in RAW_HISTORY)


def test_model_schema_consistency() -> None:
    expected_types = {
        "volume": "bigint", "trade_count": "bigint", "is_active": "boolean",
        "error_codes": "array<string>", "error_messages": "array<string>",
        "received_at": "timestamp", "rejected_at": "timestamp", "timestamp": "timestamp",
        "kafka_timestamp": "timestamp", "kafka_partition": "int", "kafka_offset": "bigint",
        **dict.fromkeys(("open", "high", "low", "close", "vwap"), "double"),
    }
    for schema in (RAW_HISTORY, RAW_STREAM, MARKET_BARS, INSTRUMENTS, QUARANTINE):
        for field in schema:
            assert field.dataType.simpleString() == expected_types.get(field.name, "string")
    for model, schema in [(MarketBar, MARKET_BARS), (Instrument, INSTRUMENTS),
                          (QuarantineRecord, QUARANTINE)]:
        extra = {"event_id"} if model is MarketBar else set()
        assert set(schema.names) == set(model.model_fields) | extra
        for name, field in model.model_fields.items():
            assert schema[name].nullable == (field.default is None)
    assert MARKET_BARS["event_id"].nullable
    assert not QUARANTINE["error_codes"].dataType.containsNull


def test_spark_row_uses_wire_enum_values() -> None:
    row = spark_row(Instrument(symbol="test"))
    assert type(row["asset_class"]) is str and row["asset_class"] == "us_equity"


def test_paths_and_overrides(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("config.paths.settings", lambda: {
        "MP_DATA_ROOT": str(tmp_path), "MP_REPLAY": "custom/replay",
        "MP_BRONZE_HISTORY": str(tmp_path / "other"), "MP_CHECKPOINTS": "",
    })
    paths = LakehousePaths.from_env()
    assert paths.bronze_history == tmp_path / "other"
    assert paths.checkpoints == tmp_path / "checkpoints"
    assert paths.replay.is_absolute() and paths.replay.parts[-2:] == ("custom", "replay")
    assert paths.market_bars == tmp_path / "lakehouse" / "silver" / "market_bars"
    assert not paths.market_bars.exists()


def test_invalid_partition_count() -> None:
    with pytest.raises(ValueError, match="partition"):
        create_spark_session(shuffle_partitions=0)


def test_config_precedence_and_scope(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("config.paths.dotenv_values", lambda *args, **kwargs: {
        "MP_DATA_ROOT": "file", "ALPACA_SECRET_KEY": "dummy",
    })
    monkeypatch.setenv("MP_DATA_ROOT", "mounted")
    config = settings()
    assert config["MP_DATA_ROOT"] == "mounted"
    assert "ALPACA_SECRET_KEY" not in config
