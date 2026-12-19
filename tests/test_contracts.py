"""Offline checks of the proposed MarketPulse v1 wire and domain contracts."""

from datetime import UTC, datetime
from uuid import uuid4

import pytest
from pydantic import ValidationError

from contracts.enums import AcquisitionMode, DataFeed
from contracts.envelope import MarketEventEnvelope
from contracts.instrument import Instrument
from contracts.market_bar import MarketBar
from contracts.quarantine import QuarantineRecord

SOURCE = {
    "provider": "alpaca",
    "feed": "iex",
    "received_at": "2026-01-05T15:31:03.123456+01:00",
    "event_type": "bar",
    "acquisition_mode": "historical",
    "schema_version": "1.0.0",
}
BAR = {
    **SOURCE,
    "symbol": " aapl ",
    "timestamp": "2026-01-05T09:30:00-05:00",
    "open": 10,
    "high": 12,
    "low": 9,
    "close": 11,
    "volume": 0,
}


def test_valid_bar_round_trip() -> None:
    bar = MarketBar.model_validate(BAR)
    assert bar.symbol == "AAPL"
    assert bar.timestamp == datetime(2026, 1, 5, 14, 30, tzinfo=UTC)
    assert bar.received_at.tzinfo is UTC
    assert bar.received_at.microsecond == 123456
    assert bar.trade_count is None and bar.vwap is None
    assert MarketBar.model_validate_json(bar.model_dump_json()) == bar


def test_large_move_and_optional_fields() -> None:
    bar = MarketBar.model_validate({**BAR, "close": 500, "high": 500, "trade_count": 0, "vwap": 100})
    assert bar.high == bar.close == 500 and bar.trade_count == 0


@pytest.mark.parametrize(("name", "value"), [
    ("symbol", "  "), ("timestamp", None), ("timestamp", "2026-01-05T14:30:00"),
    ("timestamp", "2026-01-05T14:30:01Z"), ("timestamp", "2026-01-05T14:30:00.001Z"),
    ("timestamp", "2026-01-05T14:30:00.0000001Z"), ("timestamp", 0),
    ("received_at", datetime(2026, 1, 5)), ("feed", "sip"),
    ("open", 0), ("low", -1), ("close", float("nan")), ("high", float("inf")),
    ("volume", -1), ("volume", 1.2), ("volume", True), ("volume", 2**63),
    ("trade_count", -2), ("trade_count", 1.5), ("vwap", -1),
    ("vwap", float("-inf")), ("vwap", float("nan")),
    ("high", 8), ("open", 8), ("open", 13), ("close", 8), ("close", 13),
])
def test_reject_invalid_bar(name: str, value: object) -> None:
    with pytest.raises(ValidationError):
        MarketBar.model_validate({**BAR, name: value})


def test_business_key_ignores_mode_and_corrections() -> None:
    keys = {
        MarketBar.model_validate({**BAR, "acquisition_mode": mode}).business_key
        for mode in AcquisitionMode
    }
    correction = MarketBar.model_validate({**BAR, "event_type": "updated_bar"})
    assert keys == {correction.business_key}
    assert correction.business_key == ("AAPL", correction.timestamp, DataFeed.IEX)


def test_business_key_distinguishes_symbol_minute_and_future_feed() -> None:
    bar = MarketBar.model_validate(BAR)
    for change in [{"symbol": "MSFT"}, {"timestamp": "2026-01-05T14:31:00Z"}]:
        assert MarketBar.model_validate({**BAR, **change}).business_key != bar.business_key
    # Simulate a future feed only for the tuple comparison. v1 rejects other feeds.
    future = bar.model_copy(update={"feed": "future_test_feed"})
    assert future.business_key != bar.business_key


@pytest.mark.parametrize("payload", [{"S": "aapl", "o": -1}, {"symbol": "aapl"}, "{broken", None])
def test_envelope_preserves_raw_values(payload: object) -> None:
    event = MarketEventEnvelope.model_validate({**SOURCE, "event_id": uuid4(), "payload": payload})
    wire = event.model_dump_json()
    restored = MarketEventEnvelope.model_validate_json(wire)
    assert restored.payload == payload
    assert restored.model_dump_json() == wire
    if isinstance(payload, dict):
        assert restored.kafka_key == b"AAPL"
    else:
        with pytest.raises(ValueError):
            _ = restored.kafka_key


@pytest.mark.parametrize("name", [*SOURCE, "event_id", "payload"])
def test_requires_event_fields(name: str) -> None:
    event = {**SOURCE, "event_id": uuid4(), "payload": {}}
    del event[name]
    with pytest.raises(ValidationError):
        MarketEventEnvelope.model_validate(event)


def test_instrument_known_and_unknown_attributes() -> None:
    instrument = Instrument(symbol="test", company_name="Example", is_active=True)
    assert instrument.symbol == "TEST" and instrument.currency == "USD"
    assert instrument.sector is None and instrument.exchange is None
    assert Instrument(symbol="test").is_active is None
    with pytest.raises(ValidationError):
        Instrument.model_validate({"symbol": "test", "currency": "EUR"})


def test_multiple_rejections_preserve_malformed_text() -> None:
    data = {
        "quarantine_id": uuid4(), "raw_payload": " {broken ", "source": "alpaca",
        "rejected_at": SOURCE["received_at"], "validation_stage": "decode",
        "error_codes": ["JSON", "SYMBOL"], "error_messages": ["Malformed", "Missing"],
        "schema_version": "1.0.0",
    }
    record = QuarantineRecord.model_validate(data)
    assert record.event_id is None and record.raw_payload == " {broken "
    assert QuarantineRecord.model_validate_json(record.model_dump_json()) == record
    with pytest.raises(ValidationError):
        QuarantineRecord.model_validate({**data, "error_messages": ["Missing"]})
