"""Check structural errors and normalization without starting a JVM."""

import json

from lakehouse.silver import assess


def test_normalization_preserves_original_timestamp_and_validates_bounds() -> None:
    row = {
        "event_id": "id", "provider": "alpaca", "feed": "iex", "acquisition_mode": "replay",
        "event_type": "updated_bar", "received_at": "2026-12-19T00:00:00Z", "schema_version": "1.0.0",
    }
    values = {"t": "2026-12-18T09:30:00-05:00", "o": 2, "h": 4, "l": 1, "c": 3, "v": 1}
    row["raw_payload"] = json.dumps({"symbol": " aapl ", "bar": values})
    bar = json.loads(assess(row))["bar"]
    assert bar["symbol"] == "AAPL" and bar["timestamp"] == "2026-12-18T14:30:00Z"
    assert bar["event_type"] == "updated_bar" and bar["acquisition_mode"] == "replay"
    row["raw_payload"] = json.dumps({"symbol": "", "bar": {**values, "o": 0, "v": -1}})
    assert len(json.loads(assess(row))["errors"]) == 3
    row["raw_payload"] = "{broken"
    assert json.loads(assess(row))["errors"][0]["code"] == "PAYLOAD"
