"""Verify replay chronology, contract and spool behavior without IEX access."""

from types import SimpleNamespace

import pytest

from ingestion import realtime
from ingestion.historical.storage import atomic_output
from ingestion.realtime import event, replay, spool


def test_replay_preserves_market_time(tmp_path) -> None:
    paths = []
    original = []
    for minute in ("31", "30"):
        payload = {"symbol": "AAPL", "bar": {"t": f"2026-12-10T14:{minute}:00Z", "o": 10}}
        value = event(payload, "historical", "bar")
        path = tmp_path / f"{minute}.jsonl"
        with atomic_output(path) as stream:
            stream.write(value.model_dump_json().encode())
        paths.append(path)
        original.append(value)
    statuses = []
    assert replay(paths, 100000, statuses.append) == 2
    assert [value.payload for value in statuses] == [value.payload for value in reversed(original)]
    assert all(value.acquisition_mode == "replay" and value.kafka_key == b"AAPL" for value in statuses)
    assert {value.event_id for value in statuses}.isdisjoint(value.event_id for value in original)
    spool(tmp_path / "outbox")(statuses[0])
    assert (tmp_path / "outbox" / f"{statuses[0].event_id}.json").is_file()


def test_live_and_correction_envelopes(monkeypatch) -> None:
    class MockStream:
        def __init__(self, _key, _secret, feed):
            assert feed == "iex"

        def subscribe_bars(self, handler, *symbols):
            assert symbols == ("AAPL",)
            self.bar = handler

        def subscribe_updated_bars(self, handler, *symbols):
            assert symbols == ("AAPL",)
            self.updated = handler

        async def _run_forever(self):
            item = SimpleNamespace(model_dump=lambda **_: {
                "symbol": "AAPL", "timestamp": "2026-12-11T14:30:00Z", "volume": 100
            })
            await self.bar(item)
            await self.updated(item)

        async def close(self):
            pass

    monkeypatch.setattr(realtime, "LiveStream", MockStream)
    monkeypatch.setattr(realtime, "load_settings", lambda: SimpleNamespace(
        api_key="dummy", secret_key="dummy", feed="iex"
    ))
    collected = []
    with pytest.raises(RuntimeError, match="terminée"):
        realtime.live(("AAPL",), collected.append)
    assert [item.event_type for item in collected] == ["bar", "updated_bar"]
    assert all(item.acquisition_mode == "live" and item.payload["bar"]["v"] == 100
               for item in collected)
