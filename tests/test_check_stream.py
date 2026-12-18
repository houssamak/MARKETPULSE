"""Exercise the Alpaca WebSocket protocol without a network connection."""

import asyncio
from unittest.mock import AsyncMock

import msgpack
import pytest
from alpaca.data.enums import DataFeed
from alpaca.data.live import websocket

from config.alpaca import SYMBOLS, AlpacaSettings
from ingestion.check_stream import ValidationStream, run_check

WELCOME = [{"T": "success", "msg": "connected"}]
AUTHENTICATED = [{"T": "success", "msg": "authenticated"}]
SUBSCRIBED = [{"T": "subscription", "bars": list(SYMBOLS)}]
BAR = [
    {
        "T": "b",
        "S": "AAPL",
        "t": msgpack.Timestamp(1_786_290_000, 0),
        "o": 10,
        "h": 12,
        "l": 9,
        "c": 11,
        "v": 20,
        "n": 3,
        "vw": 10.5,
    }
]


@pytest.mark.parametrize(
    ("frames", "status", "authenticated", "subscribed", "count"),
    [
        ([WELCOME, AUTHENTICATED, SUBSCRIBED, BAR], 0, True, True, 1),
        ([WELCOME, AUTHENTICATED, SUBSCRIBED], 2, True, True, 0),
        ([WELCOME, AUTHENTICATED, [{"T": "subscription", "bars": ["AAPL"]}]], 1, True, False, 0),
        ([WELCOME, AUTHENTICATED, [{"T": "error", "code": 409, "msg": "fake-sensitive-error"}]], 1, True, False, 0),
        ([WELCOME, [{"T": "error", "code": 402, "msg": "fake-sensitive-error"}]], 1, False, False, 0),
    ],
)
def test_stream_tracks_acknowledgements_and_bars(
    frames: list[list[dict[str, object]]],
    status: int,
    authenticated: bool,
    subscribed: bool,
    count: int,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    messages = iter(frames)

    async def receive() -> bytes:
        frame = next(messages, None)
        if frame is None:
            await asyncio.Future()
        return msgpack.packb(frame)

    socket = AsyncMock()
    socket.recv.side_effect = receive
    connect = AsyncMock(return_value=socket)
    monkeypatch.setattr(websocket.websockets, "connect", connect)
    stream = ValidationStream(AlpacaSettings("fake", "secret", DataFeed.IEX))

    assert asyncio.run(run_check(stream, duration=0.1)) == status
    assert str(connect.call_args.args[0]).endswith("/v2/iex")
    assert stream.connected
    assert stream.authenticated is authenticated
    assert stream.subscribed is subscribed
    assert stream.event_count == count
    socket.close.assert_awaited_once()

    captured = capsys.readouterr()
    assert f"Nombre de bougies reçues : {count}" in captured.out
    assert "fake-sensitive-error" not in captured.err
    if count:
        assert "AAPL" in captured.out
        assert "+00:00 open=10.0 high=12.0 low=9.0 close=11.0 volume=20.0" in captured.out
    if status == 2:
        assert "La réception réelle reste à confirmer" in captured.out


def test_reports_connection_failure(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    connect = AsyncMock(side_effect=OSError("fake-sensitive-error"))
    monkeypatch.setattr(websocket.websockets, "connect", connect)
    stream = ValidationStream(AlpacaSettings("fake", "secret", DataFeed.IEX))

    assert asyncio.run(run_check(stream, duration=1)) == 1
    assert not stream.connected
    captured = capsys.readouterr()
    assert "Connexion établie : non" in captured.out
    assert "Erreur réseau" in captured.err
    assert "fake-sensitive-error" not in captured.err
