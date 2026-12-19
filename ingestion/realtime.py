"""Alpaca IEX live ingestion and chronological replay of historical JSONL."""

import argparse
import asyncio
import logging
import math
import sqlite3
import time
from contextlib import closing
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from alpaca.data.live import StockDataStream

from config.alpaca import load_settings
from config.paths import LakehousePaths
from contracts.envelope import MarketEventEnvelope
from contracts.enums import AcquisitionMode, EventType
from ingestion.historical.batching import normalize_symbols, read_universe
from ingestion.historical.storage import atomic_output

LOG = logging.getLogger(__name__)
Emit = Callable[[MarketEventEnvelope], None]


class LiveStream(StockDataStream):
    """Keep provider diagnostics out of application logs."""

    async def _auth(self) -> None:
        await super()._auth()
        LOG.info("Authentification IEX confirmée")


def event(payload: dict, mode: AcquisitionMode, kind: EventType) -> MarketEventEnvelope:
    return MarketEventEnvelope(
        event_id=uuid4(), provider="alpaca", feed="iex", acquisition_mode=mode,
        event_type=kind, received_at=datetime.now(UTC), schema_version="1.0.0",
        payload=payload,
    )


def spool(directory: Path) -> Emit:
    """Write one immutable file per event so a downstream reader sees whole JSON."""
    def emit(value: MarketEventEnvelope) -> None:
        with atomic_output(directory / f"{value.event_id}.json") as stream:
            stream.write(value.model_dump_json().encode("utf-8"))
    return emit


def live(symbols: tuple[str, ...], emit: Emit) -> None:
    """Use SDK reconnection and its bounded exponential backoff."""
    auth = load_settings()
    stream = LiveStream(auth.api_key, auth.secret_key, feed=auth.feed)
    failure = None

    def handler(kind: EventType):
        async def on_bar(bar) -> None:
            nonlocal failure
            values = bar.model_dump(mode="json")
            received = values.pop("symbol")
            mapping = {"timestamp": "t", "open": "o", "high": "h", "low": "l",
                       "close": "c", "volume": "v", "trade_count": "n", "vwap": "vw"}
            try:
                emit(event({"symbol": received, "bar": {
                    mapping.get(name, name): value for name, value in values.items()
                }}, AcquisitionMode.LIVE, kind))
            except Exception as exc:
                failure = exc
                stream.stop()
        return on_bar

    stream.subscribe_bars(handler(EventType.BAR), *symbols)
    stream.subscribe_updated_bars(handler(EventType.UPDATED_BAR), *symbols)
    # The SDK can log raw provider error messages. Report lifecycle separately.
    logging.getLogger("alpaca.data.live.websocket").setLevel(logging.CRITICAL)

    async def capture() -> None:
        try:
            await stream._run_forever()
        finally:
            await stream.close()

    try:
        LOG.info("Ouverture IEX pour %s", ", ".join(symbols))
        asyncio.run(capture())
        if failure:
            raise failure
        raise RuntimeError("Session IEX terminée par le SDK")
    except KeyboardInterrupt:
        LOG.info("Collecte IEX interrompue")


def replay_rows(path: Path) -> Iterator[tuple[str, str]]:
    """Extract a sortable UTC key without changing the original payload."""
    with path.open(encoding="utf-8") as stream:
        for line in stream:
            value = MarketEventEnvelope.model_validate_json(line)
            stamp = datetime.fromisoformat(value.payload["bar"]["t"])
            if stamp.utcoffset() is None:
                raise ValueError("Fuseau absent du timestamp de rejeu")
            yield stamp.astimezone(UTC).isoformat(timespec="microseconds"), line


def replay(paths: list[Path], speed: float, emit: Emit) -> int:
    """Merge historical files by time and use a monotonic clock for pacing."""
    if speed <= 0 or not math.isfinite(speed):
        raise ValueError("La vitesse doit être positive et finie")
    with TemporaryDirectory() as temporary, closing(sqlite3.connect(Path(temporary) / "replay.db")) as db:
        db.execute("CREATE TABLE events (stamp TEXT NOT NULL, line TEXT NOT NULL)")
        for path in paths:
            db.executemany("INSERT INTO events VALUES (?, ?)", replay_rows(path))
        db.commit()
        first = None
        started = time.monotonic()
        rows = 0
        for stamp_text, line in db.execute("SELECT stamp, line FROM events ORDER BY stamp, rowid"):
            stamp = datetime.fromisoformat(stamp_text)
            if first is None:
                first, started = stamp, time.monotonic()
            remaining = (stamp - first).total_seconds() / speed - (time.monotonic() - started)
            if remaining > 0:
                time.sleep(remaining)
            source = MarketEventEnvelope.model_validate_json(line)
            emit(event(source.payload, AcquisitionMode.REPLAY, source.event_type))
            rows += 1
        return rows


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    cli = argparse.ArgumentParser(description=__doc__)
    commands = cli.add_subparsers(dest="mode", required=True)
    capture = commands.add_parser("live")
    capture.add_argument("--symbols", nargs="+")
    play = commands.add_parser("replay")
    play.add_argument("files", nargs="+", type=Path)
    play.add_argument("--speed", type=float, default=120.0)
    cli.add_argument("--spool", type=Path, default=LakehousePaths.from_env().replay / "outbox")
    args = cli.parse_args()
    try:
        if args.mode == "live":
            universe = read_universe(Path("config/symbols.yaml"))
            symbols = normalize_symbols(args.symbols) if args.symbols else universe[:10]
            if not set(symbols).issubset(universe) or len(symbols) > 10:
                raise ValueError("Choisir jusqu’à 10 symboles de l’univers")
            live(symbols, spool(args.spool))
        else:
            print(replay(args.files, args.speed, spool(args.spool)))
    except KeyboardInterrupt:
        LOG.info("Rejeu interrompu")
    except Exception as exc:
        LOG.error("Collecte interrompue (%s)", type(exc).__name__)
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
