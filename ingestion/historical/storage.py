"""Atomic UTF-8 output, crash-safe writer exclusion and JSONL integrity."""

import hashlib
import json
import os
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import BinaryIO, Iterator
from uuid import NAMESPACE_URL, uuid5

from contracts.envelope import MarketEventEnvelope

from .batching import Batch, fingerprint


@contextmanager
def writer_lock(root: Path) -> Iterator[None]:
    """Use an OS lock released on process exit, even if the lock file remains."""
    root.mkdir(parents=True, exist_ok=True)
    with (root / ".historical.lock").open("a+b") as handle:
        handle.seek(0)
        try:
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            raise RuntimeError("Verrou de collecte indisponible") from None
        yield


@contextmanager
def atomic_output(path: Path) -> Iterator[BinaryIO]:
    """Publish only after successful flush and close on the destination volume."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent, prefix=".mp-", suffix=".tmp", delete=False) as stream:
        temp = Path(stream.name)
        try:
            yield stream
            stream.flush()
            os.fsync(stream.fileno())
            stream.close()
            temp.replace(path)
        finally:
            stream.close()
            temp.unlink(missing_ok=True)


def save_json(path: Path, value: dict) -> None:
    """Replace an individual manifest, report or asset snapshot."""
    with atomic_output(path) as stream:
        stream.write(json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False).encode())


def output_file(root: Path, batch: Batch) -> Path:
    """Partition by window start, even when the requested interval crosses a month."""
    return root / batch.start.strftime("window_year=%Y/window_month=%m") / f"batch_{batch.batch_id}.jsonl"


def write_events(stream: BinaryIO, batch: Batch, bars: dict[str, list]) -> dict:
    """Emit every observation, including repeated minutes and invalid OHLC values."""
    digest = hashlib.sha256()
    counts = {symbol: 0 for symbol in batch.symbols}
    received = datetime.now(UTC)
    identity = batch.batch_id
    for symbol in batch.symbols:
        for position, raw in enumerate(bars.get(symbol, [])):
            payload = {"symbol": symbol, "bar": raw}
            event = MarketEventEnvelope(
                event_id=uuid5(NAMESPACE_URL, f"{identity}/{symbol}/{position}/{fingerprint(raw)}"),
                provider="alpaca", feed="iex", event_type="bar", acquisition_mode="historical",
                received_at=received, schema_version="1.0.0", payload=payload,
            )
            line = event.model_dump_json().encode() + b"\n"
            stream.write(line)
            digest.update(line)
            counts[symbol] += 1
    return {"rows": sum(counts.values()), "counts": counts,
            "bytes": stream.tell(), "sha256": digest.hexdigest()}


def intact(path: Path, info: dict) -> bool:
    """Verify exact bytes including newlines, also for a confirmed empty result."""
    try:
        if path.stat().st_size != info.get("bytes"):
            return False
        with path.open("rb") as stream:
            return hashlib.file_digest(stream, "sha256").hexdigest() == info.get("sha256")
    except FileNotFoundError:
        return False
