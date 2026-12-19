"""Deterministic planning of half-open UTC ranges and symbol groups."""

import hashlib
import json
import math
import re
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Iterator

from ruamel.yaml import YAML

SOURCE = {"provider": "alpaca", "feed": "iex", "timeframe": "1Min", "adjustment": "raw"}


def fingerprint(value: object) -> str:
    """Hash a canonical JSON representation for paths and logical identities."""
    encoded = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(encoded.encode()).hexdigest()


def normalize_symbols(values: list[str]) -> tuple[str, ...]:
    """Reject ambiguous symbols and duplicates before planning any requests."""
    if not isinstance(values, list) or not values or not all(isinstance(v, str) for v in values):
        raise ValueError("Liste de symboles requise")
    symbols = tuple(sorted(v.strip().upper() for v in values))
    if len(set(symbols)) != len(symbols) or any(
        not re.fullmatch(r"[A-Z][A-Z0-9.-]*", symbol) for symbol in symbols
    ):
        raise ValueError("Symboles invalides ou dupliqués")
    return symbols


def read_universe(path: Path) -> tuple[str, ...]:
    """Load the editable universe without inferring sectors."""
    data = YAML(typ="safe").load(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict) or "symbols" not in data:
        raise ValueError("Clé symbols absente du fichier YAML")
    return normalize_symbols(data["symbols"])


def relative_period(years: int, today: date) -> tuple[date, date]:
    """Keep one full UTC day of safety and handle leap-day anniversaries."""
    end = today - timedelta(days=1)
    if not 0 < years < end.year:
        raise ValueError("Nombre d’années invalide")
    try:
        start = end.replace(year=end.year - years)
    except ValueError:
        start = end.replace(year=end.year - years, day=28)
    return start, end


@dataclass(frozen=True)
class Batch:
    """One bounded SDK call with a stable identity across retries."""

    symbols: tuple[str, ...]
    start: datetime
    end: datetime

    @property
    def metadata(self) -> dict:
        return {**SOURCE, "symbols": list(self.symbols),
                "start": self.start.isoformat(), "end": self.end.isoformat()}

    @property
    def batch_id(self) -> str:
        return fingerprint(self.metadata)


@dataclass(frozen=True)
class Plan:
    """Absolute dates for a reproducible run, interpreted at UTC midnight."""

    symbols: tuple[str, ...]
    start: date
    end: date
    batch_size: int = 5
    window_days: int = 7

    def __post_init__(self) -> None:
        if not self.symbols or self.start >= self.end:
            raise ValueError("Période vide ou inversée, ou liste de symboles vide")
        if min(self.batch_size, self.window_days) < 1:
            raise ValueError("Lot et fenêtre doivent être positifs")

    def batches(self) -> Iterator[Batch]:
        """Cover every symbol and day exactly once, including short final windows."""
        cursor = datetime.combine(self.start, datetime.min.time(), UTC)
        stop = datetime.combine(self.end, datetime.min.time(), UTC)
        while cursor < stop:
            days = min(self.window_days, (stop - cursor).days)
            upper = cursor + timedelta(days=days)
            for index in range(0, len(self.symbols), self.batch_size):
                yield Batch(self.symbols[index:index + self.batch_size], cursor, upper)
            cursor = upper

    def summary(self) -> dict:
        windows = math.ceil((self.end - self.start).days / self.window_days)
        return {**SOURCE, "symbols": list(self.symbols), "symbol_count": len(self.symbols),
                "start": self.start.isoformat(), "end": self.end.isoformat(),
                "batch_size": self.batch_size, "window_days": self.window_days,
                "windows": windows, "batches": windows * math.ceil(len(self.symbols) / self.batch_size)}

    def estimate(self, interval: float) -> dict:
        """Size regular sessions only. HTTP counts are scenarios, not upper bounds."""
        rows = round((self.end - self.start).days / 365.25 * 252 * 390 * len(self.symbols))
        pages = 0
        for batch in self.batches():
            days = (batch.end - batch.start).days
            weekdays = sum((batch.start.weekday() + i) % 7 < 5 for i in range(days))
            pages += max(1, math.ceil(weekdays * 390 * len(batch.symbols) / 10_000))
        return {**self.summary(), "dry_run": True, "estimated_regular_rows": rows,
                "estimated_jsonl_bytes": rows * 450, "http_regular_scenario": pages,
                "http_extra_page_scenario": pages + self.summary()["batches"],
                "planning_seconds": math.ceil((pages + self.summary()["batches"]) * (interval + 3))}
