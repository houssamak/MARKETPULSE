"""Isolation des chemins Gold, même avec des chemins relatifs ou imbriqués."""

from pathlib import Path

import pytest

from analytics.storage import Storage


def test_mounted_data(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("MP_MARKET_BARS", str(tmp_path / "input" / "bars"))
    monkeypatch.setenv("MP_GOLD_ROOT", str(tmp_path / "output"))
    store = Storage.from_env()
    assert store.silver == tmp_path / "input" / "bars"
    assert store.uri("daily") == (tmp_path / "output" / "daily").as_uri()
    assert not store.silver.exists() and not store.root.exists()


@pytest.mark.parametrize("target", ["bars", "bars/daily", "bars/.."])
def test_protect_source(tmp_path: Path, monkeypatch, target: str) -> None:
    monkeypatch.setenv("MP_MARKET_BARS", str(tmp_path / "bars"))
    monkeypatch.setenv("MP_GOLD_ROOT", str(tmp_path / target))
    with pytest.raises(ValueError):
        Storage.from_env()
