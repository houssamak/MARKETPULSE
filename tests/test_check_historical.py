"""Validate REST request construction, response handling and the sample CSV."""

from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pandas as pd
import pytest
from alpaca.common.exceptions import APIError
from alpaca.data.enums import DataFeed
from requests import Response
from requests.exceptions import ConnectionError, HTTPError

from config.alpaca import SYMBOLS, AlpacaSettings
from ingestion import check_historical as historical


@pytest.fixture
def bars() -> pd.DataFrame:
    """Provide a simulated three-symbol SDK frame with two extra columns."""
    return pd.DataFrame(
        {
            "symbol": list(SYMBOLS),
            "timestamp": ["2026-12-10T10:00:00-05:00"] * 3,
            "open": [10.0] * 3,
            "high": [12.0] * 3,
            "low": [9.0] * 3,
            "close": [11.0] * 3,
            "volume": [20] * 3,
            "trade_count": [5] * 3,
            "vwap": [10.5] * 3,
        }
    ).set_index(["symbol", "timestamp"])


def test_builds_iex_minute_request_for_seven_whole_utc_days() -> None:
    now = datetime(2026, 12, 18, 1, tzinfo=timezone(timedelta(hours=2)))
    request = historical.build_request(DataFeed.IEX, now=now)

    assert request.symbol_or_symbols == list(SYMBOLS)
    assert request.feed is DataFeed.IEX
    assert request.timeframe.value == "1Min"
    assert request.start == datetime(2026, 12, 9)
    assert request.end == datetime(2026, 12, 15, 23, 59, 59)
    assert now.astimezone(UTC) - request.end.replace(tzinfo=UTC) > timedelta(hours=24)


def test_rejects_empty_response() -> None:
    with pytest.raises(historical.HistoricalDataError, match="vide"):
        historical.validate_bars(pd.DataFrame())


def test_rejects_missing_essential_column(bars: pd.DataFrame) -> None:
    with pytest.raises(historical.HistoricalDataError, match="volume"):
        historical.validate_bars(bars.drop(columns="volume"))


def test_rejects_missing_symbol(bars: pd.DataFrame) -> None:
    with pytest.raises(historical.HistoricalDataError, match="NVDA"):
        historical.validate_bars(bars.drop("NVDA", level="symbol"))


def test_rejects_invalid_timestamp(bars: pd.DataFrame) -> None:
    frame = bars.reset_index().assign(timestamp="invalide")
    with pytest.raises(historical.HistoricalDataError, match="invalides"):
        historical.validate_bars(frame)


def test_saves_validated_csv_with_utc_and_optional_columns(
    bars: pd.DataFrame, tmp_path: Path
) -> None:
    path = tmp_path / "samples" / "historical.csv"
    historical.save_sample(historical.validate_bars(bars), path)
    saved = pd.read_csv(path)

    assert set(saved.columns) == historical.REQUIRED_COLUMNS | {"trade_count", "vwap"}
    assert list(saved["symbol"]) == list(SYMBOLS)
    assert saved["timestamp"].tolist() == ["2026-12-10 15:00:00+00:00"] * 3


def test_historical_cli_uses_the_sdk_and_exports(
    bars: pd.DataFrame, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(historical, "load_settings", lambda: AlpacaSettings("fake", "secret", DataFeed.IEX))
    client = Mock()
    client.get_stock_bars.return_value = SimpleNamespace(df=bars)
    factory = Mock(return_value=client)
    monkeypatch.setattr(historical, "StockHistoricalDataClient", factory)
    save_sample = Mock()
    monkeypatch.setattr(historical, "save_sample", save_sample)

    assert historical.main() == 0
    factory.assert_called_once_with("fake", "secret")
    assert client.get_stock_bars.call_args.args[0].feed is DataFeed.IEX
    save_sample.assert_called_once()
    assert "Nombre total de lignes : 3" in capsys.readouterr().out


@pytest.mark.parametrize(
    ("status", "message"),
    [(401, "Authentification"), (403, "Permissions"), (429, "Limite de requêtes")],
)
def test_reports_http_errors_without_response_body(
    status: int, message: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    response = Response()
    response.status_code = status
    error = APIError("fake-sensitive-body", HTTPError(response=response))
    monkeypatch.setattr(historical, "load_settings", lambda: AlpacaSettings("fake", "secret", DataFeed.IEX))
    client = Mock()
    client.get_stock_bars.side_effect = error
    monkeypatch.setattr(historical, "StockHistoricalDataClient", Mock(return_value=client))

    assert historical.main() == 1
    captured = capsys.readouterr()
    assert message in captured.err
    assert "fake-sensitive-body" not in captured.err


def test_reports_network_failure(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(historical, "load_settings", lambda: AlpacaSettings("fake", "secret", DataFeed.IEX))
    client = Mock()
    client.get_stock_bars.side_effect = ConnectionError("fake-sensitive-detail")
    monkeypatch.setattr(historical, "StockHistoricalDataClient", Mock(return_value=client))

    assert historical.main() == 1
    captured = capsys.readouterr()
    assert "Erreur réseau" in captured.err
    assert "fake-sensitive-detail" not in captured.err
