"""Offline tests using fake SDK HTTP responses and isolated checkpoint roots."""

import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from unittest.mock import Mock

import pytest
import requests
from alpaca.data.enums import Adjustment, DataFeed

from config.alpaca import PROJECT_ROOT, AlpacaSettings
from contracts.envelope import MarketEventEnvelope
from contracts.instrument import Instrument
from ingestion.historical import checkpoint, cli, collector, retry
from ingestion.historical.batching import Plan, normalize_symbols, read_universe, relative_period
from ingestion.historical.checkpoint import Checkpoints, resolve_plan
from ingestion.historical.client import HistoricalClient, build_request
from ingestion.historical.instruments import snapshot
from ingestion.historical.retry import PacedSession, RequestFailure
from ingestion.historical.storage import atomic_output, intact, output_file, writer_lock

AUTH = AlpacaSettings("test-id", "test-secret", DataFeed.IEX)
PLAN = Plan(("AAPL", "MSFT"), date(2026, 1, 30), date(2026, 2, 5))
BATCH = next(PLAN.batches())
RAW = {"t": "2026-01-30T14:30:00Z", "o": -1, "extra": "preserve"}
PAGE = {"bars": {"AAPL": [RAW]}, "next_page_token": None}
ARGS = ["collect", "--symbols", "AAPL", "MSFT", "--start", "2026-01-30", "--end", "2026-02-05"]


def response(body: object = PAGE, status: int = 200, **headers: str) -> requests.Response:
    """Construct a synthetic requests response without credentials."""
    result = requests.Response()
    result.status_code = status
    result._content = json.dumps(body).encode()
    result._content_consumed = True
    result.headers.update(headers)
    return result


@pytest.fixture(autouse=True)
def http(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Mock:
    """Avoid all real network, credentials, data and delays in unit tests."""
    transport = Mock(return_value=response())
    monkeypatch.setattr(requests.Session, "request", transport)
    monkeypatch.setattr(cli, "load_settings", lambda: AUTH)
    monkeypatch.setattr(retry.time, "sleep", Mock())
    monkeypatch.setattr("config.paths.dotenv_values", lambda *args, **kwargs: {})
    for name in ("MP_RAW_HISTORY", "MP_CHECKPOINTS", "MP_HISTORICAL_CHECKPOINT_PATH",
                 "MP_HISTORICAL_INSTRUMENTS_PATH", "MP_HISTORICAL_WINDOW_DAYS",
                 "MP_HISTORICAL_BATCH_SIZE", "MP_HISTORICAL_MAX_RETRIES"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("MP_DATA_ROOT", str(tmp_path))
    return transport


@pytest.fixture
def store(tmp_path: Path) -> Checkpoints:
    return Checkpoints(tmp_path / "checkpoints" / "historical", tmp_path / "raw" / "history")


def test_proposed_universe_and_mass_plan() -> None:
    symbols = read_universe(PROJECT_ROOT / "config/symbols.yaml")
    assert len(set(symbols)) == len(symbols) == 50
    plan = Plan(symbols, date(2024, 12, 18), date(2026, 12, 18))
    assert plan.summary()["windows"] == 105
    assert len({batch.batch_id for batch in plan.batches()}) == 1050


@pytest.mark.parametrize("values", [[], ["  "], ["aapl", "AAPL"], ["AAPL,MSFT"], [False]])
def test_invalid_symbols(values: list) -> None:
    with pytest.raises(ValueError):
        normalize_symbols(values)


def test_batches_cover_every_day_once() -> None:
    plan = Plan(("A", "B", "C"), date(2026, 1, 30), date(2026, 2, 15), 2, 7)
    parts = list(plan.batches())
    assert len(parts) == 6
    for symbol in plan.symbols:
        windows = [batch for batch in parts if symbol in batch.symbols]
        assert windows[0].start.date() == plan.start
        assert windows[-1].end.date() == plan.end
        assert windows[-1].end - windows[-1].start == timedelta(days=2)
        assert all(left.end == right.start for left, right in zip(windows, windows[1:]))
    assert parts[0].symbols == ("A", "B") and parts[1].symbols == ("C",)


def test_inclusive_sdk_end_and_unlimited_total() -> None:
    request = build_request(BATCH)
    assert BATCH.start.tzinfo is UTC
    assert request.start == datetime(2026, 1, 30)
    assert request.end == datetime(2026, 2, 4, 23, 59, 59)
    assert request.timeframe.value == "1Min" and request.limit is None
    assert request.adjustment == Adjustment.RAW and request.feed == DataFeed.IEX


def test_sdk_follows_multiple_pages(http: Mock) -> None:
    http.side_effect = [
        response({**PAGE, "next_page_token": "cursor"}),
        response({"bars": {"AAPL": [RAW], "MSFT": [RAW]}, "next_page_token": None}),
    ]
    session = PacedSession()
    assert HistoricalClient(AUTH, session).fetch(BATCH) == {"AAPL": [RAW, RAW], "MSFT": [RAW]}
    assert session.calls == 2 and retry.time.sleep.called
    params = http.call_args.kwargs["params"]
    assert params["page_token"] == "cursor" and params["limit"] == 10000
    assert http.call_args.kwargs["timeout"] == (10, 60)


@pytest.mark.parametrize("failure", [500, 502, 503, 504, requests.Timeout(), requests.ConnectionError()])
def test_retry_same_page(http: Mock, failure: object) -> None:
    http.side_effect = [response(status=failure) if isinstance(failure, int) else failure, response()]
    session = PacedSession(1, 0)
    assert HistoricalClient(AUTH, session).fetch(BATCH) == PAGE["bars"]
    assert session.calls == 2 and session.retries == 1
    assert retry.time.sleep.call_args.args[0] > 0.9


def test_rate_limit_waits_for_retry_after(http: Mock) -> None:
    http.side_effect = [response(status=429, **{"Retry-After": "8"}), response()]
    HistoricalClient(AUTH, PacedSession()).fetch(BATCH)
    assert retry.time.sleep.call_args.args[0] > 7.9
    assert retry.retry_after("Wed, 01 Jan 2020 00:00:00 GMT") == 0


def test_respects_exhausted_account_quota(http: Mock) -> None:
    headers = {"X-RateLimit-Limit": "200", "X-RateLimit-Remaining": "0",
               "X-RateLimit-Reset": str(int(retry.time.time()) + 30)}
    http.side_effect = [response({**PAGE, "next_page_token": "more"}, **headers), response()]
    session = PacedSession(interval=0)
    HistoricalClient(AUTH, session).fetch(BATCH)
    assert session.rate_limit == 200
    assert retry.time.sleep.call_args.args[0] > 28


@pytest.mark.parametrize("code", [400, 401, 403, 404, 422])
def test_no_retry_on_permanent_error(http: Mock, code: int) -> None:
    http.return_value = response(status=code)
    with pytest.raises(RequestFailure, match=str(code)):
        HistoricalClient(AUTH, PacedSession()).fetch(BATCH)
    http.assert_called_once()


def test_retry_budget(http: Mock) -> None:
    http.return_value = response(status=503)
    with pytest.raises(RequestFailure):
        HistoricalClient(AUTH, PacedSession(2, 0)).fetch(BATCH)
    assert http.call_count == 3


@pytest.mark.parametrize("tail", [response(status=500), response({"bars": []}),
                                  response({**PAGE, "next_page_token": "same"})])
def test_intermediate_error_never_commits_partial_batch(
    tail: requests.Response, http: Mock, store: Checkpoints
) -> None:
    http.side_effect = [response({**PAGE, "next_page_token": "same"}), tail]
    assert cli.main([*ARGS, "--max-retries", "0"]) == 1
    assert store.read(BATCH)["status"] == "FAILED"
    assert not output_file(store.output, BATCH).exists()


def test_invalid_payload_and_corrections_survive(http: Mock, store: Checkpoints) -> None:
    corrected = {**RAW, "o": 20}
    http.return_value = response({"bars": {"AAPL": [RAW, corrected, RAW]}, "next_page_token": None})
    assert cli.main(ARGS) == 0
    file = output_file(store.output, BATCH)
    assert "window_month=01" in file.parts
    lines = file.read_bytes().splitlines()
    events = [MarketEventEnvelope.model_validate_json(line) for line in lines]
    assert [event.payload["bar"] for event in events] == [RAW, corrected, RAW]
    assert len({event.event_id for event in events}) == 3
    assert all(event.acquisition_mode == "historical" for event in events)
    assert store.read(BATCH)["counts"] == {"AAPL": 3, "MSFT": 0}


def test_atomic_failure_and_lock(tmp_path: Path) -> None:
    file = tmp_path / "test.jsonl"
    file.write_bytes(b"prior")
    with pytest.raises(KeyboardInterrupt):
        with atomic_output(file) as stream:
            stream.write(b"incomplete")
            raise KeyboardInterrupt
    assert file.read_bytes() == b"prior"
    assert not list(tmp_path.glob("*.tmp"))
    with writer_lock(tmp_path), pytest.raises(RuntimeError):
        with writer_lock(tmp_path):
            pytest.fail("Concurrent writer accepted")


def test_idempotent_cli_and_report(store: Checkpoints, http: Mock) -> None:
    assert cli.main(ARGS) == 0
    path = output_file(store.output, BATCH)
    info = store.read(BATCH)
    assert info["status"] == "COMPLETED" and info["attempts"] == 1 and intact(path, info)
    before = path.stat().st_mtime_ns
    assert cli.main(ARGS) == 0
    assert cli.main(["status"]) == 0
    assert store.status()["states"] == {"COMPLETED": 1}
    report = json.loads((store.root / "report.json").read_text())
    assert report["skipped"] == 1 and report["http_calls"] == report["downloaded"] == 0
    assert path.stat().st_mtime_ns == before and len(list(store.output.rglob("*.jsonl"))) == 1
    http.assert_called_once()


@pytest.mark.parametrize("damage", ["missing", "truncated", "same_size"])
def test_integrity_repair_preserves_event_id(store: Checkpoints, http: Mock, damage: str) -> None:
    assert cli.main(ARGS) == 0
    path = output_file(store.output, BATCH)
    data = path.read_bytes()
    if damage == "missing":
        path.unlink()
    elif damage == "truncated":
        path.write_bytes(data[:10])
    else:
        path.write_bytes(b"x" + data[1:])
    assert not intact(path, store.read(BATCH))
    assert cli.main([*ARGS, "--resume"]) == 0
    assert http.call_count == 2 and store.read(BATCH)["attempts"] == 2
    assert intact(path, store.read(BATCH))
    assert json.loads(path.read_bytes())["event_id"] == json.loads(data)["event_id"]


def test_recovery_after_rename_before_checkpoint(
    store: Checkpoints, monkeypatch: pytest.MonkeyPatch, http: Mock
) -> None:
    with monkeypatch.context() as patch:
        patch.setattr(collector, "intact", Mock(side_effect=KeyboardInterrupt))
        assert cli.main(ARGS) == 130
    assert store.read(BATCH)["status"] == "RUNNING"
    assert cli.main([*ARGS, "--resume"]) == 0
    assert store.read(BATCH)["status"] == "COMPLETED"
    http.assert_called_once()


def test_interrupted_network_request_is_resumed(store: Checkpoints, http: Mock) -> None:
    http.side_effect = [KeyboardInterrupt, response()]
    assert cli.main(ARGS) == 130
    assert store.read(BATCH)["status"] == "RUNNING"
    assert cli.main([*ARGS, "--resume"]) == 0
    assert store.read(BATCH)["attempts"] == 2


@pytest.mark.parametrize("code", [401, 403])
def test_auth_stops_plan_then_failed_batch_can_resume(http: Mock, store: Checkpoints, code: int) -> None:
    http.return_value = response(status=code)
    args = [*ARGS, "--window-days", "3"]
    assert cli.main(args) == 1
    assert store.status()["states"] == {"FAILED": 1, "PENDING": 1}
    http.assert_called_once()
    http.return_value = response()
    assert cli.main([*args, "--resume"]) == 0
    assert store.status()["states"] == {"COMPLETED": 2}


def test_empty_success_is_not_failure(http: Mock, store: Checkpoints) -> None:
    http.return_value = response({"bars": {}, "next_page_token": None})
    assert cli.main(ARGS) == cli.main(ARGS) == 0
    assert store.read(BATCH)["rows"] == 0 and store.read(BATCH)["status"] == "COMPLETED"
    http.assert_called_once()


def test_freeze_relative_period(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    args = (tmp_path, PLAN.symbols, None, None, 2, 5, 7)
    first = resolve_plan(*args, False, False)
    monkeypatch.setattr(checkpoint, "relative_period", Mock(side_effect=AssertionError))
    assert resolve_plan(*args, True, False) == first
    assert relative_period(1, date(2024, 3, 1))[0] == date(2023, 2, 28)


@pytest.mark.parametrize("options", [
    ["--start", "2026-02-01", "--end", "2026-02-01"],
    ["--start", "2026-02-02", "--end", "2026-02-01"],
    ["--years", "0"], ["--years", "2", "--batch-size", "0"],
    ["--years", "2", "--window-days", "-1"], ["--years", "2", "--start", "2026-01-01"],
    ["--years", "2", "--resume"], ["--years", "2", "--request-interval", "nan"],
])
def test_invalid_cli_arguments(options: list[str], http: Mock) -> None:
    assert cli.main(["collect", "--symbols", "AAPL", *options]) == 1
    http.assert_not_called()


def test_invalid_calendar_date() -> None:
    with pytest.raises(SystemExit) as result:
        cli.main(["collect", "--symbols", "AAPL", "--start", "2026-02-30"])
    assert result.value.code == 2


def test_dry_run_writes_nothing(tmp_path: Path, http: Mock, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cli, "load_settings", Mock(side_effect=AssertionError))
    assert cli.main(["collect", "--symbols", "AAPL", "--years", "2", "--dry-run"]) == 0
    assert not list(tmp_path.iterdir())
    http.assert_not_called()


def test_assets_report_unknown_sectors_and_missing_symbols(tmp_path: Path, http: Mock) -> None:
    http.return_value = response([{"symbol": "AAPL", "class": "us_equity",
                                   "name": "Synthetic", "exchange": "NASDAQ", "status": "active"}])
    target = tmp_path / "snapshot.json"
    report = snapshot(PLAN.symbols, AUTH, PacedSession(), target)
    assert report["missing"] == ["MSFT"]
    instrument = Instrument.model_validate(json.loads(target.read_text())["instruments"][0])
    assert instrument.sector is None and instrument.is_active
    assert cli.main(["instruments", "--symbols", "AAPL", "MSFT"]) == 1
