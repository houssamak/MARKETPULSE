"""Operational contracts without services, secrets or a JVM."""

from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from monitoring.exporter import sample
from monitoring.freshness import assess_freshness
from monitoring.snapshots import read_snapshot, write_snapshot
from monitoring.spark_metrics import progress_snapshot


def test_old_market_data_is_not_fresh_when_republished_now():
    now = datetime(2026, 12, 28, tzinfo=timezone.utc)
    result = assess_freshness(now - timedelta(days=10), now, now, 96 * 3600)
    assert result["stale"] is True
    assert result["publication_gap_seconds"] == 10 * 86400


def test_missing_market_data_is_explicitly_unavailable():
    result = assess_freshness(None, None, datetime.now(timezone.utc), 1)
    assert result["status"] == "missing"
    assert result["age_seconds"] is None


def test_freshness_handles_offset_and_threshold_boundary():
    market = datetime(2026, 12, 24, 16, tzinfo=timezone(timedelta(hours=-5)))
    now = datetime(2026, 12, 28, 21, tzinfo=timezone.utc)
    assert assess_freshness(market, now, now, 96 * 3600)["stale"] is False
    assert assess_freshness(market, now, now, 96 * 3600 - 1)["stale"] is True


def test_negative_freshness_threshold_rejected():
    with pytest.raises(ValueError):
        assess_freshness(None, None, datetime.now(timezone.utc), -1)


def test_snapshot_is_atomic_and_malformed_snapshot_is_not_an_observation(tmp_path):
    path = tmp_path / "metrics" / "quality.json"
    assert read_snapshot(path) == {}
    write_snapshot(path, {"rejected": 7})
    assert read_snapshot(path) == {"rejected": 7}
    assert list(path.parent.glob("*.tmp")) == []
    import os
    if os.name == "posix":
        assert path.stat().st_mode & 0o777 == 0o644
    path.write_text("{partial", encoding="utf-8")
    assert read_snapshot(path) == {}


def test_failed_snapshot_does_not_replace_last_valid_observation(tmp_path):
    path = tmp_path / "state.json"
    write_snapshot(path, {"value": 1})
    with pytest.raises(ValueError):
        write_snapshot(path, {"value": float("nan")})
    assert read_snapshot(path) == {"value": 1}


def test_prometheus_labels_are_escaped_and_nonfinite_samples_rejected():
    assert 'reason="bad\\\"\\nvalue"' in sample("example", 2, reason='bad"\nvalue')
    with pytest.raises(ValueError):
        sample("example", float("inf"))


def test_quality_adapter_preserves_report_without_running_spark(tmp_path, monkeypatch):
    import sys
    from types import SimpleNamespace
    from monitoring.quality_job import main

    stopped = []
    monkeypatch.setattr("config.spark.create_spark_session", lambda *args: SimpleNamespace(stop=lambda: stopped.append(True)))
    monkeypatch.setitem(sys.modules, "quality.validate", SimpleNamespace(
        run=lambda *args: {"rejected": 2, "errors": {"PRICE": 2}}))
    monkeypatch.setenv("MP_QUALITY_METRICS_PATH", str(tmp_path / "quality.json"))
    monkeypatch.setattr(sys, "argv", ["quality_job"])
    main()
    report = read_snapshot(tmp_path / "quality.json")
    assert report["rejected"] == 2 and report["scope"] == "last_quality_run"
    assert stopped == [True]


def test_quality_adapter_does_not_publish_success_after_failure(tmp_path, monkeypatch):
    import sys
    from types import SimpleNamespace
    from monitoring.quality_job import main

    monkeypatch.setattr("config.spark.create_spark_session", lambda *args: SimpleNamespace(stop=lambda: None))
    def fail(*args):
        raise RuntimeError("Quality failed")
    monkeypatch.setitem(sys.modules, "quality.validate", SimpleNamespace(run=fail))
    monkeypatch.setenv("MP_QUALITY_METRICS_PATH", str(tmp_path / "quality.json"))
    monkeypatch.setattr(sys, "argv", ["quality_job"])
    with pytest.raises(RuntimeError):
        main()
    assert not (tmp_path / "quality.json").exists()


def test_spark_progress_excludes_payloads_and_preserves_partition_offsets():
    result = progress_snapshot({
        "batchId": 4, "numInputRows": 12, "inputRowsPerSecond": 3.0,
        "durationMs": {"triggerExecution": 250},
        "sources": [{"endOffset": '{"marketpulse.bars.v1":{"0":42}}',
                     "description": "potentially sensitive connection details"}],
    })
    assert result["end_offsets"] == {"marketpulse.bars.v1": {"0": 42}}
    assert result["batch_duration_seconds"] == 0.25
    assert "description" not in str(result)


def test_unknown_source_offsets_do_not_invent_zero_lag():
    assert progress_snapshot({"sources": [{"endOffset": "not-json"}]})["end_offsets"] == {}
