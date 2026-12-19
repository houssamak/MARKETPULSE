"""Historical JSONL to Bronze, quality, quarantine and Silver."""

import json
import os
from pathlib import Path

from config.paths import LakehousePaths
from config.spark import create_spark_session
from ingestion.realtime import event
from lakehouse.historical import bronze_rows, completed_files, write_history
from quality.validate import run


def test_real_historical_to_silver(tmp_path: Path, monkeypatch) -> None:
    source = LakehousePaths.from_env()
    if os.getenv("MP_TEST_REAL_HISTORY") == "1":
        files = completed_files(source.raw_history, source.checkpoints / "historical")
        assert files
    else:
        files = []
    monkeypatch.setenv("MP_DATA_ROOT", str(tmp_path))
    paths = LakehousePaths.from_env()
    paths.raw_history.mkdir(parents=True)
    snapshot = source.raw_history / "_instruments.json"
    if snapshot.exists():
        (paths.raw_history / snapshot.name).write_bytes(snapshot.read_bytes())
    else:
        (paths.raw_history / snapshot.name).write_text(json.dumps({
            "instruments": [{"symbol": "TEST"}],
        }), encoding="utf-8")
    timestamp = "2026-12-11T14:30:00Z"
    good = {"symbol": "TEST", "bar": {"t": timestamp, "o": 10, "h": 12, "l": 9, "c": 11, "v": 1}}
    bad = {"symbol": "", "bar": {**good["bar"], "o": -1, "v": -5}}
    testfile = tmp_path / "input.jsonl"
    first = event(good, "historical", "bar")
    correction = {"symbol": "DIFF", "bar": good["bar"]}
    changed = {"symbol": "DIFF", "bar": {**good["bar"], "c": 12}}
    sample = [
        first, first, event(good, "replay", "bar"), event(bad, "historical", "bar"),
        event(correction, "live", "bar"), event(changed, "live", "updated_bar"),
    ]
    testfile.write_text("\n".join(item.model_dump_json() for item in sample), encoding="utf-8")
    spark = create_spark_session("Test Spark qualité", warehouse=paths.warehouse)
    try:
        write_history(spark, bronze_rows(spark, [*files, testfile.as_posix()]), paths.bronze_history)
        result = run(spark, paths)
        expected = 6025 if files else 1
        assert result["processed"] == expected + 4
        assert result["valid"] == expected + 3
        assert result["silver_rows"] == expected
        assert result["rejected"] == 1 and result["gx_success"] is False
        quarantine = spark.read.format("delta").load(paths.quarantine.as_uri()).first()
        assert len(quarantine.error_codes) >= 3
        assert quarantine.acquisition_mode == "historical"
        assert json.loads(quarantine.raw_payload) == bad
        assert spark.read.format("delta").load(paths.instruments.as_uri()).count() == (
            50 if snapshot.exists() else 1
        )
    finally:
        spark.stop()
