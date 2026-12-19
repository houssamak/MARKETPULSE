"""Real Delta write and replay checks for the historical Spark batch."""

import os
from pathlib import Path

from pyspark.sql import functions as F

from config.paths import LakehousePaths
from config.spark import create_spark_session
from contracts.spark_schemas import RAW_HISTORY
from lakehouse.historical import bronze_rows, completed_files, write_history


def test_history_idempotent(tmp_path: Path) -> None:
    paths = LakehousePaths.from_env()
    actual = os.getenv("MP_TEST_REAL_HISTORY") == "1"
    if actual:
        sources = completed_files(paths.raw_history, paths.checkpoints / "historical")
        assert sources
    else:
        source = tmp_path / "sample.jsonl"
        source.write_text(
            '{"event_id":"test","received_at":"2026-12-19T00:23:22Z","provider":"alpaca",'
            '"feed":"iex","acquisition_mode":"historical","event_type":"bar","schema_version":"1.0.0",'
            '"payload":{"symbol":"TEST","bar":{"o":-1}}}\n',
            encoding="utf-8",
        )
        sources = [source.as_uri()]
    spark = create_spark_session("Test Bronze historique", warehouse=tmp_path / "warehouse")
    try:
        assert spark.conf.get("spark.sql.session.timeZone") == "UTC"
        rows = bronze_rows(spark, sources)
        expected = rows.count()
        assert expected == (6024 if actual else 1)
        destination = tmp_path / "history"
        for _ in range(2):
            write_history(spark, rows, destination)
        assert (destination / "_delta_log").is_dir()
        stored = spark.read.format("delta").load(destination.as_uri())
        for field in RAW_HISTORY:
            assert stored.schema[field.name].dataType == field.dataType
        assert stored.count() == expected
        assert stored.where("event_id IS NULL OR received_at IS NULL").count() == 0
        assert stored.where("received_date != to_date(received_at)").count() == 0
        assert stored.where("provider != 'alpaca' OR feed != 'iex' OR acquisition_mode != 'historical'").count() == 0
        if not actual:
            assert stored.select(F.get_json_object("raw_payload", "$.bar.o")).first()[0] == "-1"
    finally:
        spark.stop()
