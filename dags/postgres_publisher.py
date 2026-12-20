"""Publish canonical real Gold snapshots to PostgreSQL."""

import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


DAILY_COLUMNS = (
    "symbol", "session", "target_date", "closes_at", "open", "high", "low",
    "close", "volume", "minutes", "volatility", "finished", "providers",
    "source_feeds", "acquisition_modes", "data_origin",
)
PREDICTION_COLUMNS = (
    "symbol", "observation_date", "target_date", "model_id", "prediction",
    "computed_at", "provenance",
)


def validate_real_source(data_root: Path, silver_root: Path, gold_root: Path,
                         provenance: str) -> None:
    """Limit publication to the canonical real-data paths, never demo roots."""
    root = data_root.resolve()
    expected_silver = (root / "lakehouse" / "silver" / "market_bars").resolve()
    expected_gold = (root / "lakehouse" / "gold").resolve()
    if provenance != "real" or silver_root.resolve() != expected_silver:
        raise ValueError("PostgreSQL publication requires the canonical real Silver source")
    if gold_root.resolve() != expected_gold:
        raise ValueError("PostgreSQL publication refuses non-canonical Gold roots")


def _utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _daily_rows(spark: Any, silver_root: Path, gold_root: Path) -> list[tuple]:
    from pyspark.sql import functions as F

    daily = spark.read.format("delta").load((gold_root / "daily").as_uri())
    silver = spark.read.format("delta").load(silver_root.as_uri())
    sessions = daily.select("symbol", "session", "closes_at")
    provenance = (
        silver.select(
            "symbol",
            "timestamp",
            "provider",
            "feed",
            "acquisition_mode",
        )
        .withColumn(
            "session",
            F.to_date(F.from_utc_timestamp("timestamp", "America/New_York")),
        )
        .join(sessions, ["symbol", "session"], "inner")
        .where(
            (F.col("timestamp") >= F.to_utc_timestamp(
                F.concat(F.col("session").cast("string"), F.lit(" 09:30:00")),
                "America/New_York",
            ))
            & (F.col("timestamp") < F.col("closes_at"))
        )
        .groupBy("symbol", "session")
        .agg(
            F.sort_array(F.collect_set("provider")).alias("providers"),
            F.sort_array(F.collect_set("feed")).alias("source_feeds"),
            F.sort_array(F.collect_set("acquisition_mode")).alias("acquisition_modes"),
        )
    )
    result = []
    for row in daily.join(provenance, ["symbol", "session"], "left").toLocalIterator():
        if not row.providers or not row.source_feeds or not row.acquisition_modes:
            raise ValueError(f"Missing Silver provenance for {row.symbol} on {row.session}")
        if row.providers != ["alpaca"] or row.source_feeds != ["iex"]:
            raise ValueError("PostgreSQL publication is restricted to Alpaca IEX observations")
        result.append((
            row.symbol, row.session, row.target_date, _utc(row.closes_at),
            row.open, row.high, row.low, row.close, row.volume, row.minutes,
            row.volatility, row.finished, list(row.providers), list(row.source_feeds),
            list(row.acquisition_modes), "real",
        ))
    if not result:
        raise ValueError("Gold daily is empty; refusing to replace the PostgreSQL snapshot")
    return result


def _prediction_rows(spark: Any, gold_root: Path) -> tuple[list[tuple], str]:
    model_path = gold_root / "model.json"
    prediction_path = gold_root / "predictions"
    if not model_path.is_file():
        return [], "no_model"
    metadata = json.loads(model_path.read_text(encoding="utf-8"))
    if metadata.get("provenance") != "real":
        logging.warning("Ignoring predictions: active model provenance is not real")
        return [], "non_real_model"
    if not (prediction_path / "_delta_log").is_dir():
        return [], "no_predictions"

    rows = []
    for row in spark.read.format("delta").load(prediction_path.as_uri()).toLocalIterator():
        if row.model_id != metadata.get("model_id"):
            raise ValueError("Prediction model_id does not match the published real model")
        rows.append((
            row.symbol, row.observation_date, row.target_date, row.model_id,
            row.prediction, _utc(row.computed_at), "real",
        ))
    return rows, "real_model"


def _sync_snapshot(cursor: Any, table: str, stage: str, columns: tuple[str, ...],
                   keys: tuple[str, ...], rows: list[tuple]) -> None:
    from psycopg2.extras import execute_values

    column_sql = ", ".join(columns)
    key_sql = ", ".join(keys)
    update_columns = [column for column in columns if column not in keys]
    update_sql = ", ".join(f"{column} = EXCLUDED.{column}" for column in update_columns)
    cursor.execute(f"CREATE TEMP TABLE {stage} (LIKE {table} INCLUDING ALL) ON COMMIT DROP")
    if rows:
        execute_values(
            cursor, f"INSERT INTO {stage} ({column_sql}) VALUES %s",
            rows, page_size=1000,
        )
    cursor.execute(
        f"INSERT INTO {table} ({column_sql}) "
        f"SELECT {column_sql} FROM {stage} "
        f"ON CONFLICT ({key_sql}) DO UPDATE SET {update_sql}, published_at = clock_timestamp()"
    )
    match = " AND ".join(f"target.{key} = staged.{key}" for key in keys)
    cursor.execute(
        f"DELETE FROM {table} AS target "
        f"WHERE NOT EXISTS (SELECT 1 FROM {stage} AS staged WHERE {match})"
    )


def sync_snapshots(connection: Any, daily_rows: list[tuple],
                   prediction_rows: list[tuple]) -> dict[str, int]:
    """Replace both table snapshots atomically; the caller owns the transaction."""
    with connection.cursor() as cursor:
        _sync_snapshot(
            cursor, "marketpulse.daily_summary", "stage_daily_summary",
            DAILY_COLUMNS, ("symbol", "session"), daily_rows,
        )
        _sync_snapshot(
            cursor, "marketpulse.volatility_predictions", "stage_volatility_predictions",
            PREDICTION_COLUMNS,
            ("symbol", "observation_date", "target_date"), prediction_rows,
        )
    return {"daily_rows": len(daily_rows), "prediction_rows": len(prediction_rows)}


def publish_gold(spark: Any, store: Any) -> dict[str, Any]:
    data_root = Path(os.environ["MP_DATA_ROOT"])
    silver_root = Path(os.environ["MP_MARKET_BARS"])
    gold_root = store.root
    validate_real_source(
        data_root, silver_root, gold_root,
        os.environ.get("MP_PUBLICATION_PROVENANCE", ""),
    )
    if not (gold_root / "daily" / "_delta_log").is_dir():
        raise FileNotFoundError("Gold daily Delta table is unavailable")

    daily_rows = _daily_rows(spark, silver_root, gold_root)
    prediction_rows, prediction_status = _prediction_rows(spark, gold_root)

    import psycopg2

    connection = None
    try:
        connection = psycopg2.connect(
            host=os.environ["MP_POSTGRES_HOST"],
            port=int(os.environ.get("MP_POSTGRES_PORT", "5432")),
            dbname=os.environ["MP_POSTGRES_DB"],
            user=os.environ["MP_POSTGRES_USER"],
            password=os.environ["MP_POSTGRES_PASSWORD"],
            connect_timeout=10,
        )
        with connection:
            counts = sync_snapshots(connection, daily_rows, prediction_rows)
    except psycopg2.Error as error:
        raise RuntimeError(
            f"PostgreSQL publication failed ({type(error).__name__})"
        ) from None
    finally:
        if connection is not None:
            connection.close()
    return {**counts, "prediction_status": prediction_status}
