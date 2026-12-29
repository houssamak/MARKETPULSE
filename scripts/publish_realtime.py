"""Publish Bronze transport events without changing batch tables or deleting old data."""

import argparse
import json
import math
import os
from datetime import datetime, timezone
from typing import Any, Iterable

from pydantic import ValidationError

from contracts.market_bar import MarketBar

COLUMNS = (
    "kafka_topic", "kafka_partition", "kafka_offset", "event_id", "provider", "feed",
    "acquisition_mode", "event_type", "received_at", "symbol", "market_at", "open", "high",
    "low", "close", "volume", "trade_count", "vwap", "validation_status", "validation_errors", "raw_payload",
)
KEYS = COLUMNS[:3]
MEASURES = {"timestamp": "t", "open": "o", "high": "h", "low": "l", "close": "c",
            "volume": "v", "trade_count": "n", "vwap": "vw"}


def utc(value: datetime) -> datetime:
    """Spark returns naive datetimes for UTC session timestamps."""
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def normalize(row: dict[str, Any]) -> tuple:
    """Validate the display bar, retaining invalid source events with explicit status."""
    metadata = {key: row[key] for key in (
        "provider", "feed", "acquisition_mode", "event_type", "received_at", "schema_version")}
    metadata["received_at"] = utc(metadata["received_at"])
    bar = None
    errors = []
    try:
        payload = json.loads(row["raw_payload"])
        values = {name: payload["bar"].get(alias) for name, alias in MEASURES.items()}
        # The live SDK may return integral counts as floats; never truncate fractions.
        for name in ("volume", "trade_count"):
            value = values[name]
            if isinstance(value, float) and math.isfinite(value) and value.is_integer():
                values[name] = int(value)
        bar = MarketBar.model_validate({**metadata, "symbol": payload["symbol"], **values})
    except ValidationError as error:
        errors = sorted({detail["type"] for detail in error.errors(include_input=False)})
    except (ValueError, KeyError, TypeError, AttributeError):
        errors = ["PAYLOAD"]
    display = ((bar.symbol, bar.timestamp, bar.open, bar.high, bar.low, bar.close,
                bar.volume, bar.trade_count, bar.vwap) if bar else (None,) * 9)
    return (
        row["kafka_topic"], row["kafka_partition"], row["kafka_offset"], row["event_id"],
        row["provider"], row["feed"], row["acquisition_mode"], row["event_type"],
        metadata["received_at"], *display, "valid" if bar else "invalid", errors, row["raw_payload"],
    )


def connection():
    """Use the dedicated application role, never administrator credentials."""
    import psycopg2

    return psycopg2.connect(
        host=os.environ["MP_POSTGRES_HOST"], port=int(os.environ.get("MP_POSTGRES_PORT", "5432")),
        dbname=os.environ.get("MP_POSTGRES_DB", "marketpulse"), user=os.environ["MP_POSTGRES_USER"],
        password=os.environ["MP_POSTGRES_PASSWORD"], connect_timeout=10,
        options="-c statement_timeout=30000",
    )


def upsert(connection: Any, rows: Iterable[tuple]) -> int:
    """Bound memory to 500 records. The caller owns the transaction and rollback."""
    from psycopg2.extras import execute_values

    mutable = COLUMNS[3:]
    assignments = ", ".join(f"{name}=EXCLUDED.{name}" for name in mutable)
    old_values = ", ".join("stored." + name for name in mutable)
    new_values = ", ".join("EXCLUDED." + name for name in mutable)
    sql = (f"INSERT INTO marketpulse.realtime_bars AS stored ({', '.join(COLUMNS)}) VALUES %s "
           f"ON CONFLICT ({', '.join(KEYS)}) DO UPDATE SET {assignments}, published_at=clock_timestamp() "
           f"WHERE ({old_values}) IS DISTINCT FROM ({new_values})")
    changed, batch = 0, {}
    with connection.cursor() as cursor:
        for row in rows:
            batch[row[:3]] = row
            if len(batch) >= 500:
                execute_values(cursor, sql, list(batch.values()), page_size=500)
                changed += cursor.rowcount
                batch.clear()
        if batch:
            execute_values(cursor, sql, list(batch.values()), page_size=500)
            changed += cursor.rowcount
    return changed


def publish(frame: Any) -> dict[str, int]:
    """Commit PostgreSQL only after Bronze has been committed by the caller."""
    import psycopg2

    conn = connection()
    try:
        with conn:
            changed = upsert(conn, (normalize(row.asDict()) for row in frame.toLocalIterator()))
            with conn.cursor() as cursor:
                cursor.execute("SELECT count(*) FROM marketpulse.realtime_bars")
                total = cursor.fetchone()[0]
        report = {"realtime_changed": changed, "realtime_total": total}
        print(json.dumps(report), flush=True)
        return report
    except psycopg2.Error as error:
        raise RuntimeError(f"Realtime publication failed ({type(error).__name__})") from None
    finally:
        conn.close()


def publish_existing(spark: Any, paths: Any) -> dict[str, int] | None:
    """Recover events committed to Bronze before publication was enabled/interrupted."""
    from delta.tables import DeltaTable

    if not DeltaTable.isDeltaTable(spark, paths.bronze_stream.as_uri()):
        return None
    return publish(spark.read.format("delta").load(paths.bronze_stream.as_uri()))


def status() -> dict:
    """Read counts and last available dates, without starting Spark or changing rows."""
    conn = connection()
    try:
        conn.set_session(readonly=True)
        with conn.cursor() as cursor:
            cursor.execute("SELECT count(*),max(market_at),max(received_at),max(published_at) "
                           "FROM marketpulse.realtime_bars")
            count, market, received, published = cursor.fetchone()
            cursor.execute("SELECT acquisition_mode,count(*) FROM marketpulse.realtime_bars GROUP BY 1")
            modes = dict(cursor.fetchall())
        return {"postgres_realtime_rows": count, "modes": modes,
                "latest_market_at": market.isoformat() if market else None,
                "latest_received_at": received.isoformat() if received else None,
                "latest_published_at": published.isoformat() if published else None}
    finally:
        conn.close()


def main() -> None:
    from config.paths import LakehousePaths
    from config.spark import create_spark_session

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    if parser.parse_args().check:
        print(json.dumps(status()))
        return
    spark = create_spark_session("MarketPulse realtime PostgreSQL publication")
    try:
        publish_existing(spark, LakehousePaths.from_env())
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
