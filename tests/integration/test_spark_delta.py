"""Real local Spark/Delta round trip with two synthetic minute bars."""

from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import functions as F

from config.spark import create_spark_session
from contracts.market_bar import MarketBar
from contracts.spark_schemas import MARKET_BARS, spark_row


def test_delta_round_trip(tmp_path: Path) -> None:
    """Check UTC instants, storage types, values and the Delta transaction log."""
    bars = [
        MarketBar.model_validate({
            "symbol": f"TEST{index}",
            "timestamp": "2026-01-05T09:30:00-05:00",
            "received_at": "2026-01-05T14:31:02.123456Z",
            "provider": "alpaca", "feed": "iex", "acquisition_mode": "replay",
            "event_type": "bar", "schema_version": "1.0.0",
            "open": 10, "high": 12, "low": 8, "close": 11, "volume": index,
            "trade_count": index or None, "vwap": 10.25 if index else None,
        })
        for index in range(2)
    ]
    with TemporaryDirectory(dir=tmp_path) as directory:
        root = Path(directory)
        table = root / "synthetic_bars"
        spark = create_spark_session(
            app_name="MarketPulse synthetic smoke", master="local[2]",
            shuffle_partitions=2, warehouse=root / "warehouse",
        )
        try:
            assert spark.conf.get("spark.sql.session.timeZone") == "UTC"
            frame = spark.createDataFrame([spark_row(bar) for bar in bars], MARKET_BARS)
            frame.printSchema()
            frame.write.format("delta").save(table.as_uri())
            assert any((table / "_delta_log").glob("*.json"))
            stored = spark.read.format("delta").load(table.as_uri())
            assert stored.count() == len(bars)
            # Delta readers may widen column nullability.
            assert stored.dtypes == frame.dtypes
            rows = stored.select(
                *[name for name in stored.columns if name not in ("timestamp", "received_at")],
                F.unix_micros("timestamp").alias("timestamp"),
                F.unix_micros("received_at").alias("received_at"),
            ).orderBy("symbol").collect()
            for row, bar in zip(rows, bars, strict=True):
                expected = spark_row(bar)
                expected["event_id"] = None
                for name in ("timestamp", "received_at"):
                    expected[name] = round(getattr(bar, name).timestamp() * 1_000_000)
                assert row.asDict() == expected
        finally:
            spark.stop()
