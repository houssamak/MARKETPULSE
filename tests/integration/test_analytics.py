"""Démonstration entièrement synthétique, sans réseau de marché ni table partagée."""

from datetime import UTC, date, datetime, timedelta
from collections.abc import Iterator
import math
from pathlib import Path
from uuid import UUID

import pytest
from pyspark.sql import SparkSession, functions as F

from analytics.cube import queries
from analytics.features import features, split
from analytics.gold import refresh
from analytics.model import predict, tracking, train
from analytics.sessions import regular_hours, schedule, validate
from analytics.storage import Storage
from config.paths import LakehousePaths
from config.spark import create_spark_session
from contracts.market_bar import MarketBar
from contracts.spark_schemas import MARKET_BARS, spark_row
from lakehouse.silver import write_silver

START = date(2026, 1, 5)


@pytest.fixture(scope="module")
def spark(tmp_path_factory) -> Iterator[SparkSession]:
    session = create_spark_session("Gold synthétique", "local[2]", 2,
                                   tmp_path_factory.mktemp("warehouse"))
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def bar(symbol: str, day: date, minute: int, price: float, volume: int,
        mode: str = "historical") -> dict:
    hour = 13 if day >= date(2026, 3, 9) else 14
    stamp = datetime(day.year, day.month, day.day, hour, 30, tzinfo=UTC) + timedelta(minutes=minute)
    record = MarketBar.model_validate(dict(
        symbol=symbol, timestamp=stamp, open=price, high=price + 1, low=price - 1,
        close=price, volume=volume, provider="alpaca", feed="iex", acquisition_mode=mode,
        received_at=stamp + timedelta(minutes=1), schema_version="1.0.0", event_type="bar",
    ))
    return spark_row(record)


def publish(spark: SparkSession, root: Path, rows: list[dict]) -> Storage:
    """Appeler le vrai réconciliateur de Hiba avec des candidats déjà validés."""
    paths = LakehousePaths(**{field: root / field for field in LakehousePaths.__annotations__})
    records = [{**row, "event_id": str(UUID(int=index))} for index, row in enumerate(rows, 1)]
    write_silver(spark, spark.createDataFrame(records, MARKET_BARS), paths)
    return Storage(paths.market_bars, root / "gold")


def test_calendar_and_conflict(spark: SparkSession) -> None:
    """Demi-séance, jour férié et doublon non résolu en amont."""
    friday = date(2026, 11, 27)
    stamps = [datetime(2026, 11, day, hour, minute, tzinfo=UTC)
              for day, hour, minute in [(26, 15, 0), (27, 14, 30), (27, 17, 59), (27, 18, 0)]]
    sample = bar("AAA", friday, 0, 100, 10)
    bars = spark.createDataFrame([{**sample, "timestamp": t} for t in stamps], MARKET_BARS)
    calendar = schedule(spark, friday - timedelta(days=1), friday)
    kept = regular_hours(bars, calendar).collect()
    assert len(kept) == 2 and all(r.target_date == date(2026, 11, 30) for r in kept)
    with pytest.raises(ValueError, match="conflit"):
        validate(bars.unionByName(bars.withColumn("volume", F.lit(0).cast("long"))))


def test_replay(spark: SparkSession, tmp_path: Path) -> None:
    second = START + timedelta(days=1)
    rows = [bar("AAA", START, 0, 100, 10), bar("AAA", START, 1, 110, 20),
            bar("AAA", START, 3, 99, 30), bar("AAA", START, -1, 180, 999),
            bar("BBB", START, 0, 200, 40), bar("BBB", START, 1, 200, 50),
            bar("AAA", second, 0, 150, 60), bar("BBB", second, 0, 70, 80)]
    store = publish(spark, tmp_path, rows)
    validate(spark.read.format("delta").load(store.silver.as_uri()), inspect=True)
    refresh(spark, store, rebuild=True, now=datetime(2026, 1, 6, 20, tzinfo=UTC))

    def collect() -> dict:
        return {(r.symbol, r.session): r for r in store.read(spark, "daily").collect()}

    first = collect()
    assert len(first) == 4
    known = first["AAA", START]
    assert (known.minutes, known.volume, known.close) == (3, 60, 99)
    assert known.volatility == pytest.approx(math.hypot(math.log(1.1), math.log(.9)))
    assert first["BBB", START].volatility == 0
    assert first["AAA", second].volatility is None and not first["AAA", second].finished
    assert refresh(spark, store, rebuild=False)["affected"] == 2
    assert collect()["AAA", second].finished

    rows.append({**rows[0], "acquisition_mode": "replay"})
    rows.append(bar("AAA", second, 2, 165, 100, "live"))
    publish(spark, tmp_path, rows)
    change = refresh(spark, store, rebuild=False)
    print("Replay et ajout", change)
    assert change["affected"] == 1
    after = collect()
    assert after["AAA", START] == known
    assert after["AAA", second].volume == 160 and after["AAA", second].finished

    # Une correction acceptée remplace l'ancienne mesure dans la référence.
    rows[1] = {**bar("AAA", START, 1, 105, 25, "live"), "event_type": "updated_bar"}
    # Deux candidats concurrents font retirer l'unique minute de BBB ce jour-là.
    rows.append(bar("BBB", second, 0, 80, 80, "live"))
    publish(spark, tmp_path, rows)
    assert refresh(spark, store, rebuild=False)["affected"] == 2
    final = collect()
    assert ("BBB", second) not in final
    corrected = final["AAA", START]
    assert corrected.volume == 65
    assert corrected.volatility == pytest.approx(math.hypot(math.log(1.05), math.log(99/105)))
    print("Avant et après correction", known, corrected)
    assert refresh(spark, store, rebuild=False)["affected"] == 0
    refresh(spark, store, rebuild=True)
    assert collect() == final
    queries(spark, store, START, "AAA")
    cube = spark.table("cube_daily")
    assert cube.where("level_id = 2 AND symbol = 'AAA'").first().total_volume == 225
    assert cube.where("level_id = 7").first().total_volume == 315


def test_pipeline(spark: SparkSession, tmp_path: Path, monkeypatch) -> None:
    monkeypatch.delenv("MLFLOW_TRACKING_URI", raising=False)
    days = [START + timedelta(days=i) for i in range(72)]
    days = [d for d in days if d.weekday() < 5 and d not in (date(2026, 1, 19), date(2026, 2, 16))]
    assert len(days) == 50
    rows = []
    for i, day in enumerate(days):
        for symbol, base in [("AAA", 100), ("BBB", 210)]:
            for j, change in enumerate([0, (i * 7 + base) % 11, (i * 3 + base) % 7]):
                rows.append(bar(symbol, day, j, base + i + change, base + i + j))
    store = publish(spark, tmp_path, rows)
    print("Données synthétiques", len(rows), days[0], days[-1], tmp_path)
    refresh(spark, store, rebuild=True)
    daily = store.read(spark, "daily")
    assert daily.count() == 100
    assert daily.where("minutes <> 3").count() == 0
    gap = daily.where(~((F.col("symbol") == "AAA") & (F.col("session") == days[10])))
    audit = features(gap).where("observation_date = '2026-01-16'").collect()
    assert len(audit) == 2
    for row in audit:
        assert row.target_date == date(2026, 1, 20)
        assert (row.label is None) == (row.symbol == "AAA")

    report = train(spark, store, "synthetic")
    print("MLflow", report)
    assert tracking(store).get_run(report["model_id"]).data.params["provenance"] == "synthetic"
    data = store.read(spark, "features")
    values = {(r.symbol, r.observation_date): r for r in data.collect()}
    for symbol in ["AAA", "BBB"]:
        for i in range(2, 50):
            row = values[symbol, days[i]]
            assert row.lag1 == values[symbol, days[i-1]].volatility
            assert row.lag2 == values[symbol, days[i-2]].volatility
            assert row.mean3 == pytest.approx((row.volatility + row.lag1 + row.lag2) / 3)
            if i < 49:
                assert row.target_date == days[i+1]
                assert row.label == values[symbol, days[i+1]].volatility
            else:
                assert row.label is None
    for name, part in split(data).items():
        assert part.count() == {"train": 54, "validation": 18, "test": 18}[name]
    assert report["train_target_end"] < report["validation_start"]
    assert report["validation_target_end"] < report["test_start"]
    for _ in range(2):
        assert predict(spark, store) == 2
    results = store.read(spark, "predictions").collect()
    print("Prévisions", results)
    assert {r.symbol for r in results} == {"AAA", "BBB"}
    assert all(r.observation_date == days[-1] and r.target_date == date(2026, 3, 18)
               and r.model_id == report["model_id"] and r.prediction >= 0 for r in results)
