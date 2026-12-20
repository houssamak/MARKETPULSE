"""Calendrier régulier américain et contrôle de l'instantané Silver IEX."""

from datetime import date, timedelta

import exchange_calendars as xc
from pyspark.sql import DataFrame, SparkSession, functions as F

from contracts.spark_schemas import MARKET_BARS
from lakehouse.silver import KEY


def schedule(spark: SparkSession, start: date, end: date) -> DataFrame:
    """Bornes UTC exactes, y compris changements d'heure et demi-séances."""
    calendar = xc.get_calendar("XNYS", start=start - timedelta(days=15),
                               end=end + timedelta(days=15))
    days = calendar.schedule
    rows = [(day.date(), row.open.to_pydatetime(), row.close.to_pydatetime(),
             following.date())
            for (day, row), following in zip(days.iterrows(), days.index[1:])
            if start <= day.date() <= end]
    return spark.createDataFrame(
        rows, "session date, opens_at timestamp, closes_at timestamp, target_date date"
    )


def regular_hours(bars: DataFrame, calendar: DataFrame) -> DataFrame:
    local = F.from_utc_timestamp("timestamp", "America/New_York")
    return (bars.withColumn("session", F.to_date(local))
            .join(F.broadcast(calendar), "session")
            .where("timestamp >= opens_at AND timestamp < closes_at"))


def validate(bars: DataFrame, *, inspect: bool = False) -> tuple[date, date]:
    """Refuser tout doublon en aval de la réconciliation Silver."""
    if inspect:
        bars.printSchema()
    types = {field.name: field.dataType for field in bars.schema}
    missing = [f.name for f in MARKET_BARS if types.get(f.name) != f.dataType]
    if missing:
        raise ValueError(f"Colonnes Silver absentes ou types incompatibles : {missing}")
    required = [f.name for f in MARKET_BARS if not f.nullable]
    checks = [F.count_if(F.col(name).isNull()).alias("null_" + name) for name in required]
    summary = bars.agg(
        F.count("*").alias("rows"), F.sort_array(F.collect_set("symbol")).alias("symbols"),
        F.min(F.to_date("timestamp")).alias("first_utc"),
        F.max(F.to_date("timestamp")).alias("last_utc"),
        F.count_if(F.expr("feed <> 'iex' OR provider <> 'alpaca' OR close <= 0 "
                          "OR isnan(close) OR volume < 0")).alias("invalid"), *checks
    ).first().asDict()
    summary["duplicate_keys"] = bars.groupBy(*KEY).count().where("count > 1").count()
    start = summary["first_utc"] or date.today()
    end = summary["last_utc"] or start
    if inspect:
        regular = regular_hours(bars, schedule(bars.sparkSession, start, end))
        summary.update(regular.agg(F.countDistinct("session").alias("sessions"),
                                   F.count("*").alias("regular_rows")).first().asDict())
        print(summary)
    if any(summary[k] for k in summary if k.startswith("null_") or k in ("invalid", "duplicate_keys")):
        raise ValueError(f"Silver invalide ou conflit de clé : {summary}")
    return start, end
