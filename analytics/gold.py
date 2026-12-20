"""Agrégations quotidiennes et réconciliation des remplacements Delta Silver."""

import json
from datetime import UTC, datetime

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from analytics.sessions import regular_hours, schedule, validate
from analytics.storage import Storage
from lakehouse.silver import KEY

DAILY_KEY = ["symbol", "session"]
VALUES = ["open", "high", "low", "close", "volume"]


def daily(minutes: DataFrame, now: datetime) -> DataFrame:
    """Rendements entre observations consécutives, sans franchir la nuit."""
    order = Window.partitionBy(*DAILY_KEY).orderBy("timestamp")
    returns = minutes.withColumn("r", F.log(F.col("close") / F.lag("close").over(order)))
    return (returns.groupBy(*DAILY_KEY, "closes_at", "target_date").agg(
        F.sum("volume").alias("volume"), F.count("*").alias("minutes"),
        F.min_by("open", "timestamp").alias("open"), F.max("high").alias("high"),
        F.min("low").alias("low"), F.max_by("close", "timestamp").alias("close"),
        F.sqrt(F.sum(F.col("r") * F.col("r"))).alias("volatility")
    ).withColumn("finished", F.col("closes_at") <= F.lit(now)))


def changed_keys(old: DataFrame, current: DataFrame) -> DataFrame:
    """Comparer les valeurs utiles, même quand une minute disparaît de Silver."""
    def measures(frame: DataFrame, name: str) -> DataFrame:
        return frame.select(*KEY, F.struct(*VALUES).alias(name))

    changes = (measures(old, "before").join(measures(current, "after"), list(KEY), "full")
               .where(~F.col("before").eqNullSafe(F.col("after")))
               .select("symbol", F.to_date(F.from_utc_timestamp(
                   "timestamp", "America/New_York")).alias("session")))
    return changes


def refresh(spark: SparkSession, store: Storage, *, rebuild: bool,
            now: datetime | None = None) -> dict:
    """Épingler les lectures et publier la version source dans le même commit que Gold."""
    now = now or datetime.now(UTC)
    source = store.silver.as_uri()
    silver = DeltaTable.forPath(spark, source)
    version = silver.history(1).first().version
    identity = silver.detail().first().id

    def snapshot(number: int) -> DataFrame:
        return spark.read.format("delta").option("versionAsOf", number).load(source)

    bars = snapshot(version)

    def regular_minutes() -> DataFrame:
        start, end = validate(bars)
        calendar = schedule(spark, start, end)
        return regular_hours(bars.select(*KEY, *VALUES), calendar)

    target = store.uri("daily")
    metadata = {"silver_id": identity, "version": version}
    if rebuild:
        (daily(regular_minutes(), now).write.format("delta").mode("overwrite")
         .option("userMetadata", json.dumps(metadata)).save(target))
        return metadata

    gold = DeltaTable.forPath(spark, target)
    last = json.loads(gold.history(1).first().userMetadata or "{}")
    if last.get("silver_id") != identity or last["version"] > version:
        raise ValueError("Source Silver différente ou recul de version, lancer rebuild")
    keys = (gold.toDF().where(~F.col("finished") & (F.col("closes_at") <= F.lit(now)))
            .select(*DAILY_KEY))
    if last["version"] != version:
        # Contrôler aussi les changements de métadonnées sans impact sur les cours.
        minutes = regular_minutes()
        keys = keys.unionByName(changed_keys(snapshot(last["version"]), bars)).distinct()
    keys = keys.cache()
    option = "spark.databricks.delta.commitInfo.userMetadata"
    previous_option = spark.conf.get(option, None)
    try:
        count = keys.count()
        if count:
            if last["version"] == version:
                minutes = regular_minutes()
            updated = daily(minutes.join(F.broadcast(keys), DAILY_KEY, "left_semi"), now)
            # Une clé sans minute régulière restante devient une suppression.
            incoming = keys.join(updated, DAILY_KEY, "left")
            spark.conf.set(option, json.dumps(metadata))
            (gold.alias("g").merge(incoming.alias("s"),
                                   "s.symbol = g.symbol AND s.session = g.session")
             .whenMatchedDelete("s.minutes IS NULL").whenMatchedUpdateAll()
             .whenNotMatchedInsertAll("s.minutes IS NOT NULL").execute())
        elif last["version"] != version:
            # Faire avancer la référence même si seule la provenance a changé.
            (gold.toDF().limit(0).write.format("delta").mode("append")
             .option("userMetadata", json.dumps(metadata)).save(target))
        return {**metadata, "affected": count}
    finally:
        if previous_option is None:
            spark.conf.unset(option)
        else:
            spark.conf.set(option, previous_option)
        keys.unpersist()
