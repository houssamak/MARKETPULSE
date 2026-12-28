"""Evaluate Silver quality with Great Expectations and keep invalid Bronze events."""

from uuid import NAMESPACE_URL, UUID, uuid5

import great_expectations as gx
from delta.tables import DeltaTable
from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, functions as F

from config.paths import LakehousePaths
from config.spark import create_spark_session
from contracts.quarantine import QuarantineRecord
from contracts.spark_schemas import QUARANTINE, spark_row
from ingestion.historical.checkpoint import now
from lakehouse.silver import KEY, candidates, read_bronze, unique_bars, write_silver

PRICE_COLUMNS = ("open", "high", "low", "close", "vwap")


def gx_result(frame: DataFrame, name: str, predicate: str):
    """Run a Spark SQL expectation through a GX dataframe batch."""
    context = gx.get_context(mode="ephemeral")
    source = context.data_sources.add_spark(name="marketpulse")
    asset = source.add_dataframe_asset(name=name)
    definition = asset.add_batch_definition_whole_dataframe(name="snapshot")
    batch = definition.get_batch(batch_parameters={"dataframe": frame})
    expectation = gx.expectations.UnexpectedRowsExpectation(
        unexpected_rows_query="SELECT * FROM {batch} WHERE " + predicate,
    )
    return batch.validate(expectation, result_format="BASIC")


def reject(row, stamp: str) -> dict:
    errors = row.errors
    try:
        event_id = UUID(row.event_id) if row.event_id else None
    except ValueError:
        event_id = None
    value = QuarantineRecord.model_validate({
        "quarantine_id": uuid5(NAMESPACE_URL, f"marketpulse/{row.event_id}/{row.raw_payload}"),
        "event_id": event_id,
        "raw_payload": row.raw_payload, "source": "kafka" if row.provider == "unknown" else row.provider,
        "feed": row.feed if row.feed == "iex" else None,
        "acquisition_mode": row.acquisition_mode if row.acquisition_mode in
        {"historical", "live", "replay"} else None,
        "rejected_at": stamp, "validation_stage": "bronze_to_silver",
        "error_codes": [error.code for error in errors],
        "error_messages": [error.message for error in errors],
        "schema_version": "1.0.0",
    })
    return spark_row(value)


def run(spark: SparkSession, paths: LakehousePaths) -> dict:
    """Validate the same Bronze snapshot used for routing and Silver publication."""
    evaluated = candidates(read_bronze(spark, paths)).withColumn(
        "errors", F.from_json(F.get_json_object("assessment", "$.errors"),
                              "array<struct<code:string,message:string>>")
    ).persist(StorageLevel.DISK_ONLY)
    try:
        invalid = evaluated.where("bar IS NULL")
        valid = evaluated.where("bar IS NOT NULL").select("bar.*")
        prices = [
            f"(bar.{name} IS NOT NULL AND (bar.{name} <= 0 OR isnan(bar.{name}) "
            f"OR bar.{name} = CAST('Infinity' AS DOUBLE)))"
            for name in PRICE_COLUMNS
        ]
        invalid_rules = [
            "bar IS NULL", "bar.symbol IS NULL", "trim(bar.symbol) = ''",
            "bar.timestamp IS NULL", "bar.timestamp <> date_trunc('MINUTE', bar.timestamp)",
            "bar.volume IS NULL", "bar.volume < 0", "bar.trade_count < 0",
            *(f"bar.{name} IS NULL" for name in PRICE_COLUMNS if name != "vwap"),
            *prices, "bar.high < bar.low",
            "bar.open NOT BETWEEN bar.low AND bar.high",
            "bar.close NOT BETWEEN bar.low AND bar.high",
        ]
        bad_rows = evaluated.select("event_id", "bar").where(" OR ".join(invalid_rules))
        expectation = gx_result(bad_rows, "bronze", "1 = 1")
        rejected = invalid.count()
        if expectation.success != (rejected == 0):
            raise RuntimeError("Désaccord entre Great Expectations et le routage des rejets")
        silver = unique_bars(valid)
        duplicate_keys = silver.groupBy(*KEY).count().where("count > 1")
        uniqueness = gx_result(duplicate_keys, "silver_keys", "1 = 1")
        if not uniqueness.success:
            raise RuntimeError("Clé métier Silver non unique")
        target = paths.quarantine.as_uri()
        stamp = now()
        rows = spark.createDataFrame(
            invalid.select("event_id", "raw_payload", "provider", "feed", "acquisition_mode", "errors")
            .rdd.map(lambda row: reject(row, stamp)), QUARANTINE,
        ).dropDuplicates(["quarantine_id"])
        if DeltaTable.isDeltaTable(spark, target):
            (DeltaTable.forPath(spark, target).alias("stored").merge(
                rows.alias("incoming"), "stored.quarantine_id = incoming.quarantine_id"
            ).whenNotMatchedInsertAll().execute())
        else:
            rows.write.format("delta").save(target)
        write_silver(spark, valid, paths)
        total = evaluated.count()
        counts = invalid.select(F.explode("errors").alias("error")).groupBy("error.code").count()
        return {"processed": total, "valid": total - rejected, "rejected": rejected,
                "rejection_rate": rejected / total if total else 0.0,
                "silver_rows": silver.count(), "gx_success": expectation.success,
                "errors": {row[0]: row[1] for row in counts.collect()}}
    finally:
        evaluated.unpersist()


if __name__ == "__main__":
    import json

    spark = create_spark_session("MarketPulse qualité Silver")
    try:
        print(json.dumps(run(spark, LakehousePaths.from_env())))
    finally:
        spark.stop()