"""Build reproducible Silver snapshots from the available Bronze tables."""

import json
from typing import Any

from delta.tables import DeltaTable
from pydantic import ValidationError
from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from config.paths import LakehousePaths
from config.spark import create_spark_session
from contracts.instrument import Instrument
from contracts.market_bar import MarketBar
from contracts.spark_schemas import INSTRUMENTS, MARKET_BARS, RAW_HISTORY, spark_row

KEY = ("symbol", "timestamp", "feed")
MEASURES = ("open", "high", "low", "close", "volume", "trade_count", "vwap")
FIELDS = dict(zip(("timestamp", *MEASURES), ("t", "o", "h", "l", "c", "v", "n", "vw"), strict=True))


def assess(row: dict[str, Any]) -> str:
    """Return normalized candidate or structured field errors without losing source data."""
    try:
        payload = json.loads(row["raw_payload"])
        values = payload["bar"]
        candidate = MarketBar.model_validate({
            **{name: row[name] for name in ("provider", "feed", "acquisition_mode", "event_type",
                                            "received_at", "schema_version")},
            "symbol": payload["symbol"],
            **{name: values.get(source) for name, source in FIELDS.items()},
        })
        return json.dumps({"bar": {**candidate.model_dump(mode="json"), "event_id": row["event_id"]}})
    except ValidationError as exc:
        errors = exc.errors(include_url=False, include_input=False, include_context=False)
        return json.dumps({"errors": [{"code": error["type"], "message":
                           ".".join(map(str, error["loc"])) + " " + error["msg"]} for error in errors]})
    except (ValueError, KeyError, TypeError, AttributeError):
        return '{"errors":[{"code":"PAYLOAD","message":"Payload illisible ou structure absente"}]}'


def candidates(bronze: DataFrame) -> DataFrame:
    """Evaluate each unique technical event against the phase 2 contract."""
    convert = F.udf(lambda row: assess(row.asDict()), "string")
    columns = [F.col(name) for name in RAW_HISTORY.fieldNames() if name != "received_at"]
    columns.append(F.date_format("received_at", "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'").alias("received_at"))
    result = bronze.dropDuplicates(["event_id", "raw_payload"]).withColumn(
        "assessment", convert(F.struct(*columns))
    )
    return result.withColumn("bar", F.from_json(F.get_json_object("assessment", "$.bar"), MARKET_BARS))


def unique_bars(valid: DataFrame) -> DataFrame:
    """Coalesce identical measurements and withhold conflicting market values."""
    distinct = valid.dropDuplicates([*KEY, *MEASURES])
    clear = distinct.groupBy(*KEY).count().where("count = 1").drop("count")
    order = Window.partitionBy(*KEY).orderBy("event_id")
    return (valid.join(clear, list(KEY)).withColumn("_rank", F.row_number().over(order))
            .where("_rank = 1").select(*MARKET_BARS.fieldNames()))


def read_bronze(spark: SparkSession, paths: LakehousePaths) -> DataFrame:
    frames = [spark.read.format("delta").load(path.as_uri()).select(*RAW_HISTORY.fieldNames())
              for path in (paths.bronze_history, paths.bronze_stream)
              if DeltaTable.isDeltaTable(spark, path.as_uri())]
    if len(frames) == 2:
        return frames[0].unionByName(frames[1])
    if frames:
        return frames[0]
    raise ValueError("Aucune table Bronze disponible")


def write_silver(spark: SparkSession, valid: DataFrame, paths: LakehousePaths) -> None:
    """Refresh Silver from the Bronze snapshot, keeping unresolved conflicts in Bronze."""
    bars = unique_bars(valid)
    bars.write.format("delta").mode("overwrite").save(paths.market_bars.as_uri())
    instrument_file = paths.raw_history / "_instruments.json"
    if instrument_file.is_file():
        instruments = json.loads(instrument_file.read_bytes())["instruments"]
        records = [spark_row(Instrument.model_validate(row)) for row in instruments]
        frame = spark.createDataFrame(records, INSTRUMENTS)
        frame.write.format("delta").mode("overwrite").save(paths.instruments.as_uri())


def main() -> None:
    paths = LakehousePaths.from_env()
    spark = create_spark_session("MarketPulse Silver")
    try:
        evaluated = candidates(read_bronze(spark, paths))
        write_silver(spark, evaluated.where("bar IS NOT NULL").select("bar.*"), paths)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
