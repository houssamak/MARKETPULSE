"""Load verified historical JSONL batches into the Bronze Delta table."""

import json
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import StructType

from config.paths import LakehousePaths, PROJECT_ROOT, settings
from config.spark import create_spark_session
from contracts.spark_schemas import RAW_HISTORY
from ingestion.historical.storage import intact

_METADATA = StructType([field for field in RAW_HISTORY if field.name != "raw_payload"])


def completed_files(root: Path, checkpoints: Path) -> list[str]:
    """Read immutable files of completed batches from a single plan."""
    plan = json.loads((checkpoints / "latest.json").read_bytes())
    files = []
    for key in plan["batch_ids"]:
        manifest = checkpoints / "batches" / f"{key}.json"
        if not manifest.exists():
            continue
        record = json.loads(manifest.read_bytes())
        if record["status"] != "COMPLETED":
            continue
        manifest_path = record["path"].replace("\\", "/")
        path = (root / manifest_path).resolve()
        if not path.is_relative_to(root.resolve()) or not intact(path, record):
            raise ValueError(f"Lot historique invalide {key}")
        if record["rows"]:
            files.append(path.as_posix())
    return files


def bronze_rows(spark: SparkSession, paths: list[str]) -> DataFrame:
    """Extract envelope metadata while retaining the raw JSON payload."""
    source = spark.read.text(paths)
    frame = source.select(F.from_json("value", _METADATA).alias("meta"),
                          F.coalesce(F.get_json_object("value", "$.payload"),
                                     F.lit("null")).alias("raw_payload"))
    return frame.select("meta.*", "raw_payload").select(*RAW_HISTORY.fieldNames())


def write_history(spark: SparkSession, rows: DataFrame, destination: Path) -> None:
    """Insert each technical event once and partition by UTC reception date."""
    target = destination.resolve().as_uri()
    incoming = rows.dropDuplicates(["event_id"]).withColumn(
        "received_date", F.to_date("received_at")
    )
    if not DeltaTable.isDeltaTable(spark, target):
        incoming.write.partitionBy("received_date").format("delta").save(target)
        return
    (DeltaTable.forPath(spark, target).alias("stored")
     .merge(incoming.alias("incoming"), "stored.event_id = incoming.event_id")
     .whenNotMatchedInsertAll().execute())


def main() -> None:
    """Load the configured historical campaign without changing its files."""
    paths = LakehousePaths.from_env()
    override = settings().get("MP_HISTORICAL_CHECKPOINT_PATH")
    checkpoints = (PROJECT_ROOT / override).resolve() if override else paths.checkpoints / "historical"
    files = completed_files(paths.raw_history, checkpoints)
    if not files:
        raise SystemExit("Aucun lot historique non vide et terminé")
    spark = create_spark_session("MarketPulse Bronze historique")
    try:
        write_history(spark, bronze_rows(spark, files), paths.bronze_history)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
