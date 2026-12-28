"""Build a local Spark session with the Delta Lake extensions."""

import sys
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from .paths import LakehousePaths, settings


def create_spark_session(
    app_name: str | None = None,
    master: str | None = None,
    shuffle_partitions: int | None = None,
    warehouse: Path | None = None,
    extra_packages: list[str] | None = None,
) -> SparkSession:
    """Start or reuse a Delta-enabled session. The caller owns its lifecycle."""
    env = settings()
    if shuffle_partitions is None:
        shuffle_partitions = int(env.get("MP_SPARK_SHUFFLE_PARTITIONS") or "4")
    if shuffle_partitions < 1:
        raise ValueError("Spark requires at least one shuffle partition")
    storage = warehouse or LakehousePaths.from_env().warehouse
    builder = (
        SparkSession.builder
        .appName(app_name or env.get("MP_SPARK_APP_NAME") or "MarketPulse")
        .master(master or env.get("MP_SPARK_MASTER") or "local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.warehouse.dir", storage.resolve().as_uri())
        .config("spark.ui.enabled", "false")
        .config("spark.pyspark.python", env.get("PYSPARK_PYTHON") or sys.executable)
        .config("spark.driver.memory", env.get("MP_SPARK_DRIVER_MEMORY") or "4g")
        .config("spark.executor.memory", env.get("MP_SPARK_EXECUTOR_MEMORY") or "4g")
        .config("spark.memory.fraction", "0.7")
        .config("spark.memory.storageFraction", "0.2")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    metastore = env.get("MP_HIVE_METASTORE_URI")
    if metastore:
        builder = (builder.config("spark.hadoop.hive.metastore.uris", metastore)
                   .enableHiveSupport())
    spark = configure_spark_with_delta_pip(builder, extra_packages=extra_packages).getOrCreate()
    metrics_path = env.get("MP_STREAM_METRICS_PATH")
    if metrics_path:
        from monitoring.spark_metrics import attach_listener

        attach_listener(spark, Path(metrics_path))
    return spark
