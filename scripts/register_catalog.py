"""Register existing canonical Delta locations; never create or rewrite data."""

import json
from pathlib import Path


def table_locations(paths, gold: Path) -> dict[str, Path]:
    """Stable catalog names shared by governance and orchestration."""
    return {
        "bronze.raw_history": paths.bronze_history,
        "bronze.raw_stream": paths.bronze_stream,
        "silver.market_bars": paths.market_bars,
        "silver.instruments": paths.instruments,
        "silver.quarantine": paths.quarantine,
        "gold.daily": gold / "daily", "gold.features": gold / "features",
        "gold.predictions": gold / "predictions",
    }


def register(spark, locations: dict[str, Path]) -> dict[str, list[str]]:
    """Idempotently bind names to existing tables, refusing location conflicts."""
    from delta.tables import DeltaTable

    report = {"registered": [], "unavailable": []}
    for qualified, path in locations.items():
        if not DeltaTable.isDeltaTable(spark, path.as_uri()):
            report["unavailable"].append(qualified)
            continue
        database, table = qualified.split(".")
        spark.sql(f"CREATE DATABASE IF NOT EXISTS `{database}`")
        if spark.catalog.tableExists(qualified):
            actual = spark.sql(f"DESCRIBE DETAIL `{database}`.`{table}`").first().location
            from urllib.parse import unquote, urlparse
            if Path(unquote(urlparse(actual).path)).resolve() != path.resolve():
                raise ValueError(f"Catalog location conflict: {qualified}")
        else:
            location = path.as_uri().replace("'", "''")
            spark.sql(f"CREATE TABLE `{database}`.`{table}` USING DELTA LOCATION '{location}'")
        report["registered"].append(qualified)
    return report


def main() -> None:
    from config.paths import LakehousePaths, settings
    from config.spark import create_spark_session

    env = settings()
    if not env.get("MP_HIVE_METASTORE_URI"):
        raise ValueError("MP_HIVE_METASTORE_URI required for a shared catalog")
    paths = LakehousePaths.from_env()
    gold = Path(env.get("MP_GOLD_ROOT") or paths.market_bars.parent.parent / "gold").resolve()
    spark = create_spark_session("MarketPulse catalog registration")
    try:
        print(json.dumps(register(spark, table_locations(paths, gold))))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
