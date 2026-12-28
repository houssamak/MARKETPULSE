"""Airflow adapter: run Hiba's quality module and record its actual report."""

import argparse
import json
import os
import time
from pathlib import Path

from monitoring.snapshots import write_snapshot


def main() -> None:
    from config.paths import LakehousePaths
    from config.spark import create_spark_session

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot-only", action="store_true")
    arguments = parser.parse_args()
    paths = LakehousePaths.from_env()
    spark = create_spark_session("MarketPulse operational quality adapter")
    try:
        if arguments.snapshot_only:
            from delta.tables import DeltaTable
            from pyspark.sql import functions as F

            report = {"scope": "current_quarantine_snapshot", "errors": {}}
            if not DeltaTable.isDeltaTable(spark, paths.quarantine.as_uri()):
                raise FileNotFoundError("Quarantine table unavailable")
            rejected = spark.read.format("delta").load(paths.quarantine.as_uri())
            report["rejected"] = rejected.count()
            report["errors"] = {
                row[0]: row[1] for row in rejected.select(
                    F.explode("error_codes").alias("code")
                ).groupBy("code").count().collect()
            }
        else:
            from quality.validate import run

            report = {**run(spark, paths), "scope": "last_quality_run"}
        report["observed_at"] = time.time()
        destination = Path(os.environ.get(
            "MP_QUALITY_METRICS_PATH", str(paths.checkpoints.parent / "monitoring/quality.json")
        ))
        write_snapshot(destination, report)
        print(json.dumps(report))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
