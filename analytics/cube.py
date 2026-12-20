"""Cube à la demande pour garder une seule version des indicateurs."""

from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession

from analytics.storage import Storage


def queries(spark: SparkSession, store: Storage, day: date, ticker: str) -> None:
    sql = Path(__file__).parent
    store.read(spark, "daily").createOrReplaceTempView("daily")
    spark.sql((sql / "cube.sql").read_text(encoding="utf-8")).createOrReplaceTempView("cube_daily")
    for query in (sql / "questions.sql").read_text(encoding="utf-8").split(";"):
        if query.strip():
            result = spark.sql(query, args={"day": day, "ticker": ticker})
            result.show(result.count(), truncate=False)
