"""Commandes unitaires pour PowerShell et Airflow."""

import argparse
import json
from datetime import date

from analytics.cube import queries
from analytics.gold import refresh
from analytics.sessions import validate
from analytics.storage import Storage
from config.spark import create_spark_session


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    audit = commands.add_parser("inspect")
    audit.add_argument("--start", type=date.fromisoformat)
    audit.add_argument("--end", type=date.fromisoformat)
    commands.add_parser("rebuild")
    commands.add_parser("update")
    cube = commands.add_parser("cube")
    cube.add_argument("--day", type=date.fromisoformat, required=True)
    cube.add_argument("--ticker", required=True)
    commands.add_parser("train").add_argument("--source", choices=["real", "synthetic"], required=True)
    commands.add_parser("predict")
    args = parser.parse_args()
    store = Storage.from_env()
    spark = create_spark_session("MarketPulse " + args.action)
    try:
        if args.action == "inspect":
            bars = spark.read.format("delta").load(store.silver.as_uri())
            if args.start:
                bars = bars.where(bars.timestamp >= args.start)
            if args.end:
                bars = bars.where(bars.timestamp < args.end)
            validate(bars, inspect=True)
        elif args.action in ("rebuild", "update"):
            print(refresh(spark, store, rebuild=args.action == "rebuild"))
        elif args.action == "cube":
            queries(spark, store, args.day, args.ticker)
        else:
            from analytics.model import predict, train

            if args.action == "train":
                print(json.dumps(train(spark, store, args.source), indent=2))
            else:
                print("Prévisions enregistrées", predict(spark, store))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
