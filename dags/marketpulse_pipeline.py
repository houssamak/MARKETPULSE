"""Orchestration quotidienne des snapshots MarketPulse."""

import json
import logging
import os
import socket
import subprocess
from pathlib import Path

import pendulum
from airflow import DAG
from airflow.exceptions import AirflowException, AirflowSkipException
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.utils.trigger_rule import TriggerRule

PROJECT_ROOT = Path("/opt/marketpulse")
SPARK_PYTHON = os.environ.get("MP_SPARK_PYTHON", "/home/airflow/marketpulse-venv/bin/python")


def _run_spark_module(module: str, *arguments: str) -> None:
    environment = {**os.environ, "PYTHONPATH": str(PROJECT_ROOT)}
    result = subprocess.run(
        [SPARK_PYTHON, "-X", "utf8", "-m", module, *arguments],
        cwd=PROJECT_ROOT,
        env=environment,
        check=False,
    )
    if result.returncode:
        raise AirflowException(f"{module} a échoué (code {result.returncode})")


def check_streaming_availability() -> None:
    """Superviser Kafka sans démarrer ni redémarrer le consommateur permanent."""
    host = os.environ.get("MP_STREAMING_HEALTH_HOST", "kafka")
    port = int(os.environ.get("MP_STREAMING_HEALTH_PORT", "9092"))
    try:
        with socket.create_connection((host, port), timeout=3):
            logging.info("Broker streaming joignable sur %s:%s", host, port)
    except OSError as error:
        logging.warning("Broker streaming indisponible (%s)", type(error).__name__)


def ingest_completed_history() -> None:
    checkpoint = Path(os.environ["MP_HISTORICAL_CHECKPOINT_PATH"])
    if not (checkpoint / "latest.json").is_file():
        raise AirflowSkipException(
            "Aucun checkpoint historique disponible; aucune collecte Alpaca n'est déclenchée."
        )
    _run_spark_module("lakehouse.historical")


def validate_and_publish_silver() -> None:
    bronze_paths = (
        Path(os.environ["MP_BRONZE_HISTORY"]),
        Path(os.environ["MP_BRONZE_STREAM"]),
    )
    if not any((path / "_delta_log").is_dir() for path in bronze_paths):
        raise AirflowSkipException("Aucune table Bronze Delta disponible.")
    _run_spark_module("monitoring.quality_job")


def inspect_silver() -> None:
    silver = Path(os.environ["MP_MARKET_BARS"])
    if not (silver / "_delta_log").is_dir():
        raise AirflowSkipException("Aucune table Silver Delta disponible.")
    _run_spark_module("analytics", "inspect")


def refresh_gold() -> None:
    silver = Path(os.environ["MP_MARKET_BARS"])
    if not (silver / "_delta_log").is_dir():
        raise AirflowSkipException("Aucune table Silver Delta disponible pour Gold.")
    result = subprocess.run(
        [SPARK_PYTHON, "-X", "utf8", str(Path(__file__).with_name("spark_jobs.py")),
         "refresh-gold"],
        cwd=PROJECT_ROOT,
        env={**os.environ, "PYTHONPATH": str(PROJECT_ROOT)},
        check=False,
    )
    if result.returncode:
        raise AirflowException(f"Rafraîchissement Gold échoué (code {result.returncode})")


def route_retraining(**context: object) -> str:
    # A scheduled interval can start on Friday and finish on Monday.
    scheduled_date = context.get("data_interval_end") or context["logical_date"]
    return "train_real" if scheduled_date.weekday() == 0 else "skip_retraining"


def train_real_model() -> None:
    result = subprocess.run(
        [SPARK_PYTHON, "-X", "utf8", str(Path(__file__).with_name("spark_jobs.py")),
         "train-real"],
        cwd=PROJECT_ROOT,
        env={**os.environ, "PYTHONPATH": str(PROJECT_ROOT)},
        check=False,
    )
    if result.returncode:
        raise AirflowException(f"Entraînement réel échoué (code {result.returncode})")


def predict_with_valid_model() -> None:
    gold_root = Path(os.environ["MP_GOLD_ROOT"])
    pointer = gold_root / "model.json"
    if not pointer.is_file():
        raise AirflowSkipException("Aucun modèle MLlib publié pour les prévisions.")
    model_id = json.loads(pointer.read_text(encoding="utf-8")).get("model_id")
    if not model_id or not (gold_root / "models" / model_id).is_dir():
        raise AirflowSkipException("Le modèle publié est absent ou incomplet.")
    _run_spark_module("analytics", "predict")


def skip_weekly_retraining() -> None:
    logging.info("Réentraînement réservé au run du lundi.")


def publish_gold_to_postgres() -> None:
    """Publier les snapshots Gold réels dans PostgreSQL."""
    gold_root = Path(os.environ["MP_GOLD_ROOT"])
    if not (gold_root / "daily" / "_delta_log").is_dir():
        raise AirflowSkipException("Aucune table Gold quotidienne à publier.")
    result = subprocess.run(
        [SPARK_PYTHON, "-X", "utf8", str(Path(__file__).with_name("spark_jobs.py")),
         "publish-postgres"],
        cwd=PROJECT_ROOT,
        env={**os.environ, "PYTHONPATH": str(PROJECT_ROOT)},
        check=False,
    )
    if result.returncode:
        raise AirflowException(f"Publication PostgreSQL échouée (code {result.returncode})")


def check_publication_freshness() -> dict:
    """Signaler les données anciennes sans bloquer une campagne historique autorisée."""
    from datetime import datetime, timezone
    from monitoring.exporter import connect
    from monitoring.freshness import assess_freshness, publication_times

    connection = connect("marketpulse")
    try:
        market, published = publication_times(connection)
    finally:
        connection.close()
    report = assess_freshness(market, published, datetime.now(timezone.utc),
                              float(os.environ.get("MP_FRESHNESS_MAX_AGE_HOURS", "96")) * 3600)
    if report["stale"]:
        logging.warning("MARKET_DATA_STALE: %s", json.dumps(report))
        if os.environ.get("MP_FRESHNESS_STRICT", "false").lower() == "true":
            raise AirflowException("Données publiées absentes ou trop anciennes")
    else:
        logging.info("MARKET_DATA_FRESH: %s", json.dumps(report))
    return report


def register_delta_catalog() -> None:
    if not os.environ.get("MP_HIVE_METASTORE_URI"):
        raise AirflowSkipException("Catalogue partagé non configuré.")
    _run_spark_module("scripts.register_catalog")


with DAG(
    dag_id="marketpulse_daily_pipeline",
    description="Bronze/Hiba vers Silver, Gold, MLlib et publication",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    schedule="0 7 * * 1-5",
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "marketpulse", "retries": 0},
    tags=["marketpulse", "zakaria"],
) as dag:
    streaming_availability = PythonOperator(
        task_id="check_streaming_availability",
        python_callable=check_streaming_availability,
    )
    historical_ingestion = PythonOperator(
        task_id="ingest_completed_history",
        python_callable=ingest_completed_history,
    )
    silver_quality = PythonOperator(
        task_id="validate_and_publish_silver",
        python_callable=validate_and_publish_silver,
        trigger_rule=TriggerRule.NONE_FAILED,
    )
    silver_inspection = PythonOperator(
        task_id="inspect_silver",
        python_callable=inspect_silver,
        trigger_rule=TriggerRule.NONE_FAILED,
    )
    gold_refresh = PythonOperator(
        task_id="refresh_gold",
        python_callable=refresh_gold,
        trigger_rule=TriggerRule.NONE_FAILED,
    )
    training_branch = BranchPythonOperator(
        task_id="choose_retraining_cadence",
        python_callable=route_retraining,
        trigger_rule=TriggerRule.NONE_FAILED,
    )
    train_model = PythonOperator(
        task_id="train_real",
        python_callable=train_real_model,
    )
    skip_retraining = PythonOperator(
        task_id="skip_retraining",
        python_callable=skip_weekly_retraining,
    )
    prediction = PythonOperator(
        task_id="predict",
        python_callable=predict_with_valid_model,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )
    postgres_publication = PythonOperator(
        task_id="publish_gold_to_postgres",
        python_callable=publish_gold_to_postgres,
        trigger_rule=TriggerRule.NONE_FAILED,
    )
    freshness = PythonOperator(
        task_id="check_publication_freshness", python_callable=check_publication_freshness,
    )
    catalog = PythonOperator(
        task_id="register_delta_catalog", python_callable=register_delta_catalog,
    )

    historical_ingestion >> silver_quality >> silver_inspection >> gold_refresh
    gold_refresh >> training_branch >> [train_model, skip_retraining]
    [train_model, skip_retraining] >> prediction >> postgres_publication
    postgres_publication >> freshness >> catalog
