"""Read-only Prometheus exporter for Airflow, publication and operational hooks."""

import json
import logging
import math
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from monitoring.freshness import publication_times
from monitoring.snapshots import read_snapshot

LOGGER = logging.getLogger(__name__)


def sample(name: str, value: float, **labels: str) -> str:
    """Serialize a finite Prometheus gauge and escape untrusted label values."""
    value = float(value)
    if not math.isfinite(value):
        raise ValueError("Metric must be finite")
    def quote(value: str) -> str:
        value = str(value).replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')
        return '"' + value + '"'

    suffix = "{" + ",".join(f"{key}={quote(val)}" for key, val in labels.items()) + "}" if labels else ""
    return f"{name}{suffix} {value}\n"


def connect(database: str):
    import psycopg2

    prefix = "MP_AIRFLOW_DB" if database == "airflow" else "MP_POSTGRES"
    connection = psycopg2.connect(
        host=os.environ.get(prefix + "_HOST", "postgres"),
        port=int(os.environ.get(prefix + "_PORT", "5432")),
        dbname=os.environ.get(prefix + "_NAME", database),
        user=os.environ[prefix + "_USER"], password=os.environ[prefix + "_PASSWORD"],
        connect_timeout=3, options="-c statement_timeout=5000",
    )
    connection.set_session(readonly=True, autocommit=True)
    return connection


def airflow_metrics() -> str:
    connection = connect("airflow")
    try:
        result = ""
        with connection.cursor() as cursor:
            for table, metric in [("dag_run", "marketpulse_airflow_runs"),
                                  ("task_instance", "marketpulse_airflow_tasks")]:
                cursor.execute(f"SELECT state, count(*) FROM {table} WHERE dag_id=%s GROUP BY state",
                               ("marketpulse_daily_pipeline",))
                for state, count in cursor.fetchall():
                    result += sample(metric, count, state=state or "none")
            cursor.execute("SELECT task_id, avg(duration) FROM task_instance WHERE dag_id=%s "
                           "AND end_date > now() - interval '7 days' GROUP BY task_id",
                           ("marketpulse_daily_pipeline",))
            for task, duration in cursor.fetchall():
                if duration is not None:
                    result += sample("marketpulse_airflow_task_duration_seconds", duration, task=task)
        return result
    finally:
        connection.close()


def publication_metrics() -> str:
    connection = connect("marketpulse")
    try:
        market, published = publication_times(connection)
        result = ""
        if market is not None:
            result += sample("marketpulse_market_timestamp_seconds", market.timestamp())
            result += sample("marketpulse_data_age_seconds", max(0, time.time() - market.timestamp()))
            result += sample("marketpulse_publication_gap_seconds", max(0, (published - market).total_seconds()))
        with connection.cursor() as cursor:
            for table in ["daily_summary", "volatility_predictions"]:
                cursor.execute(f"SELECT count(*) FROM marketpulse.{table}")
                result += sample("marketpulse_published_rows", cursor.fetchone()[0], table=table)
        return result
    finally:
        connection.close()


def snapshot_metrics() -> str:
    root = Path(os.environ.get("MP_METRICS_ROOT", "/mnt/marketpulse/monitoring"))
    result = ""
    quality = read_snapshot(root / "quality.json")
    result += sample("marketpulse_source_up", bool(quality), source="quality")
    if quality:
        result += sample("marketpulse_quality_observed_timestamp_seconds", quality["observed_at"])
        result += sample("marketpulse_quality_rejected_records", quality["rejected"], scope=quality["scope"])
        for reason, count in quality.get("errors", {}).items():
            result += sample("marketpulse_quality_rejections_by_reason", count, reason=reason)
    stream = read_snapshot(root / "stream.json")
    result += sample("marketpulse_source_up", bool(stream), source="spark_stream")
    if stream:
        result += sample("marketpulse_stream_observed_timestamp_seconds", stream["observed_at"])
        for key in ["input_rows_per_second", "processed_rows_per_second", "batch_duration_seconds", "input_rows"]:
            result += sample("marketpulse_stream_" + key, stream[key])
    return result


def kafka_metrics() -> str:
    """Compare Kafka high watermarks with Spark's checkpointed source end offsets."""
    brokers = os.environ.get("MP_METRICS_KAFKA_BROKERS", "")
    if not brokers:
        return sample("marketpulse_source_up", 0, source="kafka")
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer({"bootstrap.servers": brokers, "group.id": "marketpulse-metrics-readonly",
                         "enable.auto.commit": False, "enable.auto.offset.store": False,
                         "allow.auto.create.topics": False,
                         "log_level": 0, "error_cb": lambda error: None})
    try:
        topic = os.environ.get("MP_KAFKA_TOPIC", "marketpulse.bars.v1")
        metadata = consumer.list_topics(timeout=3)
        info = metadata.topics.get(topic)
        if info is None or info.error:
            raise RuntimeError("Kafka metadata unavailable")
        stream = read_snapshot(Path(os.environ.get("MP_METRICS_ROOT", "/mnt/marketpulse/monitoring")) / "stream.json")
        offsets = stream.get("end_offsets", {}).get(topic, {})
        result = ""
        for partition in info.partitions:
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=2)
            result += sample("marketpulse_kafka_high_watermark", high, topic=topic, partition=str(partition))
            if str(partition) in offsets:
                result += sample("marketpulse_kafka_spark_lag", max(0, high - offsets[str(partition)]),
                                 topic=topic, partition=str(partition))
        return result + sample("marketpulse_source_up", 1, source="kafka")
    finally:
        consumer.close()


def collect() -> str:
    result = ""
    for source, callback in [("airflow", airflow_metrics), ("publication", publication_metrics),
                             ("snapshots", snapshot_metrics), ("kafka_poll", kafka_metrics)]:
        try:
            result += callback()
            result += sample("marketpulse_exporter_collection_success", 1, source=source)
        except Exception as error:
            LOGGER.warning("Collection unavailable: %s (%s)", source, type(error).__name__)
            result += sample("marketpulse_exporter_collection_success", 0, source=source)
    return result


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    state = {"metrics": "", "updated": 0.0}

    def refresh():
        while True:
            state.update(metrics=collect(), updated=time.time())
            time.sleep(15)

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path not in ["/metrics", "/health"]:
                self.send_error(404)
                return
            ready = state["updated"] > 0 and time.time() - state["updated"] < 120
            self.send_response(200 if ready else 503)
            self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
            self.end_headers()
            self.wfile.write((state["metrics"] if self.path == "/metrics" else "ok\n").encode())

        def log_message(self, *args):
            pass

    threading.Thread(target=refresh, daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", 9108), Handler).serve_forever()


if __name__ == "__main__":
    main()
