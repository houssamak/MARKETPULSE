"""Verify real console-consumer records and their corresponding Delta Bronze rows."""

import argparse
import json
import os
import subprocess
from collections import Counter
from pathlib import Path


def console_records(output: str) -> list[dict]:
    """Validate key/envelope consistency without logging market payloads."""
    from contracts.envelope import MarketEventEnvelope

    rows = []
    for line in output.splitlines():
        partition, offset, key, raw = line.split("\t", 3)
        event = MarketEventEnvelope.model_validate_json(raw)
        if key.encode() != event.kafka_key:
            raise ValueError("Kafka key does not match the envelope symbol")
        rows.append({"partition": int(partition.removeprefix("Partition:")),
                     "offset": int(offset.removeprefix("Offset:")),
                     "event_id": str(event.event_id), "mode": event.acquisition_mode.value,
                     "payload": event.payload})
    return rows


def kafka_report(manifest: Path | None, topic: str) -> dict:
    """Read the current retained topic with Kafka's official console consumer."""
    prefix = ["docker", "exec", "marketpulse-kafka-1", "/opt/kafka/bin/"]

    def offsets(time: str) -> dict[int, int]:
        command = prefix[:-1] + [prefix[-1] + "kafka-get-offsets.sh", "--bootstrap-server",
                                "localhost:9092", "--topic", topic, "--time", time]
        output = subprocess.check_output(command, text=True, encoding="utf-8", timeout=30)
        return {int(parts[1]): int(parts[2]) for parts in (line.split(":") for line in output.splitlines())}

    earliest, latest = offsets("earliest"), offsets("latest")
    count = sum(value - earliest[partition] for partition, value in latest.items())
    if count == 0:
        raise RuntimeError("Kafka topic has no retained messages")
    command = prefix[:-1] + [prefix[-1] + "kafka-console-consumer.sh",
        "--bootstrap-server", "localhost:9092", "--topic", topic, "--from-beginning",
        "--max-messages", str(count), "--timeout-ms", "20000",
        "--property", "print.key=true", "--property", "print.partition=true",
        "--property", "print.offset=true"]
    result = subprocess.run(command, capture_output=True, text=True, encoding="utf-8", timeout=60)
    if result.returncode:
        raise RuntimeError(f"Console consumer failed (exit {result.returncode})")
    rows = console_records(result.stdout)
    if len(rows) != count:
        raise RuntimeError("Console record count differs from the retained offsets")
    matched = None
    if manifest:
        expected = set(json.loads(manifest.read_text(encoding="utf-8"))["expected_event_ids"])
        actual = {row["event_id"] for row in rows}
        if not expected.issubset(actual):
            raise RuntimeError(f"Missing expected events: {len(expected - actual)}")
        original = manifest.with_name("original-outbox.jsonl")
        if original.exists():
            payloads = {value["event_id"]: value["payload"] for value in (
                json.loads(line) for line in original.read_text(encoding="utf-8").splitlines())}
            if any(row["payload"] != payloads[row["event_id"]]
                   for row in rows if row["event_id"] in payloads):
                raise RuntimeError("Replay payload changed during transport")
        matched = len(expected)
    return {"topic": topic, "console_messages": len(rows), "expected_events_matched": matched,
            "partitions": latest, "modes": dict(Counter(row["mode"] for row in rows)),
            "unique_coordinates": len({(row["partition"], row["offset"]) for row in rows})}


def bronze_report(manifest: Path | None) -> dict:
    """Inspect canonical Bronze only; never modify table data or checkpoints."""
    from config.paths import LakehousePaths
    from config.spark import create_spark_session
    from pyspark.sql import functions as F

    spark = create_spark_session("MarketPulse streaming proof")
    try:
        path = LakehousePaths.from_env().bronze_stream
        frame = spark.read.format("delta").load(path.as_uri())
        total = frame.count()
        unique = frame.select("kafka_topic", "kafka_partition", "kafka_offset").distinct().count()
        if total != unique:
            raise RuntimeError("Duplicate Kafka coordinates in Bronze")
        matched = None
        if manifest:
            expected = set(json.loads(manifest.read_text(encoding="utf-8"))["expected_event_ids"])
            selected = frame.where(F.col("event_id").isin(list(expected))).select("event_id", "raw_payload").collect()
            actual = {row.event_id for row in selected}
            if actual != expected:
                raise RuntimeError(f"Missing Bronze events: {len(expected - actual)}")
            original = manifest.with_name("original-outbox.jsonl")
            if original.exists():
                payloads = {value["event_id"]: value["payload"] for value in (
                    json.loads(line) for line in original.read_text(encoding="utf-8").splitlines())}
                if any(json.loads(row.raw_payload) != payloads[row.event_id] for row in selected):
                    raise RuntimeError("Original payload changed in Bronze")
            matched = len(actual)
        return {"bronze_rows": total, "unique_coordinates": unique,
                "expected_events_matched": matched,
                "modes": {row.acquisition_mode: row['count']
                          for row in frame.groupBy("acquisition_mode").count().collect()},
                "delta_log_present": (path / "_delta_log").is_dir()}
    finally:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["kafka", "bronze"])
    parser.add_argument("--manifest", type=Path)
    arguments = parser.parse_args()
    report = (kafka_report(arguments.manifest, os.environ.get("MP_KAFKA_TOPIC", "marketpulse.bars.v1"))
              if arguments.mode == "kafka" else bronze_report(arguments.manifest))
    print(json.dumps(report, ensure_ascii=False))


if __name__ == "__main__":
    main()
