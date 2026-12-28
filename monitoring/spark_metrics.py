"""Opt-in Spark listener. Does not alter offsets or the streaming sink."""

import json
import time
from pathlib import Path

from monitoring.snapshots import write_snapshot


def progress_snapshot(progress: dict) -> dict:
    """Keep only operational fields; never retain raw events or credentials."""
    offsets = {}
    for source in progress.get("sources", []):
        end = source.get("endOffset", {})
        if isinstance(end, str):
            try:
                end = json.loads(end)
            except ValueError:
                continue
        if isinstance(end, dict):
            for topic, partitions in end.items():
                if isinstance(partitions, dict):
                    offsets[topic] = {str(k): int(v) for k, v in partitions.items()}
    return {
        "observed_at": time.time(), "batch_id": progress.get("batchId", -1),
        "input_rows": progress.get("numInputRows", 0),
        "input_rows_per_second": progress.get("inputRowsPerSecond", 0),
        "processed_rows_per_second": progress.get("processedRowsPerSecond", 0),
        "batch_duration_seconds": progress.get("durationMs", {}).get("triggerExecution", 0) / 1000,
        "end_offsets": offsets,
    }


def attach_listener(spark, destination: Path) -> None:
    """Install once per Spark session when MP_STREAM_METRICS_PATH is configured."""
    from pyspark.sql.streaming import StreamingQueryListener

    if getattr(spark, "_marketpulse_metrics_listener", None):
        return

    class Listener(StreamingQueryListener):
        def onQueryStarted(self, event):
            pass

        def onQueryProgress(self, event):
            write_snapshot(destination, progress_snapshot(json.loads(event.progress.json)))

        def onQueryTerminated(self, event):
            pass

        def onQueryIdle(self, event):
            pass

    listener = Listener()
    spark.streams.addListener(listener)
    spark._marketpulse_metrics_listener = listener
