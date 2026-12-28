"""Atomic operational snapshots shared by Spark and the exporter."""

import json
import os
import tempfile
from pathlib import Path
from typing import Any


def write_snapshot(path: Path, value: dict[str, Any]) -> None:
    """Publish a complete JSON document, including with concurrent readers."""
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary = tempfile.mkstemp(dir=path.parent, suffix=".tmp")
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
            json.dump(value, stream, allow_nan=False)
        # Spark runs as root in the local image; the exporter runs as airflow.
        # Snapshots contain metrics only and must be readable by both processes.
        os.chmod(temporary, 0o644)
        os.replace(temporary, path)
    finally:
        Path(temporary).unlink(missing_ok=True)


def read_snapshot(path: Path) -> dict[str, Any]:
    """Return no observation when no complete snapshot is available."""
    try:
        result = json.loads(path.read_text(encoding="utf-8"))
        return result if isinstance(result, dict) else {}
    except (OSError, ValueError):
        return {}
