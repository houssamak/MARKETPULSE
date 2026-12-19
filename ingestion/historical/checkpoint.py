"""Small atomic JSON manifests, one per plan and one per reusable batch."""

import json
from collections import Counter
from datetime import UTC, date, datetime
from pathlib import Path

from .batching import Batch, Plan, fingerprint, relative_period
from .storage import intact, output_file, save_json


def now() -> str:
    return datetime.now(UTC).isoformat()


def resolve_plan(root: Path, symbols: tuple[str, ...], start: date | None,
                 end: date | None, years: int | None, size: int, days: int,
                 resume: bool, dry_run: bool) -> Plan:
    """Freeze relative dates on first execution and reuse them across calendar days."""
    if years is not None:
        if start or end:
            raise ValueError("Choisir --years ou les deux dates absolues")
        key = fingerprint([symbols, years, size, days])
        anchor = root / "periods" / f"{key}.json"
        if anchor.exists():
            saved = json.loads(anchor.read_text(encoding="utf-8"))
            start, end = date.fromisoformat(saved["start"]), date.fromisoformat(saved["end"])
        elif resume:
            raise ValueError("Aucune période enregistrée pour cette reprise")
        else:
            start, end = relative_period(years, datetime.now(UTC).date())
            plan = Plan(symbols, start, end, size, days)
            if not dry_run:
                save_json(anchor, {**plan.summary(), "years": years})
    if not start or not end:
        raise ValueError("Fournir --start et --end ou --years")
    return Plan(symbols, start, end, size, days)


class Checkpoints:
    """Persist a recoverable state transition for each deterministic file."""

    def __init__(self, root: Path, output: Path) -> None:
        self.root = root
        self.output = output

    def path(self, batch: Batch) -> Path:
        return self.root / "batches" / f"{batch.batch_id}.json"

    def read(self, batch: Batch) -> dict:
        path = self.path(batch)
        if path.exists():
            record = json.loads(path.read_text(encoding="utf-8"))
            if record["batch_id"] != batch.batch_id:
                raise ValueError("Identifiant de checkpoint incohérent")
            return record
        return {**batch.metadata, "batch_id": batch.batch_id, "status": "PENDING",
                "path": str(output_file(self.output, batch).relative_to(self.output)),
                "attempts": 0, "rows": 0, "last_error": None,
                "started_at": None, "finished_at": None}

    def save(self, batch: Batch, record: dict) -> None:
        save_json(self.path(batch), record)

    def recover(self, batch: Batch, record: dict) -> bool:
        """A prepared checksum permits recovery after rename but before COMPLETED."""
        if record["status"] not in ("RUNNING", "COMPLETED") or "sha256" not in record:
            return False
        if not intact(output_file(self.output, batch), record):
            return False
        if record["status"] == "RUNNING":
            record.update(status="COMPLETED", finished_at=now())
            self.save(batch, record)
        return True

    def status(self) -> dict:
        """Summarize the last registered plan, including work not yet attempted."""
        manifest = self.root / "latest.json"
        if not manifest.exists():
            return {"batches": 0, "states": {}, "rows": 0}
        plan = json.loads(manifest.read_text(encoding="utf-8"))
        states = Counter()
        rows = 0
        for key in plan.pop("batch_ids"):
            path = self.root / "batches" / f"{key}.json"
            record = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}
            state = record.get("status", "PENDING")
            states[state] += 1
            if state == "COMPLETED":
                rows += record["rows"]
        return {**plan, "states": dict(states), "rows": rows}
