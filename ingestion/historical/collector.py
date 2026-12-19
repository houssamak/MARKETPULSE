"""Batch orchestration and restartable collection reporting."""

import logging
import time
from collections import Counter

from .batching import Batch, Plan
from .checkpoint import Checkpoints, now
from .client import HistoricalClient
from .retry import PacedSession, RequestFailure
from .storage import atomic_output, intact, output_file, save_json, write_events

LOG = logging.getLogger(__name__)


def collect_batch(batch: Batch, client: HistoricalClient, store: Checkpoints,
                  session: PacedSession) -> tuple[dict, bool]:
    """Commit the digest before renaming the data file and verify it afterwards."""
    record = store.read(batch)
    if store.recover(batch, record):
        return record, True

    record.pop("sha256", None)
    record.pop("bytes", None)
    record.update(status="RUNNING", started_at=now(), finished_at=None, rows=0, counts={},
                  attempts=record["attempts"] + 1, last_error=None, http_calls=0, retries=0,
                  http_status=None)
    store.save(batch, record)
    calls, retries = session.calls, session.retries
    target = output_file(store.output, batch)
    try:
        bars = client.fetch(batch)
        with atomic_output(target) as stream:
            record.update(write_events(stream, batch, bars))
            record.update(http_calls=session.calls - calls, retries=session.retries - retries)
            store.save(batch, record)
        if not intact(target, record):
            raise OSError("Échec de vérification JSONL")
    except (RequestFailure, ValueError, OSError, TypeError) as exc:
        error = str(exc) if isinstance(exc, RequestFailure) else type(exc).__name__
        record.update(status="FAILED", last_error=error, finished_at=now(),
                      http_status=exc.status if isinstance(exc, RequestFailure) else None,
                      http_calls=session.calls - calls, retries=session.retries - retries)
        store.save(batch, record)
        LOG.error("Lot %s, %s", batch.batch_id, error)
        return record, False

    record.update(status="COMPLETED", finished_at=now())
    store.save(batch, record)
    return record, False


def collect(plan: Plan, client: HistoricalClient, store: Checkpoints,
            session: PacedSession) -> dict:
    """Process one SDK batch at a time under the CLI's exclusive writer lock."""
    started = time.monotonic()
    summary = plan.summary()
    ids = [batch.batch_id for batch in plan.batches()]
    save_json(store.root / "latest.json", {**summary, "batch_ids": ids})
    LOG.info("%d symboles du %s au %s exclu, %d lots", len(plan.symbols), plan.start, plan.end, len(ids))
    counts = Counter(dict.fromkeys(plan.symbols, 0))
    completed = skipped = downloaded = empty = 0
    failures = {}
    for index, batch in enumerate(plan.batches(), 1):
        record, reused = collect_batch(batch, client, store, session)
        if record["status"] == "FAILED":
            failures[batch.batch_id] = record["last_error"]
            if record["http_status"] in {401, 403}:
                LOG.error("Accès Alpaca refusé, vérifier les identifiants et les permissions IEX")
                break
            continue
        completed += 1
        counts.update(record["counts"])
        if reused:
            skipped += 1
        else:
            downloaded += record["rows"]
        if not record["rows"]:
            empty += 1
        missing = [symbol for symbol, count in record["counts"].items() if count == 0]
        if missing:
            LOG.warning("Lot %d, symboles sans observation : %s", index, ", ".join(missing))
        LOG.info("Lot %d/%d, %d lignes, reprise=%s", index, len(ids), record["rows"], reused)

    report = {
        **summary, "completed": completed, "failed": len(failures), "errors": failures,
        "pending": len(ids) - completed - len(failures), "skipped": skipped, "empty": empty,
        "counts": dict(counts), "rows": counts.total(), "downloaded": downloaded,
        "http_calls": session.calls, "retries": session.retries, "rate_limit": session.rate_limit,
        "duration_seconds": round(time.monotonic() - started, 3), "finished_at": now(),
    }
    save_json(store.root / "report.json", report)
    return report
