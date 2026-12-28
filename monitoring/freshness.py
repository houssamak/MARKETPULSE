"""Read-only publication freshness check, also usable outside Airflow."""

from datetime import datetime, timezone
from typing import Any


def assess_freshness(market_time: datetime | None, published_at: datetime | None,
                     now: datetime, threshold_seconds: float) -> dict[str, Any]:
    """Compare market time with publication and wall clock; missing is not fresh."""
    if threshold_seconds < 0:
        raise ValueError("Freshness threshold must be non-negative")
    def utc(value: datetime) -> datetime:
        return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)

    if market_time is None or published_at is None:
        return {"status": "missing", "stale": True, "market_at": None,
                "published_at": None, "age_seconds": None, "publication_gap_seconds": None}
    market_time, published_at, now = utc(market_time), utc(published_at), utc(now)
    age = max(0.0, (now - market_time).total_seconds())
    gap = max(0.0, (published_at - market_time).total_seconds())
    return {"status": "stale" if max(age, gap) > threshold_seconds else "fresh",
            "stale": max(age, gap) > threshold_seconds,
            "market_at": market_time.isoformat(), "published_at": published_at.isoformat(),
            "age_seconds": age, "publication_gap_seconds": gap}


def publication_times(connection) -> tuple[datetime | None, datetime | None]:
    """Read publication pairs from the latest market session, not independent maxima."""
    with connection.cursor() as cursor:
        cursor.execute("SELECT max(closes_at), max(published_at) FROM marketpulse.daily_summary "
                       "WHERE session = (SELECT max(session) FROM marketpulse.daily_summary)")
        return cursor.fetchone()
