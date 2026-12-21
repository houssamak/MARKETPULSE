"""Rollback-only integration test for PostgreSQL Gold snapshot publication."""

import os
from datetime import date, datetime, timezone
from uuid import uuid4

import pytest

from dags.postgres_publisher import sync_snapshots


@pytest.mark.skipif(
    not all(os.environ.get(name) for name in (
        "MP_POSTGRES_HOST", "MP_POSTGRES_USER", "MP_POSTGRES_PASSWORD",
    )),
    reason="PostgreSQL integration credentials are not configured",
)
def test_snapshot_sync_is_idempotent_and_transactional():
    import psycopg2

    symbol = "MPTEST" + uuid4().hex[:8].upper()
    daily = [(
        symbol, date(2026, 1, 5), date(2026, 1, 6),
        datetime(2026, 1, 5, 21, tzinfo=timezone.utc),
        100.0, 101.0, 99.0, 100.5, 123, 1, 0.01, True,
        ["alpaca"], ["iex"], ["historical"], "real",
    )]
    predictions = [(
        symbol, date(2026, 1, 5), date(2026, 1, 6),
        "rollback-only-smoke", 0.02,
        datetime(2026, 1, 5, 21, tzinfo=timezone.utc), "real",
    )]
    connection = psycopg2.connect(
        host=os.environ["MP_POSTGRES_HOST"],
        port=int(os.environ.get("MP_POSTGRES_PORT", "5432")),
        dbname=os.environ["MP_POSTGRES_DB"],
        user=os.environ["MP_POSTGRES_USER"],
        password=os.environ["MP_POSTGRES_PASSWORD"],
        connect_timeout=10,
    )
    try:
        first = sync_snapshots(connection, daily, predictions)
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT count(*), sum(volume) FROM marketpulse.daily_summary "
                "WHERE symbol = %s",
                (symbol,),
            )
            assert cursor.fetchone() == (1, 123)
            cursor.execute(
                "SELECT count(*) FROM marketpulse.volatility_predictions WHERE symbol = %s",
                (symbol,),
            )
            assert cursor.fetchone()[0] == 1
            cursor.execute("DROP TABLE stage_daily_summary, stage_volatility_predictions")

        second = sync_snapshots(connection, daily, predictions)
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT count(*), sum(volume) FROM marketpulse.daily_summary "
                "WHERE symbol = %s",
                (symbol,),
            )
            assert cursor.fetchone() == (1, 123)
            cursor.execute(
                "SELECT count(*) FROM marketpulse.volatility_predictions WHERE symbol = %s",
                (symbol,),
            )
            assert cursor.fetchone()[0] == 1
        assert first == second == {"daily_rows": 1, "prediction_rows": 1}
    finally:
        connection.rollback()
        connection.close()


@pytest.mark.skipif(
    not all(os.environ.get(name) for name in (
        "MP_POSTGRES_HOST", "MP_SUPERSET_TEST_USER", "MP_SUPERSET_TEST_PASSWORD",
    )),
    reason="Superset integration credentials are not configured",
)
def test_superset_role_is_read_only_for_gold_tables():
    import psycopg2

    connection = psycopg2.connect(
        host=os.environ["MP_POSTGRES_HOST"],
        port=int(os.environ.get("MP_POSTGRES_PORT", "5432")),
        dbname=os.environ["MP_POSTGRES_DB"],
        user=os.environ["MP_SUPERSET_TEST_USER"],
        password=os.environ["MP_SUPERSET_TEST_PASSWORD"],
        connect_timeout=10,
    )
    try:
        with connection.cursor() as cursor:
            cursor.execute("SELECT 1 FROM marketpulse.daily_summary LIMIT 0")
            cursor.execute("SAVEPOINT check_read_only")
            with pytest.raises(psycopg2.errors.InsufficientPrivilege):
                cursor.execute("DELETE FROM marketpulse.daily_summary")
            cursor.execute("ROLLBACK TO SAVEPOINT check_read_only")
    finally:
        connection.rollback()
        connection.close()
