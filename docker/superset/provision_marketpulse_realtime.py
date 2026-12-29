"""Dedicated operational dashboard: all retained Replay/Live events, no batch changes."""

import json

from superset import db
from superset.connectors.sqla.models import SqlaTable
from superset.models.dashboard import Dashboard

from provision_marketpulse import get_or_create_database
from provision_marketpulse_enriched import chart, dashboard, metric


def provision() -> dict:
    """Use dynamic IDs, disable chart caching and preserve data outside market hours."""
    from flask import current_app
    from sqlalchemy import inspect

    database = get_or_create_database()
    with database.get_sqla_engine() as engine:
        if not inspect(engine).has_table("realtime_bars", schema="marketpulse"):
            return {"realtime_dashboard": "pending PostgreSQL migration 03-realtime.sql"}
    dataset = db.session.query(SqlaTable).filter_by(
        database_id=database.id, schema="marketpulse", table_name="realtime_bars"
    ).one_or_none()
    if dataset is None:
        dataset = SqlaTable(database=database, schema="marketpulse", table_name="realtime_bars")
        db.session.add(dataset)
        db.session.flush()
    dataset.fetch_metadata()
    dataset.main_dttm_col, dataset.cache_timeout = "received_at", -1
    labels = {"market_at": "Minute de marché (UTC)", "received_at": "Réception (UTC)",
              "published_at": "Publication (UTC)", "acquisition_mode": "Mode Replay / Live",
              "validation_status": "Validité de la bougie", "feed": "Flux", "provider": "Fournisseur",
              "kafka_topic": "Topic source", "kafka_partition": "Partition source", "kafka_offset": "Position source"}
    for column in dataset.columns:
        if column.column_name in labels:
            column.verbose_name = labels[column.column_name]
    charts = [
        chart(dataset, "Temps réel - événements reçus", "big_number_total", [metric("COUNT(*)", "Événements reçus")]),
        chart(dataset, "Temps réel - événements Replay", "big_number_total", [metric("COUNT(*) FILTER (WHERE acquisition_mode='replay')", "Replay")]),
        chart(dataset, "Temps réel - événements Live", "big_number_total", [metric("COUNT(*) FILTER (WHERE acquisition_mode='live')", "Live")]),
        chart(dataset, "Temps réel - minutes distinctes", "big_number_total", [metric("COUNT(DISTINCT (symbol, market_at, feed)) FILTER (WHERE validation_status='valid')", "Minutes distinctes")]),
        chart(dataset, "Temps réel - dernières données disponibles", "table", columns=[
            "symbol", "market_at", "open", "high", "low", "close", "volume", "provider", "feed",
            "acquisition_mode", "validation_status", "received_at", "published_at",
            "kafka_topic", "kafka_partition", "kafka_offset",
        ], limit=10000),
    ]
    for item in charts:
        item.cache_timeout = -1
        context = json.loads(item.query_context)
        context["force"] = True
        if item.viz_type == "table":
            context["queries"][0]["orderby"] = [["received_at", False], ["kafka_offset", False]]
        item.query_context = json.dumps(context)
    view = dashboard("MarketPulse - Temps réel et Replay", "marketpulse-realtime", charts, [dataset],
                     "Dernières observations conservées, même marché fermé. Replay et Live sont identifiés. "
                     "Le compteur affiche des événements ; une même minute peut être rejouée plusieurs fois.")
    metadata = json.loads(view.json_metadata)
    metadata.update(refresh_frequency=10, timed_refresh_immune_slices=[])
    view.json_metadata = json.dumps(metadata)
    sm = current_app.appbuilder.sm
    role = sm.find_role("MarketPulseReader")
    if role is not None:
        sm.add_permission_role(role, sm.add_permission_view_menu("datasource_access", dataset.get_perm()))
    db.session.commit()
    return {"dashboard": view.slug, "dataset_id": dataset.id, "refresh_seconds": 10,
            "url": "http://localhost:18088/superset/dashboard/marketpulse-realtime/"}
