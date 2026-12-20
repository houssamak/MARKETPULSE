import json
import os

from superset import db
from superset.models.core import Database
from superset.models.dashboard import Dashboard
from superset.models.slice import Slice
from superset.connectors.sqla.models import SqlaTable


DATABASE_NAME = "MarketPulse PostgreSQL"
DASHBOARD_TITLE = "MarketPulse - suivi du marche"


def get_or_create_database() -> Database:
    database = db.session.query(Database).filter_by(database_name=DATABASE_NAME).one_or_none()
    metadata_uri = os.environ["SQLALCHEMY_DATABASE_URI"]
    uri = metadata_uri.rsplit("/", 1)[0] + "/marketpulse"
    if database is None:
        database = Database(database_name=DATABASE_NAME)
        db.session.add(database)
    database.set_sqlalchemy_uri(uri)
    database.allow_dml = False
    db.session.flush()
    return database


def get_or_create_dataset(database: Database, table_name: str) -> SqlaTable:
    dataset = (
        db.session.query(SqlaTable)
        .filter_by(table_name=table_name, schema="marketpulse")
        .one_or_none()
    )
    if dataset is None:
        dataset = SqlaTable(table_name=table_name, schema="marketpulse", database=database)
        db.session.add(dataset)
        db.session.flush()
        dataset.fetch_metadata()
    return dataset


def get_or_create_chart(dataset: SqlaTable, name: str, columns: list[str]) -> Slice:
    chart = db.session.query(Slice).filter_by(slice_name=name).one_or_none()
    if chart is None:
        chart = Slice(
            slice_name=name,
            datasource_type="table",
            datasource_id=dataset.id,
            viz_type="table",
        )
        db.session.add(chart)
    chart.params = json.dumps(
        {
            "all_columns": columns,
            "include_search": True,
            "page_length": 25,
            "row_limit": 1000,
            "table_timestamp_format": "smart_date",
        }
    )
    db.session.flush()
    return chart


def provision() -> tuple[Database, Dashboard]:
    database = get_or_create_database()
    daily = get_or_create_dataset(database, "daily_summary")
    predictions = get_or_create_dataset(database, "volatility_predictions")

    daily_chart = get_or_create_chart(
        daily,
        "Cours, volumes et volatilite observes",
        [
            "symbol",
            "session",
            "close",
            "volume",
            "minutes",
            "volatility",
            "data_origin",
            "providers",
            "source_feeds",
            "acquisition_modes",
            "published_at",
        ],
    )
    prediction_chart = get_or_create_chart(
        predictions,
        "Volatilite prevue",
        [
            "symbol",
            "observation_date",
            "target_date",
            "prediction",
            "model_id",
            "provenance",
            "computed_at",
            "published_at",
        ],
    )

    dashboard = (
        db.session.query(Dashboard)
        .filter_by(dashboard_title=DASHBOARD_TITLE)
        .one_or_none()
    )
    if dashboard is None:
        dashboard = Dashboard(dashboard_title=DASHBOARD_TITLE, published=True)
        db.session.add(dashboard)
    dashboard.published = True
    dashboard.slices = [daily_chart, prediction_chart]

    chart_daily_id = f"CHART-{daily_chart.id}"
    chart_prediction_id = f"CHART-{prediction_chart.id}"
    dashboard.position_json = json.dumps(
        {
            "DASHBOARD_VERSION_KEY": "v2",
            "ROOT_ID": {
                "type": "ROOT",
                "id": "ROOT_ID",
                "children": ["GRID_ID"],
            },
            "GRID_ID": {
                "type": "GRID",
                "id": "GRID_ID",
                "children": [chart_daily_id, chart_prediction_id],
                "parents": ["ROOT_ID"],
            },
            chart_daily_id: {
                "type": "CHART",
                "id": chart_daily_id,
                "children": [],
                "parents": ["ROOT_ID", "GRID_ID"],
                "meta": {
                    "width": 12,
                    "height": 50,
                    "chartId": daily_chart.id,
                },
            },
            chart_prediction_id: {
                "type": "CHART",
                "id": chart_prediction_id,
                "children": [],
                "parents": ["ROOT_ID", "GRID_ID"],
                "meta": {
                    "width": 12,
                    "height": 50,
                    "chartId": prediction_chart.id,
                },
            },
        }
    )
    db.session.commit()
    return database, dashboard
