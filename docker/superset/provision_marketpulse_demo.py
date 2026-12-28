import json

from superset import db
from superset.connectors.sqla.models import SqlaTable
from superset.models.dashboard import Dashboard
from superset.models.slice import Slice


DATABASE_NAME = "MarketPulse PostgreSQL"
DAILY_TITLE = "Demonstration - cours et volatilite observes"
PREDICTION_TITLE = "Demonstration - volatilite prevue"
DASHBOARD_TITLE = "MarketPulse demo synthetique"


def dataset(table_name: str) -> SqlaTable:
    result = db.session.query(SqlaTable).filter_by(
        table_name=table_name,
        schema="marketpulse_demo",
    ).one_or_none()
    if result is None:
        from superset.models.core import Database

        database = db.session.query(Database).filter_by(database_name=DATABASE_NAME).one()
        result = SqlaTable(table_name=table_name, schema="marketpulse_demo", database=database)
        db.session.add(result)
        db.session.flush()
        result.fetch_metadata()
    return result


def chart(name: str, table: SqlaTable, columns: list[str]) -> Slice:
    result = db.session.query(Slice).filter_by(slice_name=name).one_or_none()
    if result is None:
        result = Slice(
            slice_name=name,
            datasource_type="table",
            datasource_id=table.id,
            viz_type="table",
        )
        db.session.add(result)
    result.params = json.dumps({
        "all_columns": columns,
        "include_search": True,
        "page_length": 25,
        "row_limit": 1000,
    })
    db.session.flush()
    return result


def provision() -> Dashboard | None:
    # Synthetic fixtures are optional; a clean real-data deployment has no demo schema.
    from sqlalchemy import inspect
    from superset.models.core import Database

    database = db.session.query(Database).filter_by(database_name=DATABASE_NAME).one()
    with database.get_sqla_engine() as engine:
        inspector = inspect(engine)
        if not all(inspector.has_table(name, schema="marketpulse_demo")
                   for name in ("daily_summary", "volatility_predictions")):
            return None
    daily = chart(
        DAILY_TITLE,
        dataset("daily_summary"),
        ["symbol", "session", "close", "volume", "minutes", "volatility", "finished", "data_origin", "published_at"],
    )
    predictions = chart(
        PREDICTION_TITLE,
        dataset("volatility_predictions"),
        ["symbol", "observation_date", "target_date", "prediction", "model_id", "computed_at", "provenance", "published_at"],
    )
    dashboard = db.session.query(Dashboard).filter_by(dashboard_title=DASHBOARD_TITLE).one_or_none()
    if dashboard is None:
        dashboard = Dashboard(dashboard_title=DASHBOARD_TITLE, published=True)
        db.session.add(dashboard)
    dashboard.published = True
    dashboard.slices = [daily, predictions]
    db.session.commit()
    return dashboard
