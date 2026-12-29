"""Check PostgreSQL counts, actual chart queries, retention and reader HTML access."""

import argparse
import json
import logging
import os
from html.parser import HTMLParser


def main() -> None:
    logging.disable(logging.CRITICAL)
    from superset.app import create_app

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--expected-rows", type=int, required=True)
    expected = parser.parse_args().expected_rows
    app = create_app()
    with app.app_context():
        from superset import db
        from superset.models.dashboard import Dashboard
        from superset.models.core import Database
        from sqlalchemy import text

        dashboard = db.session.query(Dashboard).filter_by(slug="marketpulse-realtime").one()
        metadata = json.loads(dashboard.json_metadata)
        assert metadata["refresh_frequency"] == 10
        charts = [(chart.slice_name, chart.viz_type, json.loads(chart.query_context)) for chart in dashboard.slices]
        database = db.session.query(Database).filter_by(database_name="MarketPulse PostgreSQL").one()
        with database.get_sqla_engine() as engine:
            with engine.connect() as conn:
                count = conn.execute(text("SELECT count(*) FROM marketpulse.realtime_bars")).scalar()
                modes = dict(conn.execute(text("SELECT acquisition_mode,count(*) FROM marketpulse.realtime_bars GROUP BY 1")).fetchall())
                batch = {table: conn.execute(text("SELECT count(*) FROM marketpulse." + table)).scalar()
                         for table in ["daily_summary", "volatility_predictions"]}
        assert count == expected, f"PostgreSQL count: {count}, expected {expected}"
    client = app.test_client()
    credentials = {"username": os.environ["SUPERSET_READER_USERNAME"], "password": os.environ["SUPERSET_READER_PASSWORD"]}
    result = client.post("/api/v1/security/login", json={**credentials, "provider": "db"})
    assert result.status_code == 200
    headers = {"Authorization": "Bearer " + result.json["access_token"]}
    headers["X-CSRFToken"] = client.get("/api/v1/security/csrf_token/", headers=headers).json["result"]
    table_count, kpi_count = None, None
    for name, kind, context in charts:
        assert context["form_data"]["time_range"] == "No filter"
        response = client.post("/api/v1/chart/data", headers=headers, json=context)
        assert response.status_code == 200, f"Realtime chart {name}: {response.status_code} {response.json}"
        result = response.json["result"][0]
        assert not result.get("error")
        if kind == "table":
            table_count = len(result["data"])
        if context["queries"][0]["metrics"][0:1] and context["queries"][0]["metrics"][0].get("sqlExpression") == "COUNT(*)":
            kpi_count = next(iter(result["data"][0].values()))
    assert table_count == expected and kpi_count == expected, f"Table/KPI: {table_count}/{kpi_count}"

    class TokenParser(HTMLParser):
        token = None
        def handle_starttag(self, tag, attributes):
            attrs = dict(attributes)
            if tag == "input" and attrs.get("name") == "csrf_token":
                self.token = attrs.get("value")

    login = client.get("/login/")
    tokens = TokenParser()
    tokens.feed(login.get_data(as_text=True))
    login = client.post("/login/", data={**credentials, "csrf_token": tokens.token}, follow_redirects=False)
    assert login.status_code in [302, 303]
    page = client.get("/superset/dashboard/marketpulse-realtime/")
    assert page.status_code == 200, f"Reader dashboard HTML: {page.status_code}"
    print(json.dumps({"postgres_rows": count, "table_rows": table_count, "kpi_events": kpi_count,
                      "modes": modes, "batch_tables": batch, "auto_refresh_seconds": 10,
                      "reader_html_http": page.status_code,
                      "url": "http://localhost:18088/superset/dashboard/marketpulse-realtime/"}))


if __name__ == "__main__":
    main()
