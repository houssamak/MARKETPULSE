"""Validate provisioned views and reader permissions against the running metadata DB."""

import json
import os


def main() -> None:
    import logging
    logging.disable(logging.CRITICAL)
    from superset.app import create_app

    app = create_app()
    with app.app_context():
        from superset import db
        from superset.models.dashboard import Dashboard
        from superset.models.slice import Slice
        from superset.connectors.sqla.models import SqlaTable

        overview = db.session.query(Dashboard).filter_by(slug="marketpulse-overview").one()
        dashboards = db.session.query(Dashboard).filter(Dashboard.slug.in_([
            "marketpulse-overview", "marketpulse-market", "marketpulse-risk", "marketpulse-predictions"
        ])).all()
        assert len(dashboards) == 4 and len(overview.slices) == 8
        overview_id, overview_title = overview.id, overview.dashboard_title
        dashboard_ids = [dashboard.id for dashboard in dashboards]
        charts = {chart.id: json.loads(chart.query_context) for d in dashboards for chart in d.slices}
        filter_context = json.loads(overview.slices[0].query_context)
        demo = db.session.query(SqlaTable).filter_by(schema="marketpulse_demo").first()
        demo_id = demo.id if demo else None

    # Give each request its own application context: do not retain g.user from login.
    client = app.test_client()
    login = client.post("/api/v1/security/login", json={
        "username": os.environ["SUPERSET_READER_USERNAME"],
        "password": os.environ["SUPERSET_READER_PASSWORD"], "provider": "db", "refresh": True,
    })
    assert login.status_code == 200, f"Reader login: {login.status_code}"
    token = login.json["access_token"]
    headers = {"Authorization": "Bearer " + token}
    csrf = client.get("/api/v1/security/csrf_token/", headers=headers)
    assert csrf.status_code == 200, f"Reader CSRF token: {csrf.status_code}"
    headers["X-CSRFToken"] = csrf.json["result"]
    for dashboard_id in dashboard_ids:
        response = client.get(f"/api/v1/dashboard/{dashboard_id}", headers=headers)
        assert response.status_code == 200, f"Dashboard {dashboard_id} access: {response.status_code} {response.json}"
    write = client.put(f"/api/v1/dashboard/{overview_id}", headers=headers,
                       json={"dashboard_title": overview_title})
    assert write.status_code == 403, f"Dashboard write must be denied: {write.status_code}"
    chart_write = client.put(f"/api/v1/chart/{next(iter(charts))}", headers=headers, json={})
    assert chart_write.status_code == 403, f"Chart write must be denied: {chart_write.status_code}"
    dataset_id = next(iter(charts.values()))["datasource"]["id"]
    dataset_write = client.put(f"/api/v1/dataset/{dataset_id}", headers=headers, json={})
    assert dataset_write.status_code == 403, f"Dataset write must be denied: {dataset_write.status_code}"
    if demo_id:
        denied = client.get(f"/api/v1/dataset/{demo_id}", headers=headers)
        assert denied.status_code in [403, 404], f"Demo dataset access must be denied: {denied.status_code}"
    checked = []
    for chart_id, context in charts.items():
        response = client.post("/api/v1/chart/data", headers=headers, json=context)
        assert response.status_code == 200, f"Chart {chart_id}: {response.status_code} {response.json}"
        assert all(not result.get("error") for result in response.json.get("result", [])), f"Chart error: {chart_id}"
        checked.append(chart_id)
    filtered_tables = 0
    for original in charts.values():
        if original["form_data"]["viz_type"] != "table":
            continue
        filtered = json.loads(json.dumps(original))
        query = filtered["queries"][0]
        query["filters"].append({"col": "symbol", "op": "IN", "val": ["AAPL"]})
        query["time_range"] = "2026-12-01 : 2026-12-19"
        for item in query["filters"]:
            if item["op"] == "TEMPORAL_RANGE":
                item["val"] = query["time_range"]
        response = client.post("/api/v1/chart/data", headers=headers, json=filtered)
        assert response.status_code == 200
        rows = response.json["result"][0]["data"]
        date_column = "session" if "session" in query["columns"] else "observation_date"
        for row in rows:
            assert row["symbol"] == "AAPL"
            value = row[date_column]
            # Superset serializes dates as epoch milliseconds or ISO strings.
            from datetime import datetime, timezone
            stamp = (datetime.fromtimestamp(value / 1000, timezone.utc).date().isoformat()
                     if isinstance(value, (int, float)) else str(value)[:10])
            assert "2026-12-01" <= stamp < "2026-12-19"
        filtered_tables += 1
    # Native filter payload: compatible symbol and time filtering on each dataset.
    context = filter_context
    context["queries"][0]["filters"].append({"col": "symbol", "op": "IN", "val": ["AAPL"]})
    context["queries"][0]["time_range"] = "2026-12-01 : 2026-12-19"
    response = client.post("/api/v1/chart/data", headers=headers, json=context)
    assert response.status_code == 200, "Native filter equivalent query failed"
    print(json.dumps({"dashboards": 4, "charts_queried": len(checked), "reader_login": "passed",
                      "dashboard_write": "denied", "demo_dataset": "denied" if demo_id else "absent",
                      "chart_dataset_write": "denied",
                      "filtered_tables": filtered_tables,
                      "symbol_time_filter_query": "passed"}))


if __name__ == "__main__":
    main()
