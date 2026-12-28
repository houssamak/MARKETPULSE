"""Reproducible real-data dashboards and a restricted reader account (Superset 4.1)."""

import json
import os

from superset import db
from superset.connectors.sqla.models import SqlaTable
from superset.models.dashboard import Dashboard
from superset.models.slice import Slice

from provision_marketpulse import get_or_create_database


MARKET_SQL = """
SELECT d.*,
 close / NULLIF(lag(close) OVER (PARTITION BY symbol ORDER BY session), 0) - 1 AS return1,
 array_to_string(providers, ',') || '/' || array_to_string(source_feeds, ',') AS source,
 array_to_string(acquisition_modes, ',') AS mode
FROM marketpulse.daily_summary d
"""
RISK_SQL = """
SELECT d.*, CASE WHEN volatility >= 0.03 THEN 'seuil 3% dépassé'
 ELSE 'sous le seuil 3%' END AS risk_signal,
 array_to_string(providers, ',') || '/' || array_to_string(source_feeds, ',') AS source,
 array_to_string(acquisition_modes, ',') AS mode
FROM marketpulse.daily_summary d
"""
PREDICTION_SQL = """
SELECT p.*, d.volatility AS observed_volatility,
 p.prediction - d.volatility AS signed_error,
 abs(p.prediction - d.volatility) AS absolute_error,
 CASE WHEN d.volatility IS NULL THEN 'observation cible indisponible'
 ELSE 'comparaison disponible' END AS comparison_status,
 array_to_string(o.providers, ',') || '/' || array_to_string(o.source_feeds, ',') AS source,
 array_to_string(o.acquisition_modes, ',') AS mode
FROM marketpulse.volatility_predictions p
LEFT JOIN marketpulse.daily_summary d ON d.symbol=p.symbol AND d.session=p.target_date AND d.finished
LEFT JOIN marketpulse.daily_summary o ON o.symbol=p.symbol AND o.session=p.observation_date
"""


def virtual_dataset(database, name: str, sql: str, time_column: str):
    dataset = db.session.query(SqlaTable).filter_by(
        database_id=database.id, table_name=name, schema="marketpulse"
    ).one_or_none()
    if dataset is None:
        dataset = SqlaTable(database=database, table_name=name, schema="marketpulse")
        db.session.add(dataset)
    dataset.sql = sql.strip()
    db.session.flush()
    dataset.fetch_metadata()
    dataset.main_dttm_col = time_column
    labels = {"published_at": "Dernière publication (UTC)", "session": "Séance de marché",
              "observation_date": "Séance d'observation", "target_date": "Séance cible",
              "source": "Fournisseur / flux", "mode": "Mode d'acquisition",
              "observed_volatility": "Volatilité réalisée à la date cible",
              "absolute_error": "Erreur absolue", "comparison_status": "État de la comparaison"}
    for column in dataset.columns:
        if column.column_name in labels:
            column.verbose_name = labels[column.column_name]
    return dataset


def metric(expression: str, label: str) -> dict:
    return {"expressionType": "SQL", "sqlExpression": expression,
            "label": label, "hasCustomLabel": True, "optionName": label}


def chart(dataset, title: str, kind: str, metrics=None, columns=None,
          axis=None, limit: int = 1000):
    """Persist both visualization parameters and a runnable query context."""
    result = db.session.query(Slice).filter_by(slice_name=title).one_or_none()
    if result is None:
        result = Slice(slice_name=title)
        db.session.add(result)
    result.datasource_type, result.datasource_id, result.viz_type = "table", dataset.id, kind
    # REST list filters use the denormalized Slice permissions, not just datasource_id.
    result.perm = dataset.perm
    result.schema_perm = dataset.schema_perm
    filters = [{"clause": "WHERE", "subject": dataset.main_dttm_col,
                "operator": "TEMPORAL_RANGE", "comparator": "No filter", "expressionType": "SIMPLE"}]
    form = {"datasource": f"{dataset.id}__table", "viz_type": kind, "row_limit": limit,
            "adhoc_filters": filters, "time_range": "No filter",
            "granularity_sqla": dataset.main_dttm_col,
            "extra_form_data": {}, "color_scheme": "supersetColors"}
    query = {"filters": [{"col": dataset.main_dttm_col, "op": "TEMPORAL_RANGE", "val": "No filter"}],
             "extras": {"having": "", "where": ""}, "columns": [], "metrics": [],
             "orderby": [], "row_limit": limit, "order_desc": True,
             "time_range": "No filter", "granularity": dataset.main_dttm_col,
             "applied_time_extras": {}, "post_processing": []}
    if kind == "table":
        form.update(all_columns=columns, query_mode="raw", include_search=True, page_length=20,
                    table_timestamp_format="smart_date")
        query["columns"] = columns
    elif kind == "big_number_total":
        form.update(metric=metrics[0], header_font_size=0.4, subheader_font_size=0.15,
                    y_axis_format="SMART_NUMBER")
        query["metrics"] = metrics
    else:
        form.update(x_axis=axis, metrics=metrics, groupby=[], show_legend=True,
                    rich_tooltip=True, x_axis_sort_asc=True, order_desc=True,
                    time_grain_sqla="P1D", y_axis_format="SMART_NUMBER")
        query["columns"], query["metrics"] = [axis], metrics
        query["orderby"] = [[metrics[0], False]] if limit == 10 else [[axis, True]]
    db.session.flush()
    form["slice_id"] = result.id
    result.params = json.dumps(form)
    result.query_context = json.dumps({"datasource": {"id": dataset.id, "type": "table"},
                                      "queries": [query], "form_data": form,
                                      "result_format": "json", "result_type": "full"})
    return result


def dashboard(title: str, slug: str, charts: list, datasets: list, description: str):
    result = db.session.query(Dashboard).filter_by(slug=slug).one_or_none()
    if result is None:
        result = db.session.query(Dashboard).filter_by(dashboard_title=title).one_or_none()
    if result is None:
        result = Dashboard(dashboard_title=title)
        db.session.add(result)
    result.dashboard_title, result.slug, result.published = title, slug, True
    result.slices = charts
    ids = [s.id for s in charts]
    layout = {"DASHBOARD_VERSION_KEY": "v2",
              "ROOT_ID": {"id": "ROOT_ID", "type": "ROOT", "children": ["GRID_ID"]},
              "GRID_ID": {"id": "GRID_ID", "type": "GRID", "children": [], "parents": ["ROOT_ID"]}}
    # Proper ROW containers make the layout portable across fresh metadata databases.
    for index in range(0, len(charts), 2):
        row_id = f"ROW-{index}"
        layout["GRID_ID"]["children"].append(row_id)
        layout[row_id] = {"id": row_id, "type": "ROW", "children": [],
                          "parents": ["ROOT_ID", "GRID_ID"], "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        for item in charts[index:index + 2]:
            chart_id = f"CHART-{item.id}"
            layout[row_id]["children"].append(chart_id)
            layout[chart_id] = {"id": chart_id, "type": "CHART", "children": [],
                                "parents": ["ROOT_ID", "GRID_ID", row_id],
                                "meta": {"chartId": item.id, "width": 6, "height": 45}}
    result.position_json = json.dumps(layout)
    result.json_metadata = json.dumps({"native_filter_configuration": [
        {"id": "NATIVE_FILTER-marketpulse-time", "name": "Période", "filterType": "filter_time",
         "targets": [{}], "type": "NATIVE_FILTER", "controlValues": {},
         "defaultDataMask": {"extraFormData": {"time_range": "No filter"}, "filterState": {}},
         "cascadeParentIds": [], "scope": {"rootPath": ["ROOT_ID"], "excluded": []}, "chartsInScope": ids},
        {"id": "NATIVE_FILTER-marketpulse-symbol", "name": "Symbole", "filterType": "filter_select",
         "targets": [{"datasetId": d.id, "column": {"name": "symbol"}} for d in datasets],
         "type": "NATIVE_FILTER", "controlValues": {"multiSelect": True, "searchAllOptions": True},
         "defaultDataMask": {"extraFormData": {}, "filterState": {}},
         "cascadeParentIds": [], "scope": {"rootPath": ["ROOT_ID"], "excluded": []}, "chartsInScope": ids},
    ], "refresh_frequency": 60, "cross_filters_enabled": False,
        "marketpulse_description": description})
    return result


def provision_reader(datasets: list) -> None:
    """Dedicated role: no Chart/Dashboard/Dataset writes, SQL Lab or demo access."""
    from flask import current_app

    sm = current_app.appbuilder.sm
    role = sm.add_role("MarketPulseReader")
    allowed_views = {"Chart", "Dashboard", "Dataset", "Explore", "AdvancedDataType",
                     "AvailableDomains", "Api", "Datasource", "Superset", "MenuApi", "SecurityRestApi",
                     "DashboardFilterStateRestApi", "DashboardPermalinkRestApi",
                     "ExploreFormDataRestApi", "ExplorePermalinkRestApi", "Home", "Dashboards", "Charts"}
    read_actions = {"can_read", "can_get", "can_query", "can_query_form_data", "can_time_range",
                    "can_dashboard", "can_explore_json", "can_fetch_datasource_metadata", "can_slice",
                    "can_log", "can_explore", "can_external_metadata", "menu_access"}
    transient_views = {"DashboardFilterStateRestApi", "DashboardPermalinkRestApi",
                       "ExploreFormDataRestApi", "ExplorePermalinkRestApi"}
    role.permissions = [p for p in sm.find_role("Gamma").permissions
                        if p.view_menu.name in allowed_views and (
                            p.permission.name in read_actions or
                            (p.permission.name == "can_write" and p.view_menu.name in transient_views))]
    for dataset in datasets:
        permission = sm.add_permission_view_menu("datasource_access", dataset.get_perm())
        sm.add_permission_role(role, permission)
    username = os.environ.get("SUPERSET_READER_USERNAME", "marketpulse_reader")
    password = os.environ.get("SUPERSET_READER_PASSWORD")
    if not password:
        raise ValueError("SUPERSET_READER_PASSWORD must be configured locally")
    user = sm.find_user(username=username)
    if user is None:
        user = sm.add_user(username, "MarketPulse", "Reader",
                           os.environ.get("SUPERSET_READER_EMAIL", "reader@example.invalid"),
                           role=role, password=password)
        if user is None:
            raise RuntimeError("Reader creation failed")
    else:
        if any(r.name == "Admin" for r in user.roles):
            raise ValueError("Refusing to replace an administrator with the reader account")
        user.roles = [role]


def provision() -> dict:
    database = get_or_create_database()
    market = virtual_dataset(database, "market_view", MARKET_SQL, "session")
    risk = virtual_dataset(database, "risk_view", RISK_SQL, "session")
    predictions = virtual_dataset(database, "prediction_comparison", PREDICTION_SQL, "observation_date")
    daily_columns = ["symbol", "session", "close", "return1", "volume", "volatility",
                     "source", "mode", "data_origin", "published_at"]
    prediction_columns = ["symbol", "observation_date", "target_date", "prediction", "observed_volatility",
                          "absolute_error", "comparison_status", "source", "mode", "provenance", "published_at"]
    market_table = chart(market, "Marché - cours, variations et provenance", "table", columns=daily_columns)
    prediction_table = chart(predictions, "Prévisions - observé, erreur et provenance", "table", columns=prediction_columns)
    kpis = [
        chart(market, "KPI - Symboles suivis", "big_number_total", [metric("COUNT(DISTINCT symbol)", "Symboles")]),
        chart(market, "KPI - Sessions quotidiennes", "big_number_total", [metric("COUNT(*)", "Observations quotidiennes")]),
        chart(risk, "KPI - Volatilité moy. réalisée", "big_number_total", [metric("AVG(volatility)", "Volatilité moyenne réalisée")]),
        chart(predictions, "KPI - Volatilité moy. prévue", "big_number_total", [metric("AVG(prediction)", "Volatilité moyenne prévue")]),
    ]
    top = chart(predictions, "Top 10 - Volatilité prévue", "echarts_timeseries_bar",
                [metric("AVG(prediction)", "Volatilité prévue")], axis="symbol", limit=10)
    evolution = chart(risk, "Évolution de la volatilité réalisée", "echarts_timeseries_line",
                      [metric("AVG(volatility)", "Moyenne des volatilités par action")], axis="session", limit=10000)
    risk_table = chart(risk, "Risque - classement, seuil et provenance", "table",
                       columns=["symbol", "session", "volatility", "risk_signal", "source", "mode", "published_at"])
    closing = chart(market, "Marché - cours de clôture moyen", "echarts_timeseries_line",
                    [metric("AVG(close)", "Clôture moyenne des symboles filtrés")], axis="session", limit=10000)
    description = "Flux Alpaca/IEX. Les dates des séances et cibles sont historiques ; published_at est une date de publication, pas la fraîcheur du marché."
    dashboard("MarketPulse - Suivi du marché", "marketpulse-overview",
              kpis + [top, evolution, market_table, prediction_table], [market, risk, predictions], description)
    dashboard("MarketPulse - Marché", "marketpulse-market", [closing, market_table], [market], description)
    dashboard("MarketPulse - Risque", "marketpulse-risk", [evolution, risk_table], [risk],
              description + " Seuil pédagogique fixe : volatilité >= 0,03 ; aucune recommandation de transaction.")
    dashboard("MarketPulse - Prévisions", "marketpulse-predictions", [top, prediction_table], [predictions],
              description + " L'observation cible reste NULL tant que la séance correspondante n'a pas été publiée.")
    db.session.flush()
    real_tables = db.session.query(SqlaTable).filter_by(database_id=database.id, schema="marketpulse").all()
    provision_reader(real_tables)
    db.session.commit()
    return {"dashboards": 4, "enriched_charts": 8, "reader_role": "MarketPulseReader"}
