#!/usr/bin/env bash
set -e
set -u
set -o pipefail

airflow db migrate

if ! airflow users list --output json |
    python -c 'import json, os, sys; users = json.load(sys.stdin); sys.exit(0 if any(row.get("username") == os.environ["_AIRFLOW_WWW_USER_USERNAME"] for row in users) else 1)'; then
    airflow users create \
        --username "$_AIRFLOW_WWW_USER_USERNAME" \
        --firstname MarketPulse \
        --lastname Admin \
        --role Admin \
        --email "$_AIRFLOW_WWW_USER_EMAIL" \
        --password "$_AIRFLOW_WWW_USER_PASSWORD"
fi
