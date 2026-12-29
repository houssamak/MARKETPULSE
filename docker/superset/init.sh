#!/usr/bin/env sh
set -e
set -u

superset db upgrade
superset init

python - <<'PY'
import os

from superset.app import create_app

app = create_app()
with app.app_context():
    security = app.appbuilder.sm
    username = os.environ["SUPERSET_ADMIN_USERNAME"]
    if security.find_user(username=username) is None:
        role = security.find_role("Admin")
        if role is None:
            raise RuntimeError("Superset Admin role is not initialized")
        user = security.add_user(
            username=username,
            first_name="MarketPulse",
            last_name="Admin",
            email=os.environ["SUPERSET_ADMIN_EMAIL"],
            role=role,
            password=os.environ["SUPERSET_ADMIN_PASSWORD"],
        )
        if user is None:
            raise RuntimeError("Superset administrator creation failed")
PY

python - <<'PY'
from superset.app import create_app

app = create_app()
with app.app_context():
    namespace = {}
    with open("/opt/marketpulse/provision_marketpulse.py", "r", encoding="utf-8") as script:
        exec(compile(script.read(), "/opt/marketpulse/provision_marketpulse.py", "exec"), namespace)
    namespace["provision"]()
PY

python - <<'PY'
import sys
sys.path.insert(0, "/opt/marketpulse")
from superset.app import create_app

app = create_app()
with app.app_context():
    from provision_marketpulse_enriched import provision
    print(provision())
PY

python /opt/marketpulse/scripts/provision_realtime_dashboard.py

python - <<'PY'
from superset.app import create_app

app = create_app()
with app.app_context():
    namespace = {}
    with open("/opt/marketpulse/provision_marketpulse_demo.py", "r", encoding="utf-8") as script:
        exec(compile(script.read(), "/opt/marketpulse/provision_marketpulse_demo.py", "exec"), namespace)
    namespace["provision"]()
PY
