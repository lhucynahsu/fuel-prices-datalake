"""EXPOSITION - create the Kibana data views and import the dashboard (idempotent).

Data views get fixed ids so the saved visualizations in kibana/dashboard.ndjson
can reference them; the import uses overwrite=true so re-running is harmless.
"""
from __future__ import annotations

import logging
import sys
import time
from pathlib import Path

import requests

from datalake import config

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
log = logging.getLogger("setup_kibana")

HEADERS = {"kbn-xsrf": "true"}
DASHBOARD_FILE = Path("/opt/airflow/kibana/dashboard.ndjson")
DATA_VIEWS = [
    # id, index pattern, time field, display name
    ("fuel-market-daily", "fuel-market-daily", "date", "Prix par département (historique)"),
    ("fuel-context-daily", "fuel-context-daily", "date", "Brent / EUR-USD / calendrier"),
    ("fuel-forecast", "fuel-forecast", "date", "Prévisions J+7"),
    ("fuel-forecast-latest", "fuel-forecast-latest", None, "Prévisions J+7 (dernière)"),
    ("fuel-model-metrics", "fuel-model-metrics", "date", "Métriques du modèle"),
    ("fuel-stations-latest", "fuel-stations-latest", None, "Stations (dernier relevé)"),
]


def wait_for_kibana(timeout_s: int = 300) -> None:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            r = requests.get(f"{config.KIBANA_HOST}/api/status", timeout=10)
            if r.ok and r.json().get("status", {}).get("overall", {}).get("level") == "available":
                return
        except requests.RequestException:
            pass
        log.info("Waiting for Kibana...")
        time.sleep(10)
    raise TimeoutError("Kibana is not available")


def main() -> int:
    wait_for_kibana()
    for view_id, pattern, time_field, name in DATA_VIEWS:
        body = {"data_view": {"id": view_id, "title": pattern, "name": name}, "override": True}
        if time_field:
            body["data_view"]["timeFieldName"] = time_field
        r = requests.post(f"{config.KIBANA_HOST}/api/data_views/data_view", json=body, headers=HEADERS, timeout=30)
        r.raise_for_status()
        log.info("Data view %s ready", view_id)

    if DASHBOARD_FILE.exists():
        with DASHBOARD_FILE.open("rb") as fh:
            r = requests.post(
                f"{config.KIBANA_HOST}/api/saved_objects/_import?overwrite=true",
                headers=HEADERS, files={"file": ("dashboard.ndjson", fh, "application/ndjson")}, timeout=60,
            )
        r.raise_for_status()
        result = r.json()
        if not result.get("success"):
            raise RuntimeError(f"Dashboard import failed: {result.get('errors')}")
        log.info("Imported %s saved objects", result.get("successCount"))
    log.info("Dashboard: %s/app/dashboards#/view/fuel-dashboard", config.KIBANA_HOST.replace("kibana", "localhost"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
