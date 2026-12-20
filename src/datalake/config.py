"""Central configuration and data lake naming convention.

Every path in the lake follows:  <layer>/<group>/<dataEntity>/<dateVersion>/<file>
inside the bucket `datalake` (the bucket plays the role of the `data/` root folder).

    raw/roulez_eco/fuel_prices_daily/2026-11-30/PrixCarburants_quotidien_20261130.zip
    formatted/roulez_eco/fuel_prices/2026-11-30/part-*.parquet
    usage/fuel_market/station_price/2026-11-30/part-*.parquet
"""
from __future__ import annotations

import argparse
import os
from dataclasses import dataclass
from datetime import date, datetime, timedelta

# --- Storage -----------------------------------------------------------------
BUCKET = os.getenv("DATALAKE_BUCKET", "datalake")
S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://localhost:9000")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "datalake")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", "datalake-secret")

# --- Exposition --------------------------------------------------------------
ES_HOST = os.getenv("ES_HOST", "http://localhost:9200")
KIBANA_HOST = os.getenv("KIBANA_HOST", "http://localhost:5601")

# --- Sources (all free, no API key) -----------------------------------------
# 1. Daily snapshot of every French fuel station price (Licence Ouverte Etalab)
FUEL_DAILY_URL = "https://donnees.roulez-eco.fr/opendata/jour/{yyyymmdd}"
# 2. Brent crude oil spot price, USD/barrel (FRED, source EIA, public domain)
BRENT_URL = "https://fred.stlouisfed.org/graph/fredgraph.csv"
BRENT_SERIES = "DCOILBRENTEU"
# 3. EUR/USD reference rate (European Central Bank data API)
ECB_EURUSD_URL = "https://data-api.ecb.europa.eu/service/data/EXR/D.USD.EUR.SP00.A"
# 4. Calendars: public holidays + school holidays (Etalab / Education nationale)
HOLIDAYS_URL = "https://calendrier.api.gouv.fr/jours-feries/metropole/{year}.json"
SCHOOL_HOLIDAYS_URL = (
    "https://data.education.gouv.fr/api/explore/v2.1/catalog/datasets/fr-en-calendrier-scolaire/exports/json"
)
HTTP_USER_AGENT = "fuel-datalake-student-project/1.0"

# How many days of macro history each daily run downloads (for lag features).
MACRO_LOOKBACK_DAYS = 60
LOCAL_TZ = "Europe/Paris"
LITRES_PER_BARREL = 158.987


def lake_key(layer: str, group: str, entity: str, date_version: str, filename: str | None = None) -> str:
    """Object key inside the bucket, following the naming convention."""
    parts = [layer, group, entity, date_version]
    if filename:
        parts.append(filename)
    return "/".join(parts)


def s3a(layer: str, group: str, entity: str, date_version: str = "*", filename: str | None = None) -> str:
    """Same path as `lake_key`, as a Spark-readable s3a:// URI."""
    return f"s3a://{BUCKET}/" + lake_key(layer, group, entity, date_version, filename)


@dataclass(frozen=True)
class RunContext:
    """The day a DAG run is responsible for (Airflow logical date `ds`)."""

    day: date

    @property
    def run_date(self) -> str:
        return self.day.isoformat()

    def shift(self, days: int) -> date:
        return self.day + timedelta(days=days)


def parse_run_context(argv: list[str] | None = None) -> RunContext:
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=False, help="Logical date YYYY-MM-DD. Default: yesterday.")
    args = parser.parse_args(argv)
    day = date.fromisoformat(args.date) if args.date else (datetime.now().date() - timedelta(days=1))
    return RunContext(day=day)


# Exit code understood by Airflow's BashOperator as "skip this task".
EXIT_SKIP = 99
