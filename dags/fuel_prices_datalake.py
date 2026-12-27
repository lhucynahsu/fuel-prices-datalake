"""Fuel prices data lake - "Should I fill up now or wait?"

One DAG = the whole pipeline for one day (logical date `ds`):

    ingest (raw)  ->  format (formatted, Parquet + DQ)  ->  combine (usage)  ->  forecast (ML)
                  ->  index (Elasticsearch)  ->  Kibana dashboard

* Idempotent: every task writes to paths / document ids derived from `ds`
  and overwrites them, so any date can be re-run or backfilled safely:
      airflow dags backfill -s 2026-12-10 -e 2026-12-20 fuel_prices_datalake
  (the fuel price source only keeps about 31 days online: older dates are skipped)
* At first start the scheduler catches up on the last BACKFILL_DAYS days so the
  ML model has history to learn from.
"""
from __future__ import annotations

import os
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator

from datalake.alerting import on_failure, on_sla_miss

BACKFILL_DAYS = int(os.getenv("BACKFILL_DAYS", "30"))


def job(task_id: str, module: str, **kwargs) -> BashOperator:
    # Exit code 99 = "no data for this date" -> task marked as skipped
    return BashOperator(
        task_id=task_id,
        bash_command=f"python -m datalake.jobs.{module} --date {{{{ ds }}}}",
        skip_on_exit_code=99,
        **kwargs,
    )


default_args = {
    "owner": "data-team",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "on_failure_callback": on_failure,
    "sla": timedelta(hours=2),
}

with DAG(
    dag_id="fuel_prices_datalake",
    description="Fuel prices x Brent x EUR/USD x calendars -> 7-day price forecast",
    # The daily file of day D is published around 23:30 (Paris) -> run at 02:00 UTC on D+1
    schedule="0 2 * * *",
    start_date=pendulum.today("UTC").subtract(days=BACKFILL_DAYS),
    catchup=True,
    max_active_runs=3,
    # Each Spark job needs ~1.5 GB of RAM: cap concurrency so the stack fits on a laptop
    max_active_tasks=3,
    default_args=default_args,
    sla_miss_callback=on_sla_miss,
    tags=["datalake", "spark", "elasticsearch", "ml"],
) as dag:
    # ---------------------------------------------------------------- RAW
    ingest_fuel = job("ingest_fuel_prices", "ingest_fuel_prices")
    ingest_macro = job("ingest_brent_eurusd", "ingest_macro")
    ingest_calendars = job("ingest_calendars", "ingest_holidays")

    # ---------------------------------------------------------- FORMATTED
    format_fuel = job("format_fuel_prices", "format_fuel_prices")
    format_context = job("format_context", "format_context")

    # -------------------------------------------------------------- USAGE
    # Day D reads day D-7 (7-day moves) and the history (ML). Runs are created in
    # date order with max_active_runs=3, so D-7 is always finished: no need for
    # depends_on_past, which would serialise the whole backfill.
    combine = job("combine_fuel_market", "combine_fuel_market")
    forecast = job("forecast_prices", "forecast_prices")

    # ---------------------------------------------------------- EXPOSITION
    index = job("index_elasticsearch", "index_elasticsearch")
    dashboard = BashOperator(
        task_id="setup_kibana_dashboard",
        bash_command="python -m datalake.jobs.setup_kibana",
        trigger_rule="none_failed",
        # Kibana recreates the data views: two runs doing it at the same time get a 404
        max_active_tis_per_dag=1,
    )

    ingest_fuel >> format_fuel
    [ingest_macro, ingest_calendars] >> format_context
    [format_fuel, format_context] >> combine >> forecast >> index >> dashboard
