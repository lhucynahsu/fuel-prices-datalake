"""FORMATTED layer - macro and calendar sources into Parquet.

    raw/fred/brent_daily/<date>/*.csv            -> formatted/fred/brent_daily/<date>/
    raw/ecb/eur_usd_daily/<date>/*.csv            -> formatted/ecb/eur_usd_daily/<date>/
    raw/gouv/public_holidays/<date>/*.json        -> formatted/gouv/public_holidays/<date>/
    raw/education/school_holidays/<date>/*.json   -> formatted/education/school_holidays/<date>/
"""
from __future__ import annotations

import logging
import sys

from pyspark.sql import functions as F
from pyspark.sql import types as T

from datalake import config
from datalake.quality import QualityReport
from datalake.spark import get_spark

log = logging.getLogger("format_context")


def write(df, group: str, entity: str, date: str) -> None:
    target = config.s3a("formatted", group, entity, date)
    df.coalesce(1).write.mode("overwrite").parquet(target)
    log.info("Wrote %s", target)


def main(argv=None) -> int:
    ctx = config.parse_run_context(argv)
    d = ctx.run_date
    spark = get_spark("format_context")

    # --- Brent (FRED csv: observation_date, DCOILBRENTEU ; "." = no quote) ----
    brent_raw = spark.read.option("header", True).csv(config.s3a("raw", "fred", "brent_daily", d, "*.csv"))
    date_col, value_col = brent_raw.columns[0], brent_raw.columns[1]
    brent = (
        brent_raw.select(
            F.to_date(F.col(date_col)).alias("obs_date"),
            F.when(F.col(value_col) != ".", F.col(value_col)).cast("double").alias("brent_usd_bbl"),
        )
        .dropna()
        .dropDuplicates(["obs_date"])
    )
    dq = QualityReport("formatted.brent_daily")
    dq.not_empty(brent, min_rows=5)
    dq.unique(brent, ["obs_date"])
    dq.in_range(brent, "brent_usd_bbl", lo=10, hi=300)
    write(brent, "fred", "brent_daily", d)

    # --- EUR/USD (ECB SDMX csv) ----------------------------------------------
    fx = (
        spark.read.option("header", True).csv(config.s3a("raw", "ecb", "eur_usd_daily", d, "*.csv"))
        .select(F.to_date("TIME_PERIOD").alias("obs_date"), F.col("OBS_VALUE").cast("double").alias("usd_per_eur"))
        .dropna()
        .dropDuplicates(["obs_date"])
    )
    dq = QualityReport("formatted.eur_usd_daily")
    dq.not_empty(fx, min_rows=5)
    dq.unique(fx, ["obs_date"])
    dq.in_range(fx, "usd_per_eur", lo=0.5, hi=2.0)
    write(fx, "ecb", "eur_usd_daily", d)

    # --- Public holidays ({"2026-01-01": "1er janvier", ...}) ------------------
    holidays = (
        spark.read.text(config.s3a("raw", "gouv", "public_holidays", d, "*.json"), wholetext=True)
        .select(F.explode(F.from_json("value", T.MapType(T.StringType(), T.StringType()))).alias("k", "v"))
        .select(F.to_date("k").alias("holiday_date"), F.col("v").alias("holiday_name"))
        .dropDuplicates(["holiday_date"])
    )
    dq = QualityReport("formatted.public_holidays")
    dq.not_empty(holidays, min_rows=10)
    dq.not_null(holidays, ["holiday_date", "holiday_name"])
    write(holidays, "gouv", "public_holidays", d)

    # --- School holidays (one record per academy -> one per zone) ------------
    # Timestamps are UTC midnights of the Paris day: convert back to local dates.
    school = (
        spark.read.option("multiLine", True).json(config.s3a("raw", "education", "school_holidays", d, "*.json"))
        .filter(F.col("population").isin("-", "Élèves") | F.col("population").isNull())
        .select(
            F.regexp_replace("zones", "Zone ", "").alias("zone"),
            F.trim("description").alias("description"),
            F.to_date(F.from_utc_timestamp(F.to_timestamp("start_date"), config.LOCAL_TZ)).alias("start_date"),
            F.to_date(F.from_utc_timestamp(F.to_timestamp("end_date"), config.LOCAL_TZ)).alias("end_date"),
        )
        .dropDuplicates(["zone", "description", "start_date"])
    )
    dq = QualityReport("formatted.school_holidays")
    dq.not_empty(school, min_rows=1)
    dq.not_null(school, ["zone", "start_date", "end_date"])
    dq.min_ratio(school, F.col("end_date") >= F.col("start_date"), 1.0, "end_date >= start_date")
    write(school, "education", "school_holidays", d)

    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
