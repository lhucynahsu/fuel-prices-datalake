"""USAGE layer - cross pump prices with crude oil, FX and calendars.

Outputs for the logical date D:

    usage/fuel_market/daily_context/<D>/   1 row : Brent in EUR/litre and its 7/14/28-day moves,
                                           school / public holiday context
    usage/fuel_market/station_price/<D>/   1 row per (station, fuel): price vs department median,
                                           rank in the department, "overpriced" anomaly flag,
                                           extra cost of a 50 L fill-up, margin over crude
    usage/fuel_market/market_daily/<D>/    1 row per (department, fuel) + national rows ("FR"):
                                           median price, 7-day pump move, spread vs crude
                                           ("rockets & feathers" indicator)
"""
from __future__ import annotations

import logging
import sys
from datetime import timedelta

from pyspark.sql import Window
from pyspark.sql import functions as F

from datalake import config, storage
from datalake.quality import QualityReport
from datalake.spark import get_spark

log = logging.getLogger("combine_fuel_market")

FRESH_PRICE_MAX_AGE_DAYS = 7      # older prices are kept but excluded from medians
FILL_UP_LITRES = 50
ANOMALY_MIN_GAP_EUR = 0.10        # at least 10 cts above the department median...
ANOMALY_MAD_FACTOR = 3.0          # ...and 3 robust standard deviations (MAD)


def build_daily_context(spark, ctx):
    d = ctx.run_date
    brent = spark.read.parquet(config.s3a("formatted", "fred", "brent_daily", d))
    fx = spark.read.parquet(config.s3a("formatted", "ecb", "eur_usd_daily", d))
    public = spark.read.parquet(config.s3a("formatted", "gouv", "public_holidays", d))
    school = spark.read.parquet(config.s3a("formatted", "education", "school_holidays", d))

    # Calendar of the last 60 days; markets are closed on week-ends -> forward fill
    start = ctx.shift(-config.MACRO_LOOKBACK_DAYS)
    cal = spark.sql(
        f"SELECT explode(sequence(to_date('{start}'), to_date('{d}'), interval 1 day)) AS day"
    )
    w = Window.orderBy("day").rowsBetween(Window.unboundedPreceding, 0)
    macro = (
        cal.join(brent.withColumnRenamed("obs_date", "day"), "day", "left")
        .join(fx.withColumnRenamed("obs_date", "day"), "day", "left")
        .withColumn("brent_usd_bbl", F.last("brent_usd_bbl", ignorenulls=True).over(w))
        .withColumn("usd_per_eur", F.last("usd_per_eur", ignorenulls=True).over(w))
        .withColumn("brent_eur_l", F.col("brent_usd_bbl") / F.col("usd_per_eur") / config.LITRES_PER_BARREL)
    )
    by_day = {r["day"]: r for r in macro.collect()}
    today = by_day[ctx.day]

    def delta(days: int):
        past = by_day.get(ctx.shift(-days))
        if past is None or past["brent_eur_l"] is None or today["brent_eur_l"] is None:
            return None
        return float(today["brent_eur_l"] - past["brent_eur_l"])

    # Calendar features
    hol = {r["holiday_date"] for r in public.collect()}
    periods = school.collect()

    def zones_on_holiday(day):
        return sorted({p["zone"] for p in periods if p["start_date"] <= day < p["end_date"]})

    next7 = [ctx.shift(i) for i in range(1, 8)]
    row = {
        "date": ctx.day,
        "brent_usd_bbl": today["brent_usd_bbl"],
        "usd_per_eur": today["usd_per_eur"],
        "brent_eur_l": today["brent_eur_l"],
        "brent_eur_l_chg_7d": delta(7),
        "brent_eur_l_chg_14d": delta(14),
        "brent_eur_l_chg_28d": delta(28),
        "is_public_holiday": ctx.day in hol,
        "public_holiday_next_7d": any(x in hol for x in next7),
        "school_zones_on_holiday": len(zones_on_holiday(ctx.day)),
        "school_holiday_starts_next_7d": any(
            p["start_date"] in next7 for p in periods
        ),
        "day_of_week": ctx.day.isoweekday(),
    }
    schema = (
        "date date, brent_usd_bbl double, usd_per_eur double, brent_eur_l double, "
        "brent_eur_l_chg_7d double, brent_eur_l_chg_14d double, brent_eur_l_chg_28d double, "
        "is_public_holiday boolean, public_holiday_next_7d boolean, school_zones_on_holiday int, "
        "school_holiday_starts_next_7d boolean, day_of_week int"
    )
    return spark.createDataFrame([row], schema)


def main(argv=None) -> int:
    ctx = config.parse_run_context(argv)
    d = ctx.run_date
    if not storage.exists(config.lake_key("formatted", "roulez_eco", "fuel_prices", d, "")):
        log.warning("No formatted fuel prices for %s: skipping", d)
        return config.EXIT_SKIP

    spark = get_spark("combine_fuel_market")

    # ---------------------------------------------------------------- context
    context = build_daily_context(spark, ctx).cache()
    dq = QualityReport("usage.daily_context")
    dq.not_empty(context, 1)
    dq.not_null(context, ["brent_eur_l", "usd_per_eur"])
    dq.in_range(context, "brent_eur_l", lo=0.05, hi=2.0)
    context.coalesce(1).write.mode("overwrite").parquet(config.s3a("usage", "fuel_market", "daily_context", d))
    ctxrow = context.first()

    # ---------------------------------------------------------- station prices
    prices = spark.read.parquet(config.s3a("formatted", "roulez_eco", "fuel_prices", d))
    fresh = prices.filter(F.col("price_age_days") <= FRESH_PRICE_MAX_AGE_DAYS)

    dept_stats = fresh.groupBy("department_code", "fuel").agg(
        F.percentile_approx("price_eur_l", 0.5, 10000).alias("dept_median_price"),
        F.count("*").alias("dept_n_stations"),
    )
    mad = (
        fresh.join(dept_stats, ["department_code", "fuel"])
        .groupBy("department_code", "fuel")
        .agg(F.percentile_approx(F.abs(F.col("price_eur_l") - F.col("dept_median_price")), 0.5, 10000).alias("dept_mad"))
    )
    nat_stats = fresh.groupBy("fuel").agg(F.percentile_approx("price_eur_l", 0.5, 10000).alias("national_median_price"))

    w_rank = Window.partitionBy("department_code", "fuel").orderBy("price_eur_l")
    stations = (
        prices.join(dept_stats, ["department_code", "fuel"], "left")
        .join(mad, ["department_code", "fuel"], "left")
        .join(nat_stats, "fuel", "left")
        .withColumn("is_fresh_price", F.col("price_age_days") <= FRESH_PRICE_MAX_AGE_DAYS)
        .withColumn("gap_vs_dept_eur", F.round(F.col("price_eur_l") - F.col("dept_median_price"), 4))
        .withColumn("gap_vs_dept_pct", F.round(100 * F.col("gap_vs_dept_eur") / F.col("dept_median_price"), 2))
        .withColumn("gap_vs_national_eur", F.round(F.col("price_eur_l") - F.col("national_median_price"), 4))
        .withColumn("fill_up_extra_cost_eur", F.round(F.col("gap_vs_dept_eur") * FILL_UP_LITRES, 2))
        .withColumn("dept_price_rank_pct", F.round(F.percent_rank().over(w_rank), 3))
        .withColumn(
            "price_level",
            F.when(F.col("dept_price_rank_pct") <= 0.1, "1 - très bon marché")
            .when(F.col("dept_price_rank_pct") <= 0.3, "2 - bon marché")
            .when(F.col("dept_price_rank_pct") < 0.7, "3 - dans la moyenne")
            .when(F.col("dept_price_rank_pct") < 0.9, "4 - cher")
            .otherwise("5 - très cher"),
        )
        .withColumn(
            "is_overpriced_anomaly",
            F.col("is_fresh_price")
            & (F.col("gap_vs_dept_eur") >= F.greatest(F.lit(ANOMALY_MIN_GAP_EUR), ANOMALY_MAD_FACTOR * 1.4826 * F.col("dept_mad"))),
        )
        .withColumn("brent_eur_l", F.lit(ctxrow["brent_eur_l"]))
        .withColumn("margin_over_crude_eur_l", F.round(F.col("price_eur_l") - F.col("brent_eur_l"), 4))
        .drop("dept_mad")
        .cache()
    )
    dq = QualityReport("usage.station_price")
    dq.not_empty(stations, 5000)
    dq.unique(stations, ["station_id", "fuel"])
    dq.not_null(stations, ["national_median_price", "price_level"])
    # a (department, fuel) pair may have only stale prices -> no median: must stay marginal
    dq.min_ratio(stations, F.col("dept_median_price").isNotNull(), 0.99, "rows with a department median")
    dq.in_range(stations, "dept_price_rank_pct", lo=0, hi=1)
    stations.coalesce(1).write.mode("overwrite").parquet(config.s3a("usage", "fuel_market", "station_price", d))

    # ----------------------------------------------------------- market daily
    def agg(df):
        return df.agg(
            F.percentile_approx("price_eur_l", 0.5, 10000).alias("median_price"),
            F.round(F.avg("price_eur_l"), 4).alias("avg_price"),
            F.min("price_eur_l").alias("min_price"),
            F.max("price_eur_l").alias("max_price"),
            F.count("*").alias("n_stations"),
            F.round(F.avg(F.when(F.col("is_motorway"), F.col("price_eur_l"))), 4).alias("avg_price_motorway"),
            F.round(F.avg(F.when(~F.col("is_motorway"), F.col("price_eur_l"))), 4).alias("avg_price_road"),
        )

    dept_market = agg(fresh.groupBy("department_code", "department_name", "region_name", "fuel"))
    national = agg(fresh.groupBy("fuel")).select(
        F.lit("FR").alias("department_code"), F.lit("France entière").alias("department_name"),
        F.lit("France").alias("region_name"), "*",
    )
    market = (
        dept_market.unionByName(national)
        .withColumn("date", F.lit(d).cast("date"))
        .withColumn("motorway_premium_eur", F.round(F.col("avg_price_motorway") - F.col("avg_price_road"), 4))
    )

    # 7-day pump move: join with the market of D-7 if it was already computed
    prev_date = (ctx.day - timedelta(days=7)).isoformat()
    if storage.exists(config.lake_key("usage", "fuel_market", "market_daily", prev_date, "")):
        prev = spark.read.parquet(config.s3a("usage", "fuel_market", "market_daily", prev_date)).select(
            "department_code", "fuel", F.col("median_price").alias("median_price_7d_ago")
        )
        market = market.join(prev, ["department_code", "fuel"], "left")
    else:
        log.info("No market_daily for %s yet: 7-day pump move left empty", prev_date)
        market = market.withColumn("median_price_7d_ago", F.lit(None).cast("double"))

    ctx_types = dict(context.dtypes)
    for c in context.columns:
        if c != "date":
            market = market.withColumn(c, F.lit(ctxrow[c]).cast(ctx_types[c]))
    market = (
        market.withColumn("pump_chg_7d", F.round(F.col("median_price") - F.col("median_price_7d_ago"), 4))
        .withColumn("spread_vs_crude_eur_l", F.round(F.col("median_price") - F.col("brent_eur_l"), 4))
        # Pass-through: share of the crude move already reflected at the pump
        .withColumn(
            "pass_through_7d",
            F.when(F.abs(F.col("brent_eur_l_chg_7d")) >= 0.005,
                   F.round(F.col("pump_chg_7d") / F.col("brent_eur_l_chg_7d"), 3)),
        )
        .cache()
    )
    dq = QualityReport("usage.market_daily")
    dq.not_empty(market, 50)
    dq.unique(market, ["department_code", "fuel"])
    dq.not_null(market, ["median_price", "brent_eur_l", "date"])
    dq.in_range(market, "median_price", lo=0.3, hi=4.0)
    market.coalesce(1).write.mode("overwrite").parquet(config.s3a("usage", "fuel_market", "market_daily", d))

    log.info("Usage layer written for %s", d)
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
