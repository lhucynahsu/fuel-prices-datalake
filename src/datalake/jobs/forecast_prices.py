"""USAGE layer - "Should I fill up now or wait?" : 7-day pump price forecast.

For every (department, fuel) we predict the change of the median pump price
between D and D+7 from crude oil / FX moves (pump prices follow crude with a
lag of 1-3 weeks: "rockets and feathers"), the current spread vs crude and the
holiday calendar.

    model     : Spark MLlib Gradient-Boosted Trees regressor
    baseline  : persistence ("the price will not move", i.e. predicted change = 0)
    metric    : MAE in euro cents on a time-based hold-out (last 25 % of dates,
                with a 7-day gap so no training target falls in the test period)
                + directional accuracy on the significant moves (|change| >= 0.5 ct)

Outputs:
    usage/fuel_market/price_forecast/<D>/   predicted change + recommendation
    usage/fuel_market/model_metrics/<D>/    model vs baseline evaluation
"""
from __future__ import annotations

import logging
import sys
from datetime import date, timedelta

from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import Window
from pyspark.sql import functions as F

from datalake import config, storage
from datalake.quality import QualityReport
from datalake.spark import get_spark

log = logging.getLogger("forecast_prices")

HORIZON_DAYS = 7
MIN_TRAIN_DATES = 16       # below this the model falls back to a heuristic
SIGNIFICANT_MOVE = 0.005   # 0.5 euro cent
DECISION_THRESHOLD = 0.01  # recommend acting when >= 1 ct/L expected move

NUM_FEATURES = [
    "brent_eur_l_chg_7d", "brent_eur_l_chg_14d", "brent_eur_l_chg_28d",
    "pump_chg_7d", "spread_dev_28d", "gap_vs_national",
    "school_zones_on_holiday", "school_holiday_starts_next_7d_i", "public_holiday_next_7d_i", "day_of_week",
]


def load_history(spark, ctx):
    dates = [v for v in storage.list_date_versions("usage", "fuel_market", "market_daily") if v <= ctx.run_date]
    paths = [config.s3a("usage", "fuel_market", "market_daily", v) for v in dates]
    return spark.read.parquet(*paths), dates


def build_features(market):
    national = market.filter(F.col("department_code") == "FR").select(
        "date", "fuel", F.col("median_price").alias("national_median")
    )
    w28 = (
        Window.partitionBy("department_code", "fuel")
        .orderBy(F.col("date").cast("timestamp").cast("long"))
        .rangeBetween(-28 * 86400, 0)
    )
    future = market.select(
        "department_code", "fuel",
        F.date_sub("date", HORIZON_DAYS).alias("date"),
        F.col("median_price").alias("median_price_future"),
    )
    return (
        market.join(national, ["date", "fuel"], "left")
        .join(future, ["department_code", "fuel", "date"], "left")
        .withColumn("target_chg_7d", F.col("median_price_future") - F.col("median_price"))
        .withColumn("gap_vs_national", F.col("median_price") - F.col("national_median"))
        .withColumn("spread_dev_28d", F.col("spread_vs_crude_eur_l") - F.avg("spread_vs_crude_eur_l").over(w28))
        .withColumn("school_holiday_starts_next_7d_i", F.col("school_holiday_starts_next_7d").cast("int"))
        .withColumn("public_holiday_next_7d_i", F.col("public_holiday_next_7d").cast("int"))
        .fillna(0.0, subset=[c for c in NUM_FEATURES if c != "day_of_week"])
    )


def evaluate(df, pred_col: str) -> dict:
    err = df.select(
        F.avg(F.abs(F.col(pred_col) - F.col("target_chg_7d"))).alias("mae"),
        F.sqrt(F.avg(F.pow(F.col(pred_col) - F.col("target_chg_7d"), 2))).alias("rmse"),
    ).first()
    sig = df.filter(F.abs("target_chg_7d") >= SIGNIFICANT_MOVE)
    n_sig = sig.count()
    hit = sig.filter(F.signum(pred_col) == F.signum("target_chg_7d")).count()
    return {
        "mae_cents": round(100 * (err["mae"] or 0.0), 3),
        "rmse_cents": round(100 * (err["rmse"] or 0.0), 3),
        "directional_accuracy": round(hit / n_sig, 3) if n_sig else None,
    }


def recommendation(col, reliable: bool):
    # No advice when the model did not beat the "price will not move" baseline on the hold-out
    if not reliable:
        return F.lit("Prévision peu fiable")
    return (
        F.when(col >= DECISION_THRESHOLD, "Faire le plein maintenant (hausse attendue)")
        .when(col <= -DECISION_THRESHOLD, "Attendre (baisse attendue)")
        .otherwise("Pas d'urgence (prix stable)")
    )


def main(argv=None) -> int:
    ctx = config.parse_run_context(argv)
    d = ctx.run_date
    if not storage.exists(config.lake_key("usage", "fuel_market", "market_daily", d, "")):
        log.warning("No market_daily for %s: skipping", d)
        return config.EXIT_SKIP

    spark = get_spark("forecast_prices")
    market, dates = load_history(spark, ctx)
    data = build_features(market).cache()

    labelled = data.filter(F.col("target_chg_7d").isNotNull() & (F.col("department_code") != "FR"))
    train_dates = sorted(r["date"] for r in labelled.select("date").distinct().collect())
    log.info("History: %d market dates, %d dates with a known 7-day outcome", len(dates), len(train_dates))

    metrics = {"date": date.fromisoformat(d), "n_history_dates": len(dates), "n_train_dates": len(train_dates)}
    today = data.filter(F.col("date") == F.lit(d).cast("date"))
    reliable = False  # the heuristic is never evaluated

    if len(train_dates) >= MIN_TRAIN_DATES:
        cut = train_dates[int(len(train_dates) * 0.75)]
        # The target of day t is only known at t+7: keep training days whose outcome
        # was already known on the first test day, otherwise test prices leak into training.
        train = labelled.filter(F.col("date") <= F.lit(cut - timedelta(days=HORIZON_DAYS)))
        test = labelled.filter(F.col("date") >= F.lit(cut))

        def pipeline():
            return Pipeline(stages=[
                StringIndexer(inputCol="fuel", outputCol="fuel_idx", handleInvalid="keep"),
                VectorAssembler(inputCols=NUM_FEATURES + ["fuel_idx"], outputCol="features", handleInvalid="keep"),
                GBTRegressor(featuresCol="features", labelCol="target_chg_7d", maxIter=60, maxDepth=4,
                             stepSize=0.1, subsamplingRate=0.8, seed=42),
            ])

        scored = pipeline().fit(train).transform(test).withColumn("baseline", F.lit(0.0))
        m_model, m_base = evaluate(scored, "prediction"), evaluate(scored, "baseline")
        metrics.update({
            "model_used": "gbt",
            "n_train_rows": train.count(), "n_test_rows": test.count(), "test_from": cut,
            "model_mae_cents": m_model["mae_cents"], "model_rmse_cents": m_model["rmse_cents"],
            "model_directional_accuracy": m_model["directional_accuracy"],
            "baseline_mae_cents": m_base["mae_cents"], "baseline_rmse_cents": m_base["rmse_cents"],
        })
        metrics["mae_improvement_pct"] = (
            round(100 * (1 - m_model["mae_cents"] / m_base["mae_cents"]), 1) if m_base["mae_cents"] else None
        )
        reliable = m_model["mae_cents"] < m_base["mae_cents"]
        log.info("Evaluation: model %s | baseline %s | reliable=%s", m_model, m_base, reliable)

        # Refit on every labelled row before predicting the future
        model = pipeline().fit(labelled)
        forecast = model.transform(today).withColumnRenamed("prediction", "predicted_chg_7d")
    else:
        # Not enough history yet: transparent heuristic = half of the crude move of
        # the last 14 days that is not yet visible at the pump.
        log.warning("Only %d labelled dates (< %d): heuristic forecast", len(train_dates), MIN_TRAIN_DATES)
        metrics.update({"model_used": "heuristic"})
        forecast = today.withColumn(
            "predicted_chg_7d", 0.5 * (F.col("brent_eur_l_chg_14d") - F.col("pump_chg_7d"))
        )

    forecast = (
        forecast.withColumn("predicted_chg_7d", F.round("predicted_chg_7d", 4))
        .withColumn("predicted_price_d7", F.round(F.col("median_price") + F.col("predicted_chg_7d"), 4))
        .withColumn("target_date", F.date_add("date", HORIZON_DAYS))
        .withColumn("recommendation", recommendation(F.col("predicted_chg_7d"), reliable))
        .withColumn("savings_50l_eur", F.round(F.abs(F.col("predicted_chg_7d")) * 50, 2))
        .withColumn("model_used", F.lit(metrics["model_used"]))
        .select(
            "date", "target_date", "department_code", "department_name", "region_name", "fuel",
            "median_price", "predicted_chg_7d", "predicted_price_d7", "recommendation", "savings_50l_eur",
            "brent_eur_l", "brent_eur_l_chg_7d", "brent_eur_l_chg_14d", "pump_chg_7d", "spread_dev_28d",
            "model_used",
        )
        .cache()
    )
    dq = QualityReport("usage.price_forecast")
    dq.not_empty(forecast, 50)
    dq.unique(forecast, ["department_code", "fuel"])
    dq.not_null(forecast, ["predicted_chg_7d", "recommendation"])
    dq.in_range(forecast, "predicted_chg_7d", lo=-0.5, hi=0.5)
    forecast.coalesce(1).write.mode("overwrite").parquet(config.s3a("usage", "fuel_market", "price_forecast", d))

    schema = (
        "date date, n_history_dates int, n_train_dates int, model_used string, n_train_rows long, "
        "n_test_rows long, test_from date, model_mae_cents double, model_rmse_cents double, "
        "model_directional_accuracy double, baseline_mae_cents double, baseline_rmse_cents double, "
        "mae_improvement_pct double"
    )
    fields = [f.split()[0] for f in schema.split(", ")]
    spark.createDataFrame([tuple(metrics.get(f) for f in fields)], schema).coalesce(1).write.mode(
        "overwrite"
    ).parquet(config.s3a("usage", "fuel_market", "model_metrics", d))
    log.info("Metrics: %s", metrics)
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
