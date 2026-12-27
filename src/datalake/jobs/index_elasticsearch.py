"""EXPOSITION - index the usage layer of date D into Elasticsearch.

Indices (document ids are deterministic -> re-indexing a date overwrites):
    fuel-market-daily     <dept>_<fuel>_<date>     price history per department / national
    fuel-context-daily    <date>                   Brent EUR/L, FX, calendar
    fuel-forecast         <dept>_<fuel>_<date>     7-day forecast + recommendation
    fuel-forecast-latest  <dept>_<fuel>            latest forecast only (dashboard "what to do now")
    fuel-model-metrics    <date>                   model vs baseline evaluation
    fuel-stations-latest  <station>_<fuel>         latest price of every station (map),
                                                   refreshed only by the most recent date
"""
from __future__ import annotations

import logging
import sys

from elasticsearch import BadRequestError, Elasticsearch, helpers
from pyspark.sql import functions as F

from datalake import config, storage
from datalake.spark import get_spark

log = logging.getLogger("index_elasticsearch")

KEYWORD = {"type": "keyword"}
INDICES = {
    "fuel-market-daily": {"date": {"type": "date"}, "department_code": KEYWORD, "fuel": KEYWORD,
                          "department_name": KEYWORD, "region_name": KEYWORD},
    "fuel-context-daily": {"date": {"type": "date"}},
    "fuel-forecast": {"date": {"type": "date"}, "target_date": {"type": "date"}, "department_code": KEYWORD,
                      "fuel": KEYWORD, "department_name": KEYWORD, "region_name": KEYWORD,
                      "recommendation": KEYWORD, "model_used": KEYWORD},
    "fuel-forecast-latest": {"date": {"type": "date"}, "target_date": {"type": "date"}, "department_code": KEYWORD,
                             "fuel": KEYWORD, "department_name": KEYWORD, "region_name": KEYWORD,
                             "recommendation": KEYWORD, "model_used": KEYWORD},
    "fuel-model-metrics": {"date": {"type": "date"}, "test_from": {"type": "date"}, "model_used": KEYWORD},
    "fuel-stations-latest": {"snapshot_date": {"type": "date"}, "price_updated_at_utc": {"type": "date"},
                             "location": {"type": "geo_point"}, "station_id": KEYWORD, "fuel": KEYWORD,
                             "department_code": KEYWORD, "department_name": KEYWORD, "region_name": KEYWORD,
                             "city": KEYWORD, "road_type": KEYWORD, "price_level": KEYWORD,
                             "address": {"type": "text", "fields": {"raw": KEYWORD}}},
}


def ensure_indices(es: Elasticsearch) -> None:
    for name, props in INDICES.items():
        if es.indices.exists(index=name):
            continue
        try:
            es.indices.create(index=name, mappings={"dynamic": True, "properties": props},
                              settings={"number_of_shards": 1, "number_of_replicas": 0})
            log.info("Created index %s", name)
        except BadRequestError as exc:
            # Several DAG runs index in parallel during a backfill: another run
            # may have created the index between `exists` and `create`.
            if exc.error != "resource_already_exists_exception":
                raise
            log.info("Index %s already created by a concurrent run", name)


def to_docs(df):
    """Spark rows -> JSON-friendly dicts (dates as ISO strings)."""
    for c, t in df.dtypes:
        if t == "timestamp":
            df = df.withColumn(c, F.date_format(c, "yyyy-MM-dd'T'HH:mm:ss'Z'"))
        elif t == "date":
            df = df.withColumn(c, F.date_format(c, "yyyy-MM-dd"))
    for row in df.toLocalIterator():
        # recursive=True turns the location struct into {"lat": .., "lon": ..}
        yield {k: v for k, v in row.asDict(recursive=True).items() if v is not None}


def bulk(es, index: str, docs, id_fn) -> int:
    actions = ({"_index": index, "_id": id_fn(doc), "_source": doc} for doc in docs)
    ok, errors = helpers.bulk(es, actions, chunk_size=2000, raise_on_error=False)
    if errors:
        raise RuntimeError(f"{len(errors)} indexing errors in {index}: {errors[:3]}")
    log.info("Indexed %d documents into %s", ok, index)
    return ok


def main(argv=None) -> int:
    ctx = config.parse_run_context(argv)
    d = ctx.run_date
    if not storage.exists(config.lake_key("usage", "fuel_market", "market_daily", d, "")):
        log.warning("Nothing to index for %s: skipping", d)
        return config.EXIT_SKIP

    es = Elasticsearch(config.ES_HOST, request_timeout=120)
    ensure_indices(es)
    spark = get_spark("index_elasticsearch")

    def usage(entity):
        return spark.read.parquet(config.s3a("usage", "fuel_market", entity, d))

    bulk(es, "fuel-market-daily", to_docs(usage("market_daily")),
         lambda x: f"{x['department_code']}_{x['fuel']}_{x['date']}")
    bulk(es, "fuel-context-daily", to_docs(usage("daily_context")), lambda x: x["date"])
    if storage.exists(config.lake_key("usage", "fuel_market", "price_forecast", d, "")):
        bulk(es, "fuel-forecast", to_docs(usage("price_forecast")),
             lambda x: f"{x['department_code']}_{x['fuel']}_{x['date']}")
        bulk(es, "fuel-model-metrics", to_docs(usage("model_metrics")), lambda x: x["date"])

    # The "latest" indices only reflect the most recent snapshot
    latest = max(storage.list_date_versions("usage", "fuel_market", "station_price"))
    if d == latest and storage.exists(config.lake_key("usage", "fuel_market", "price_forecast", d, "")):
        bulk(es, "fuel-forecast-latest", to_docs(usage("price_forecast")),
             lambda x: f"{x['department_code']}_{x['fuel']}")
        es.indices.refresh(index="fuel-forecast-latest")
        # (department, fuel) pairs without a fresh price today must not keep an old forecast
        es.delete_by_query(index="fuel-forecast-latest", query={"range": {"date": {"lt": d}}}, conflicts="proceed")
    if d == latest:
        stations = usage("station_price").withColumn(
            "location",
            F.when(F.col("latitude").isNotNull(),
                   F.struct(F.col("latitude").alias("lat"), F.col("longitude").alias("lon"))),
        ).drop("latitude", "longitude")
        bulk(es, "fuel-stations-latest", to_docs(stations), lambda x: f"{x['station_id']}_{x['fuel']}")
        es.indices.refresh(index="fuel-stations-latest")
        res = es.delete_by_query(index="fuel-stations-latest",
                                 query={"range": {"snapshot_date": {"lt": d}}}, conflicts="proceed")
        log.info("Removed %s stale station documents", res.get("deleted"))
    else:
        log.info("%s is not the latest snapshot (%s): station map left untouched", d, latest)

    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
