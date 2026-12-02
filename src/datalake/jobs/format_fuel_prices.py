"""FORMATTED layer - normalise the daily fuel price snapshot into Parquet.

    raw/roulez_eco/fuel_prices_daily/<date>/*.zip  ->  formatted/roulez_eco/fuel_prices/<date>/

One row per (station, fuel). Normalisations applied:
  * XML (ISO-8859-1) -> typed columns, snake_case names
  * price update timestamps: Europe/Paris local time -> UTC
  * coordinates: PTV integer format (x 100000) -> WGS84 decimal degrees
  * legacy prices in thousandths of euro -> euro/litre
  * department code / name / region derived from the postal code
  * road type code R/A -> "route" / "autoroute"
"""
from __future__ import annotations

import io
import logging
import sys
import xml.etree.ElementTree as ET
import zipfile

from pyspark.sql import functions as F
from pyspark.sql import types as T

from datalake import config, referential, storage
from datalake.quality import QualityReport
from datalake.spark import get_spark

log = logging.getLogger("format_fuel_prices")

RAW_SCHEMA = T.StructType([
    T.StructField("station_id", T.StringType()),
    T.StructField("postal_code", T.StringType()),
    T.StructField("road_code", T.StringType()),
    T.StructField("raw_latitude", T.StringType()),
    T.StructField("raw_longitude", T.StringType()),
    T.StructField("address", T.StringType()),
    T.StructField("city", T.StringType()),
    T.StructField("is_24_7", T.BooleanType()),
    T.StructField("services_count", T.IntegerType()),
    T.StructField("fuel", T.StringType()),
    T.StructField("raw_price", T.StringType()),
    T.StructField("raw_updated_at", T.StringType()),
])


def parse_xml(xml_bytes: bytes):
    """Yield one tuple per (station, fuel price) from the provider's XML."""
    root = ET.fromstring(xml_bytes)
    for pdv in root.iter("pdv"):
        horaires = pdv.find("horaires")
        is_24_7 = horaires is not None and horaires.get("automate-24-24") == "1"
        services = pdv.find("services")
        n_services = len(services.findall("service")) if services is not None else 0
        base = (
            pdv.get("id"),
            pdv.get("cp"),
            pdv.get("pop"),
            pdv.get("latitude"),
            pdv.get("longitude"),
            (pdv.findtext("adresse") or "").strip(),
            (pdv.findtext("ville") or "").strip(),
            is_24_7,
            n_services,
        )
        for prix in pdv.findall("prix"):
            yield base + (prix.get("nom"), prix.get("valeur"), prix.get("maj"))


def main(argv=None) -> int:
    ctx = config.parse_run_context(argv)
    prefix = config.lake_key("raw", "roulez_eco", "fuel_prices_daily", ctx.run_date, "")
    keys = [k for k in storage.list_keys(prefix) if k.endswith(".zip")]
    if not keys:
        log.warning("No raw fuel file for %s: skipping", ctx.run_date)
        return config.EXIT_SKIP

    with zipfile.ZipFile(io.BytesIO(storage.get_bytes(keys[0]))) as zf:
        xml_name = next(n for n in zf.namelist() if n.endswith(".xml"))
        rows = list(parse_xml(zf.read(xml_name)))
    log.info("Parsed %d (station, fuel) prices from %s", len(rows), xml_name)

    spark = get_spark("format_fuel_prices")
    raw = spark.createDataFrame(rows, RAW_SCHEMA)

    dept_rows = [(code, name, region) for code, (name, region) in referential.DEPARTMENTS.items()]
    departments = spark.createDataFrame(dept_rows, "department_code string, department_name string, region_name string")
    dept_udf = F.udf(referential.department_from_postal_code, T.StringType())

    def coord(col):
        v = F.col(col).cast("double")
        return F.when(F.abs(v) > 1000, v / 100000).otherwise(v)

    price = F.col("raw_price").cast("double")
    updated_local = F.to_timestamp(F.regexp_replace("raw_updated_at", " ", "T"), "yyyy-MM-dd'T'HH:mm:ss")

    df = (
        raw.withColumn("price_eur_l", F.when(price > 100, price / 1000).otherwise(price))
        .withColumn("fuel", F.lower(F.trim("fuel")))
        .withColumn("price_updated_at_utc", F.to_utc_timestamp(updated_local, config.LOCAL_TZ))
        .withColumn("snapshot_date", F.lit(ctx.run_date).cast("date"))
        .withColumn("price_age_days",
                    F.datediff("snapshot_date", F.to_date(F.from_utc_timestamp("price_updated_at_utc", config.LOCAL_TZ))))
        .withColumn("latitude", coord("raw_latitude"))
        .withColumn("longitude", coord("raw_longitude"))
        .withColumn("postal_code", F.lpad(F.trim("postal_code"), 5, "0"))
        .withColumn("department_code", dept_udf("postal_code"))
        .withColumn("road_type", F.when(F.col("road_code") == "A", "autoroute").otherwise("route"))
        .withColumn("is_motorway", F.col("road_code") == "A")
        .withColumn("city", F.initcap(F.lower(F.trim("city"))))
        .withColumn("address", F.trim("address"))
        .join(F.broadcast(departments), "department_code", "left")
    )

    # Coordinates outside metropolitan France / overseas departments are set to null
    in_metro = F.col("latitude").between(41.0, 51.6) & F.col("longitude").between(-5.8, 10.0)
    overseas = F.col("department_code").startswith("97")
    df = df.withColumn("latitude", F.when(in_metro | overseas, F.col("latitude")))
    df = df.withColumn("longitude", F.when(in_metro | overseas, F.col("longitude")))

    # Quality gate 1: the share of unusable prices must stay marginal
    dq = QualityReport("formatted.fuel_prices")
    valid_price = F.col("price_eur_l").between(0.3, 4.0) & F.col("price_updated_at_utc").isNotNull()
    dq.min_ratio(df, valid_price, 0.98, "valid prices (0.30-4.00 EUR/L, parsable date)")
    df = df.filter(valid_price).dropDuplicates(["station_id", "fuel"])

    out = df.select(
        "snapshot_date", "station_id", "fuel", "price_eur_l", "price_updated_at_utc", "price_age_days",
        "address", "city", "postal_code", "department_code", "department_name", "region_name",
        "road_type", "is_motorway", "is_24_7", "services_count", "latitude", "longitude",
    ).cache()

    # Quality gate 2: structural checks on the formatted dataset
    dq.not_empty(out, min_rows=5000)
    dq.not_null(out, ["snapshot_date", "station_id", "fuel", "price_eur_l", "department_code"])
    dq.unique(out, ["station_id", "fuel"])
    dq.in_range(out, "price_age_days", lo=0)
    dq.min_ratio(out, F.col("department_name").isNotNull(), 0.99, "stations mapped to a known department")
    known_fuels = ["gazole", "sp95", "sp98", "e10", "e85", "gplc"]
    dq.min_ratio(out, F.col("fuel").isin(known_fuels), 1.0, "known fuel types")

    target = config.s3a("formatted", "roulez_eco", "fuel_prices", ctx.run_date)
    out.coalesce(1).write.mode("overwrite").parquet(target)
    log.info("Wrote %s", target)
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
