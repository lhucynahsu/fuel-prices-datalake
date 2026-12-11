"""RAW layer - macro-economic drivers of the pump price.

    raw/fred/brent_daily/<date>/DCOILBRENTEU.csv   Brent spot price (USD/bbl), FRED / EIA
    raw/ecb/eur_usd_daily/<date>/eur_usd.csv        EUR/USD reference rate, ECB

Each run downloads the last MACRO_LOOKBACK_DAYS days up to the logical date,
so lag features (7d / 14d variations) can be computed for that date alone.
"""
from __future__ import annotations

import logging
import sys
from datetime import timedelta

from datalake import config, storage
from datalake.http_client import get_bytes

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
log = logging.getLogger("ingest_macro")


def main(argv=None) -> int:
    ctx = config.parse_run_context(argv)
    start = ctx.day - timedelta(days=config.MACRO_LOOKBACK_DAYS)

    brent = get_bytes(
        config.BRENT_URL,
        {"id": config.BRENT_SERIES, "cosd": start.isoformat(), "coed": ctx.run_date},
    )
    lines = brent.decode("utf-8").strip().splitlines()
    if len(lines) < 2 or "," not in lines[0]:
        raise ValueError(f"Unexpected FRED answer: {lines[:3]}")
    storage.put_bytes(
        config.lake_key("raw", "fred", "brent_daily", ctx.run_date, f"{config.BRENT_SERIES}.csv"), brent, "text/csv"
    )
    log.info("Brent: %d observations", len(lines) - 1)

    fx = get_bytes(
        config.ECB_EURUSD_URL,
        {"format": "csvdata", "startPeriod": start.isoformat(), "endPeriod": ctx.run_date},
    )
    fx_lines = fx.decode("utf-8").strip().splitlines()
    if len(fx_lines) < 2 or "OBS_VALUE" not in fx_lines[0]:
        raise ValueError(f"Unexpected ECB answer: {fx_lines[:3]}")
    storage.put_bytes(config.lake_key("raw", "ecb", "eur_usd_daily", ctx.run_date, "eur_usd.csv"), fx, "text/csv")
    log.info("EUR/USD: %d observations", len(fx_lines) - 1)
    return 0


if __name__ == "__main__":
    sys.exit(main())
