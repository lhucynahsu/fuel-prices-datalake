"""RAW layer - daily snapshot of the prices of every fuel station in France.

Source: donnees.roulez-eco.fr (Ministere de l'Economie, Licence Ouverte Etalab).
The file for day D lists each station (~9,800) with its latest price per fuel.

    raw/roulez_eco/fuel_prices_daily/<date>/PrixCarburants_quotidien_<yyyymmdd>.zip

The archive is stored as delivered (raw = untouched). Re-running a date
overwrites the same object, so backfills never create duplicates.
"""
from __future__ import annotations

import io
import logging
import sys
import zipfile

import requests

from datalake import config, storage
from datalake.http_client import get_bytes

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
log = logging.getLogger("ingest_fuel_prices")


def main(argv=None) -> int:
    ctx = config.parse_run_context(argv)
    yyyymmdd = ctx.day.strftime("%Y%m%d")
    try:
        content = get_bytes(config.FUEL_DAILY_URL.format(yyyymmdd=yyyymmdd))
    except requests.HTTPError as exc:
        if exc.response is not None and exc.response.status_code == 404:
            log.warning("No daily fuel file published for %s: skipping this date", ctx.run_date)
            return config.EXIT_SKIP
        raise

    # Only about 31 days are kept online: for older dates the site answers 200 with an
    # HTML error page instead of a 404. We test the file format rather than the wording
    # of the page, which the provider may change.
    if not zipfile.is_zipfile(io.BytesIO(content)):
        if content.lstrip()[:1] == b"<":
            log.warning("Daily fuel file for %s is no longer online (HTML page returned): skipping", ctx.run_date)
            return config.EXIT_SKIP
        raise ValueError(f"Unexpected answer for {ctx.run_date}: not a zip archive ({content[:80]!r})")

    # Fail fast if the provider returned something that is not the expected archive
    with zipfile.ZipFile(io.BytesIO(content)) as zf:
        names = zf.namelist()
        if not any(n.endswith(".xml") for n in names):
            raise ValueError(f"Unexpected archive content for {ctx.run_date}: {names}")

    key = config.lake_key(
        "raw", "roulez_eco", "fuel_prices_daily", ctx.run_date, f"PrixCarburants_quotidien_{yyyymmdd}.zip"
    )
    storage.put_bytes(key, content, "application/zip")
    log.info("Ingested %s (%d KB)", names, len(content) // 1024)
    return 0


if __name__ == "__main__":
    sys.exit(main())
