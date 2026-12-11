"""RAW layer - French calendars (traffic peaks drive pump prices up).

    raw/gouv/public_holidays/<date>/holidays_<year>.json        calendrier.api.gouv.fr
    raw/education/school_holidays/<date>/school_holidays.json   data.education.gouv.fr

Public holidays are fetched for the current and next year, school holidays
for a window of +/- 60 days around the logical date.
"""
from __future__ import annotations

import logging
import sys
from datetime import timedelta

from datalake import config, storage
from datalake.http_client import get_json

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
log = logging.getLogger("ingest_holidays")


def main(argv=None) -> int:
    ctx = config.parse_run_context(argv)

    for year in (ctx.day.year, ctx.day.year + 1):
        payload = get_json(config.HOLIDAYS_URL.format(year=year))
        if not payload:
            raise ValueError(f"No public holiday returned for {year}")
        storage.put_json(
            config.lake_key("raw", "gouv", "public_holidays", ctx.run_date, f"holidays_{year}.json"), payload
        )
        log.info("Public holidays %d: %d days", year, len(payload))

    lo, hi = ctx.shift(-60).isoformat(), ctx.shift(60).isoformat()
    school = get_json(
        config.SCHOOL_HOLIDAYS_URL,
        {
            "where": f'end_date >= "{lo}" and start_date <= "{hi}" and zones in ("Zone A","Zone B","Zone C")',
            "select": "description,population,start_date,end_date,zones,annee_scolaire",
        },
    )
    if not isinstance(school, list):
        raise ValueError(f"Unexpected school holiday answer: {str(school)[:300]}")
    storage.put_json(
        config.lake_key("raw", "education", "school_holidays", ctx.run_date, "school_holidays.json"), school
    )
    log.info("School holidays: %d records", len(school))
    return 0


if __name__ == "__main__":
    sys.exit(main())
