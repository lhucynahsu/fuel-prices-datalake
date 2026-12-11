"""HTTP helper with retries, timeouts and polite back-off (API rate limits)."""
from __future__ import annotations

import logging

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from datalake import config

log = logging.getLogger(__name__)


def _session() -> requests.Session:
    retry = Retry(
        total=5,
        backoff_factor=2,  # 2s, 4s, 8s, ...
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET",),
        respect_retry_after_header=True,
    )
    s = requests.Session()
    s.mount("https://", HTTPAdapter(max_retries=retry))
    s.headers["User-Agent"] = config.HTTP_USER_AGENT
    return s


def get_json(url: str, params: dict | None = None):
    log.info("GET %s %s", url, params or "")
    resp = _session().get(url, params=params, timeout=30)
    resp.raise_for_status()
    return resp.json()


def get_bytes(url: str, params: dict | None = None) -> bytes:
    log.info("GET %s %s", url, params or "")
    resp = _session().get(url, params=params, timeout=60)
    resp.raise_for_status()
    return resp.content
