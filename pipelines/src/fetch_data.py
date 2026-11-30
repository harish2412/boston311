"""Read rows from a Boston 311 CKAN datastore resource.

Works for any resource ID (legacy history years, legacy 2026, NEW SYSTEM).
Paging is keyset based on the CKAN `_id` column: each page asks for
`_id > last_id ORDER BY _id LIMIT page_size`, so pages stay stable even while
the resource is being appended to.

Typical use:
    from pipelines.src.fetch_data import iter_records
    for row in iter_records(resource_id, "open_date >= '2026-11-01'"):
        ...
"""

from __future__ import annotations

import time
from collections.abc import Iterator, Sequence
from typing import Any

import requests

from common.config import get_settings
from common.log import get_logger

logger = get_logger(__name__)

MAX_RETRIES = 3
BACKOFF_SECS = 2
PAGE_PAUSE_SECS = 0.25
HEADERS = {"User-Agent": "boston311-pipeline/1.0"}

Record = dict[str, Any]


def _do_request(sql: str, *, url: str | None = None, timeout: int | None = None) -> dict:
    """Run one datastore_search_sql call with retries. Returns the CKAN `result` object."""
    settings = get_settings().sources
    url = url or settings.ckan_sql_url
    timeout = timeout or settings.request_timeout_s

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = requests.get(url, params={"sql": sql}, headers=HEADERS, timeout=timeout)
            resp.raise_for_status()
            data = resp.json()
            if not data.get("success"):
                raise RuntimeError(f"CKAN returned success=False: {data.get('error', data)}")
            return data.get("result") or {}
        except Exception as exc:
            logger.warning("CKAN request failed (attempt %s/%s): %s", attempt, MAX_RETRIES, exc)
            if attempt == MAX_RETRIES:
                logger.error("Giving up after %s attempts", MAX_RETRIES)
                raise
            time.sleep(BACKOFF_SECS * attempt)
    raise AssertionError("unreachable")


def run_sql(sql: str) -> list[Record]:
    """Run an arbitrary read-only CKAN SQL statement and return its records."""
    return _do_request(sql).get("records", [])


def _select_list(columns: Sequence[str] | None) -> str:
    """`*`, or the quoted column list with `_id` always included (paging needs it)."""
    if not columns:
        return "*"
    cols = ["_id", *(c for c in columns if c != "_id")]
    return ", ".join(f'"{c}"' for c in cols)


def build_window_sql(
    resource_id: str,
    where_sql: str | None,
    start_after_id: int,
    limit: int,
    columns: Sequence[str] | None = None,
) -> str:
    """SQL for one page: optional filter, keyset on `_id`, ordered, limited."""
    clauses = []
    if where_sql and where_sql.strip() and where_sql.strip() != "1=1":
        clauses.append(f"({where_sql})")
    clauses.append(f"_id > {int(start_after_id)}")
    return (
        f'SELECT {_select_list(columns)} FROM "{resource_id}" '
        f"WHERE {' AND '.join(clauses)} "
        f"ORDER BY _id "
        f"LIMIT {int(limit)}"
    )


def fetch_window(
    resource_id: str,
    where_sql: str | None = None,
    start_after_id: int = 0,
    limit: int | None = None,
    columns: Sequence[str] | None = None,
) -> list[Record]:
    """Fetch one page of rows with `_id > start_after_id`."""
    limit = limit or get_settings().sources.page_size
    sql = build_window_sql(resource_id, where_sql, start_after_id, limit, columns)
    logger.debug("Fetching %s after _id=%s", resource_id, start_after_id)
    return run_sql(sql)


def iter_pages(
    resource_id: str,
    where_sql: str | None = None,
    page_size: int | None = None,
    pause_secs: float = PAGE_PAUSE_SECS,
    columns: Sequence[str] | None = None,
) -> Iterator[list[Record]]:
    """Yield successive pages until the resource is exhausted."""
    page_size = page_size or get_settings().sources.page_size
    last_id = 0
    pages = total = 0

    while True:
        records = fetch_window(
            resource_id, where_sql, start_after_id=last_id, limit=page_size, columns=columns
        )
        if not records:
            break

        ids = [r["_id"] for r in records if isinstance(r.get("_id"), int)]
        if not ids:
            raise RuntimeError(f"Page from {resource_id} has no integer _id; cannot page further")
        next_id = max(ids)
        if next_id <= last_id:
            raise RuntimeError(f"_id did not advance past {last_id} for {resource_id}")
        last_id = next_id

        pages += 1
        total += len(records)
        logger.info("%s page %d: +%d rows (last_id=%s)", resource_id, pages, len(records), last_id)
        yield records

        if len(records) < page_size:
            break
        if pause_secs:
            time.sleep(pause_secs)

    logger.info("%s done: %d rows in %d pages", resource_id, total, pages)


def iter_records(
    resource_id: str,
    where_sql: str | None = None,
    page_size: int | None = None,
    columns: Sequence[str] | None = None,
) -> Iterator[Record]:
    """Yield every matching row, one at a time."""
    for page in iter_pages(resource_id, where_sql, page_size, columns=columns):
        yield from page


def fetch_all(
    resource_id: str,
    where_sql: str | None = None,
    page_size: int | None = None,
    columns: Sequence[str] | None = None,
) -> list[Record]:
    """All matching rows as a list. Prefer iter_records for large pulls."""
    return list(iter_records(resource_id, where_sql, page_size, columns))
