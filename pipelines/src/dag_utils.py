"""Task code shared by the daily and weekly ingestion DAGs.

Kept free of Airflow imports so it can be tested without an Airflow install;
the DAG files in pipelines/dags only wire these functions into operators.

Flow (both DAGs):
    CKAN sources -> normalize to the canonical schema -> local JSONL
    -> GCS -> BigQuery staging (explicit schema) -> production

    daily:  last N days (B311_DAILY_LOOKBACK_DAYS) of legacy 2026 and NEW SYSTEM,
            MERGE into production on case_enquiry_id
    weekly: every row of the history years, legacy 2026 and NEW SYSTEM,
            ROW_NUMBER dedup on case_enquiry_id, then truncate and reload
            production; the duplicate guard runs on the same file
"""

from __future__ import annotations

import html
import json
import os
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from common.config import Settings, get_settings
from common.log import get_logger
from pipelines.src import fetch_data, source_rule
from pipelines.src.email_alerts import send_email
from pipelines.src.normalize import (
    CANONICAL_COLUMNS,
    SOURCE_LEGACY,
    SOURCE_NEW,
    TIMESTAMP_COLUMNS,
    load_category_lookup,
    local_to_utc,
    normalize_records,
    utc_to_local,
)

logger = get_logger(__name__)

INGESTED_AT = "_ingested_at"
TARGET_COLUMNS: tuple[str, ...] = (*CANONICAL_COLUMNS, INGESTED_AT)

# BigQuery types for the production and staging tables. Same types as the
# original table, except case_enquiry_id (STRING: NEW ids look like
# BCS-00240446) and the two added columns. CKAN's _full_text search column is
# not kept: nothing downstream reads it.
#
# open_dt, sla_target_dt and closed_dt are Boston wall clock times in the
# sources; they are converted to true UTC before loading (the original loaded
# them as if they were UTC). Local hour or date downstream must say so:
#   EXTRACT(HOUR FROM open_dt AT TIME ZONE "America/New_York"),
#   DATE(open_dt, "America/New_York").
_INT_COLUMNS = {"_id", "location_zipcode"}
_FLOAT_COLUMNS = {"latitude", "longitude"}
_TIMESTAMP_COLUMNS = {"open_dt", "sla_target_dt", "closed_dt", INGESTED_AT}


def _bq_type(column: str) -> str:
    if column in _INT_COLUMNS:
        return "INT64"
    if column in _FLOAT_COLUMNS:
        return "FLOAT64"
    if column in _TIMESTAMP_COLUMNS:
        return "TIMESTAMP"
    return "STRING"


TARGET_SCHEMA: tuple[tuple[str, str], ...] = tuple((c, _bq_type(c)) for c in TARGET_COLUMNS)

# Airflow pool with one slot, used by the tasks that write production (daily
# MERGE, weekly TRUNCATE + INSERT) so they never run at the same time. Created
# by airflow-init in infra/docker-compose.airflow.yml; create it by hand on Composer.
PRODUCTION_POOL = "boston311_production"

# Duplicate guard window, the same as `source_rule check`.
GUARD_SINCE = "2025-01-01"


# --------------------------------------------------------------------------- #
# Sources and the local JSONL file
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class SourceSpec:
    resource_id: str
    source_system: str  # SOURCE_LEGACY or SOURCE_NEW
    where_sql: str | None = None


def get_recent_iso(days: int = 28, now: datetime | None = None) -> str:
    """Midnight UTC `days` ago, e.g. '2026-11-03T00:00:00Z' (CKAN filter value)."""
    d = ((now or datetime.now(UTC)) - timedelta(days=days)).date().isoformat()
    return f"{d}T00:00:00Z"


def utc_now_iso() -> str:
    return datetime.now(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def daily_sources(
    settings: Settings | None = None, now: datetime | None = None
) -> list[SourceSpec]:
    """Recent window of legacy 2026 and NEW SYSTEM.

    Legacy 2026 stopped taking new cases at the cutover, so once the window
    has moved past it this source returns no rows (one cheap CKAN call).
    """
    s = (settings or get_settings()).sources
    since = get_recent_iso(s.daily_lookback_days, now)
    return [
        SourceSpec(s.legacy_2026_resource_id, SOURCE_LEGACY, f"open_dt >= '{since}'"),
        SourceSpec(s.new_system_resource_id, SOURCE_NEW, f"open_date >= '{since}'"),
    ]


def weekly_sources(settings: Settings | None = None) -> list[SourceSpec]:
    """Every row of the history years, legacy 2026 and NEW SYSTEM."""
    s = (settings or get_settings()).sources
    return [
        *(SourceSpec(rid, SOURCE_LEGACY) for rid in s.history_resource_ids),
        SourceSpec(s.legacy_2026_resource_id, SOURCE_LEGACY),
        SourceSpec(s.new_system_resource_id, SOURCE_NEW),
    ]


def to_load_row(record: dict[str, Any], ingested_at: str) -> dict[str, Any]:
    """Canonical record -> load row: local timestamps to UTC, plus _ingested_at."""
    row = dict(record)
    for col in TIMESTAMP_COLUMNS:
        row[col] = local_to_utc(row.get(col))
    row[INGESTED_AT] = ingested_at
    return row


def write_sources_jsonl(
    path: str | Path,
    sources: Sequence[SourceSpec],
    ingested_at: str | None = None,
) -> int:
    """Fetch, normalize and write every source to one JSONL file. Returns rows written."""
    ingested_at = ingested_at or utc_now_iso()
    lookup = load_category_lookup()
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    logger.info("Writing %s (_ingested_at=%s)", path, ingested_at)

    total = 0
    with open(path, "w", encoding="utf-8") as f:
        for spec in sources:
            rows = fetch_data.iter_records(spec.resource_id, spec.where_sql)
            count = 0
            for rec in normalize_records(rows, spec.source_system, lookup):
                f.write(json.dumps(to_load_row(rec, ingested_at), ensure_ascii=False) + "\n")
                count += 1
            logger.info(
                "%s (%s, where %s): %d rows",
                spec.resource_id,
                spec.source_system,
                spec.where_sql or "none",
                count,
            )
            total += count
    logger.info("Done. Wrote %d rows to %s", total, path)
    return total


def fetch_daily(path: str | Path) -> int:
    return write_sources_jsonl(path, daily_sources())


def fetch_weekly(path: str | Path) -> int:
    return write_sources_jsonl(path, weekly_sources())


def file_has_rows(path: str | Path) -> bool:
    """True if the file exists and is not empty (gate for the load tasks)."""
    ok = os.path.exists(path) and os.path.getsize(path) > 0
    if not ok:
        logger.info("No rows at %s; skipping the load", path)
    return ok


def remove_local_file(path: str | Path) -> bool:
    """Delete the run's local JSONL file. Returns True if a file was removed."""
    try:
        os.remove(path)
    except FileNotFoundError:
        logger.info("Nothing to clean up at %s", path)
        return False
    logger.info("Removed %s", path)
    return True


def iter_jsonl(path: str | Path) -> Iterator[dict[str, Any]]:
    with open(path, encoding="utf-8") as f:
        for line in f:
            if line.strip():
                yield json.loads(line)


# --------------------------------------------------------------------------- #
# BigQuery
# --------------------------------------------------------------------------- #


def schema_fields() -> list[dict[str, str]]:
    """Load job schema for the staging tables."""
    return [{"name": c, "type": t, "mode": "NULLABLE"} for c, t in TARGET_SCHEMA]


def create_target_sql(target_fqn: str) -> str:
    cols = ",\n      ".join(f"{c} {t}" for c, t in TARGET_SCHEMA)
    return f"""
    CREATE TABLE IF NOT EXISTS `{target_fqn}`
    (
      {cols}
    )
    PARTITION BY DATE({INGESTED_AT})
    """


def _dedup_select(staging_fqn: str) -> str:
    return f"""SELECT *
      FROM `{staging_fqn}`
      WHERE case_enquiry_id IS NOT NULL
      QUALIFY ROW_NUMBER()
             OVER (PARTITION BY case_enquiry_id ORDER BY {INGESTED_AT} DESC) = 1"""


def merge_sql(staging_fqn: str, target_fqn: str, columns: Sequence[str] = TARGET_COLUMNS) -> str:
    """Daily: upsert the latest staging row per case_enquiry_id into production."""
    sets = ",\n        ".join(
        f"{c} = S.{c}" for c in columns if c not in ("case_enquiry_id", "_id")
    )
    cols = ", ".join(columns)
    scols = ", ".join(f"S.{c}" for c in columns)
    return f"""
    MERGE `{target_fqn}` T
    USING (
      {_dedup_select(staging_fqn)}
    ) S
    ON T.case_enquiry_id = S.case_enquiry_id
    WHEN MATCHED AND (T.{INGESTED_AT} IS NULL OR S.{INGESTED_AT} >= T.{INGESTED_AT}) THEN
      UPDATE SET
        {sets}
    WHEN NOT MATCHED THEN
      INSERT ({cols})
      VALUES ({scols});
    """


def overwrite_sql(
    staging_fqn: str, target_fqn: str, columns: Sequence[str] = TARGET_COLUMNS
) -> str:
    """Weekly: dedup staging on case_enquiry_id, then replace production's rows."""
    cols = ", ".join(columns)
    return f"""
    CREATE OR REPLACE TEMP TABLE _dedup AS
    {_dedup_select(staging_fqn)};

    TRUNCATE TABLE `{target_fqn}`;

    INSERT INTO `{target_fqn}` ({cols})
    SELECT {cols}
    FROM _dedup;
    """


# --------------------------------------------------------------------------- #
# Duplicate guard (weekly)
# --------------------------------------------------------------------------- #


class DuplicateGuardError(RuntimeError):
    """Flagged mixed category-months that are not in guard_reviewed.csv."""


def guard_records(path: str | Path, since: str = GUARD_SINCE) -> Iterator[dict[str, Any]]:
    """Rows of the weekly file opened on or after `since` (the CLI's window).

    The file holds UTC times; open_dt goes back to Boston local time so the
    guard counts the same months as `source_rule check`.
    """
    for rec in iter_jsonl(path):
        rec["open_dt"] = utc_to_local(rec.get("open_dt"))
        if (rec["open_dt"] or "") >= since:
            yield rec


def check_duplicates(
    path: str | Path,
    reviewed_path: str | Path = source_rule.REVIEWED_PATH,
    today: datetime | None = None,
) -> str:
    """Run the duplicate guard on the weekly file.

    Unreviewed flags send an alert email and raise DuplicateGuardError, so the
    task fails and shows up in the UI. The full report is logged once; the
    return value and the error message are the one-line summary, so the task
    log does not repeat the report.
    """
    reviewed = source_rule.load_reviewed(reviewed_path)
    result = source_rule.run_guard(guard_records(path), reviewed, today=today)
    report = source_rule.guard_report(result, reviewed, reviewed_path=reviewed_path)
    logger.info("Duplicate guard:\n%s", report)
    summary = source_rule.guard_summary(result)
    if result.passed:
        return summary

    send_email(
        f"Duplicate guard: {len(result.unreviewed)} unreviewed flags",
        f"<h3>Duplicate guard flagged mixed category-months</h3><pre>{html.escape(report)}</pre>",
    )
    raise DuplicateGuardError(f"{summary}. See the report above or the alert email.")
