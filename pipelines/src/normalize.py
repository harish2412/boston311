"""Map rows from each CKAN source to the canonical schema.

The canonical schema is the legacy column set (case_enquiry_id, open_dt, ...)
plus `neighborhood_detail` (the NEW system's finer neighborhood name) and
`source_system` ("legacy" or "new"). Every downstream table, feature and
model reads these names, so each source gets one adapter here:

    normalize_legacy(row)          legacy history years and legacy 2026
    normalize_new(row, lookup)     NEW SYSTEM CRM (from Aug 2025)

Fields with no counterpart in a source are NULL. Timestamps stay naive Boston
local time in both sources (checked against the live API), so they are only
reformatted, never shifted, here. The BigQuery loader converts them to UTC
with `local_to_utc` (see pipelines/src/dag_utils.py).
"""

from __future__ import annotations

import csv
import math
import struct
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from common.config import REPO_ROOT
from common.log import get_logger

logger = get_logger(__name__)

SOURCE_LEGACY = "legacy"
SOURCE_NEW = "new"

CATEGORY_LOOKUP_PATH = REPO_ROOT / "pipelines" / "sql" / "category_lookup.csv"

# Column order of the original production table (minus load metadata such as
# _ingested_at, which the loader adds), plus neighborhood_detail and source_system.
CANONICAL_COLUMNS: tuple[str, ...] = (
    "_id",
    "case_enquiry_id",
    "open_dt",
    "sla_target_dt",
    "closed_dt",
    "on_time",
    "case_status",
    "closure_reason",
    "case_title",
    "subject",
    "reason",
    "type",
    "queue",
    "department",
    "submitted_photo",
    "closed_photo",
    "location",
    "fire_district",
    "pwd_district",
    "city_council_district",
    "police_district",
    "neighborhood",
    "neighborhood_services_district",
    "ward",
    "precinct",
    "location_street_name",
    "location_zipcode",
    "latitude",
    "longitude",
    "geom_4326",
    "source",
    "neighborhood_detail",
    "source_system",
)

TIMESTAMP_COLUMNS = ("open_dt", "sla_target_dt", "closed_dt")

# Both CKAN sources write naive Boston wall clock times.
SOURCE_TZ = ZoneInfo("America/New_York")

# NEW SYSTEM case_status -> legacy Open/Closed. Every value seen on 2026-11-29.
# Only "Closed" has a close_date; all other states are still open work.
NEW_STATUS_MAP: dict[str, str] = {
    "Closed": "Closed",
    "In progress": "Open",
    "Create": "Open",
    "Submit": "Open",
    "Needs Reallocation": "Open",
    "Error": "Open",
}

Record = dict[str, Any]


# --------------------------------------------------------------------------- #
# Value helpers
# --------------------------------------------------------------------------- #


def _blank(value: Any) -> bool:
    return value is None or (isinstance(value, str) and value.strip() == "")


def _to_str(value: Any) -> str | None:
    """Text value; whole-number floats lose the trailing '.0'."""
    if _blank(value):
        return None
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value).strip()


def _to_int(value: Any) -> int | None:
    if _blank(value):
        return None
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return None


def _to_float(value: Any) -> float | None:
    if _blank(value):
        return None
    try:
        result = float(value)
    except (TypeError, ValueError):
        return None
    return result if math.isfinite(result) else None


def to_timestamp(value: Any) -> str | None:
    """ISO 8601 text, naive (Boston local), 'T' separator. Unparseable -> None."""
    if _blank(value):
        return None
    try:
        parsed = datetime.fromisoformat(str(value).strip())
    except ValueError:
        logger.warning("Unparseable timestamp %r", value)
        return None
    return parsed.isoformat()


def local_to_utc(value: str | None) -> str | None:
    """Naive Boston local ISO text -> UTC ISO text with 'Z' (for BigQuery TIMESTAMP).

    In the repeated hour when clocks fall back, the first (EDT) reading is
    used; times skipped when clocks spring forward keep the pre-change offset.
    """
    if value is None:
        return None
    local = datetime.fromisoformat(value)
    if local.tzinfo is None:
        local = local.replace(tzinfo=SOURCE_TZ)
    return local.astimezone(UTC).replace(tzinfo=None).isoformat() + "Z"


def utc_to_local(value: str | None) -> str | None:
    """Inverse of local_to_utc: UTC ISO text ('Z' or offset) -> naive Boston local ISO."""
    if value is None:
        return None
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(SOURCE_TZ).replace(tzinfo=None).isoformat()


def point_wkb_hex(latitude: Any, longitude: Any) -> str | None:
    """EWKB hex for POINT(lon lat) with SRID 4326, the format legacy geom_4326 uses."""
    lat, lon = _to_float(latitude), _to_float(longitude)
    if lat is None or lon is None:
        return None
    # little endian, type = Point | SRID flag, srid, x, y
    return struct.pack("<BIIdd", 1, 0x20000001, 4326, lon, lat).hex().upper()


def map_new_status(value: Any) -> str | None:
    if _blank(value):
        return None
    status = str(value).strip()
    if status in NEW_STATUS_MAP:
        return NEW_STATUS_MAP[status]
    logger.warning("Unknown NEW SYSTEM case_status %r, treating as Open", status)
    return "Open"


def _pwd_district(value: Any) -> str | None:
    """Legacy pads numeric districts to two digits ('02'); NEW does not ('2')."""
    text = _to_str(value)
    if text is not None and text.isdigit():
        return text.zfill(2)
    return text


def _ward(value: Any) -> str | None:
    """NEW stores 8, legacy stores 'Ward 8'."""
    number = _to_int(value)
    return f"Ward {number}" if number is not None else None


def _precinct(ward: Any, precinct: Any) -> str | None:
    """NEW stores ward 21 / precinct 7, legacy stores '2107'."""
    w, p = _to_int(ward), _to_int(precinct)
    if w is None or p is None:
        return None
    return f"{w:02d}{p:02d}"


def _join(*parts: Any) -> str | None:
    text = " ".join(s for s in (_to_str(p) for p in parts) if s)
    return text or None


# --------------------------------------------------------------------------- #
# Category lookup
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class CategoryLookup:
    """NEW labels -> legacy labels.

    services:      service_name        -> (type, reason)
    departments:   assigned_department -> (subject, department)
    neighborhoods: neighborhood        -> legacy neighborhood grouping
    """

    services: Mapping[str, tuple[str, str]] = field(default_factory=dict)
    departments: Mapping[str, tuple[str, str]] = field(default_factory=dict)
    neighborhoods: Mapping[str, str] = field(default_factory=dict)


def load_category_lookup(path: str | Path = CATEGORY_LOOKUP_PATH) -> CategoryLookup:
    """Read the seed CSV (CATEGORY_LOOKUP_PATH format)."""
    services: dict[str, tuple[str, str]] = {}
    departments: dict[str, tuple[str, str]] = {}
    neighborhoods: dict[str, str] = {}
    with open(path, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            kind, value = row["source_field"], row["new_value"]
            if kind == "service_name":
                services[value] = (row["legacy_type"], row["legacy_reason"])
            elif kind == "assigned_department":
                departments[value] = (row["legacy_subject"], row["legacy_department"])
            elif kind == "neighborhood":
                neighborhoods[value] = row["legacy_neighborhood"]
            else:
                raise ValueError(f"Unknown source_field {kind!r} in {path}")
    return CategoryLookup(services=services, departments=departments, neighborhoods=neighborhoods)


# --------------------------------------------------------------------------- #
# Adapters
# --------------------------------------------------------------------------- #


def normalize_legacy(row: Mapping[str, Any]) -> Record:
    """Legacy CKAN row -> canonical row. Same names; types made consistent across years."""
    out: Record = {col: row.get(col) for col in CANONICAL_COLUMNS}
    out["_id"] = _to_int(row.get("_id"))
    out["case_enquiry_id"] = _to_str(row.get("case_enquiry_id"))
    for col in TIMESTAMP_COLUMNS:
        out[col] = to_timestamp(row.get(col))
    for col in (
        "fire_district",
        "pwd_district",
        "city_council_district",
        "ward",
        "precinct",
        "neighborhood_services_district",
    ):
        out[col] = _to_str(row.get(col))
    out["location_zipcode"] = _to_int(row.get("location_zipcode"))
    out["latitude"] = _to_float(row.get("latitude"))
    out["longitude"] = _to_float(row.get("longitude"))
    out["geom_4326"] = _to_str(row.get("geom_4326")) or point_wkb_hex(
        out["latitude"], out["longitude"]
    )
    out["neighborhood_detail"] = None
    out["source_system"] = SOURCE_LEGACY
    return out


def normalize_new(row: Mapping[str, Any], lookup: CategoryLookup | None = None) -> Record:
    """NEW SYSTEM row -> canonical row.

    Without a lookup, type/department/neighborhood keep the NEW labels and
    reason/subject stay NULL. With a lookup, labels it knows are translated to
    legacy values. neighborhood_detail always keeps the NEW neighborhood name.
    """
    service = _to_str(row.get("service_name"))
    assigned_dept = _to_str(row.get("assigned_department"))
    neighborhood_detail = _to_str(row.get("neighborhood"))
    latitude = _to_float(row.get("latitude"))
    longitude = _to_float(row.get("longitude"))

    type_, reason = service, None
    subject, department = None, assigned_dept
    neighborhood = neighborhood_detail
    if lookup is not None:
        if service in lookup.services:
            type_, reason = lookup.services[service]
        if assigned_dept in lookup.departments:
            subject, department = lookup.departments[assigned_dept]
        if neighborhood_detail in lookup.neighborhoods:
            neighborhood = lookup.neighborhoods[neighborhood_detail]

    out: Record = {
        "_id": _to_int(row.get("_id")),
        "case_enquiry_id": _to_str(row.get("case_id")),
        "open_dt": to_timestamp(row.get("open_date")),
        "sla_target_dt": to_timestamp(row.get("target_close_date")),
        "closed_dt": to_timestamp(row.get("close_date")),
        "on_time": _to_str(row.get("on_time")),
        "case_status": map_new_status(row.get("case_status")),
        "closure_reason": _to_str(row.get("closure_reason")),
        "case_title": None,
        "subject": subject,
        "reason": reason,
        "type": type_,
        "queue": _to_str(row.get("assigned_team")),
        "department": department,
        "submitted_photo": _to_str(row.get("submitted_photo")),
        "closed_photo": _to_str(row.get("closed_photo")),
        "location": _to_str(row.get("full_address")),
        "fire_district": _to_str(row.get("fire_district")),
        "pwd_district": _pwd_district(row.get("public_works_district")),
        "city_council_district": _to_str(row.get("city_council_district")),
        "police_district": _to_str(row.get("police_district")),
        "neighborhood": neighborhood,
        "neighborhood_services_district": None,
        "ward": _ward(row.get("ward")),
        "precinct": _precinct(row.get("ward"), row.get("precinct")),
        # Legacy location_street_name includes the house number.
        "location_street_name": _join(row.get("street_number"), row.get("street_name")),
        "location_zipcode": _to_int(row.get("zip_code")),
        "latitude": latitude,
        "longitude": longitude,
        "geom_4326": point_wkb_hex(latitude, longitude),
        "source": _to_str(row.get("report_source")),
        "neighborhood_detail": neighborhood_detail,
        "source_system": SOURCE_NEW,
    }
    return out


def normalize_records(
    rows: Iterable[Mapping[str, Any]],
    source_system: str,
    lookup: CategoryLookup | None = None,
) -> Iterator[Record]:
    """Normalize a stream of rows from one source."""
    if source_system == SOURCE_LEGACY:
        for row in rows:
            yield normalize_legacy(row)
    elif source_system == SOURCE_NEW:
        for row in rows:
            yield normalize_new(row, lookup)
    else:
        raise ValueError(f"source_system must be 'legacy' or 'new', got {source_system!r}")
