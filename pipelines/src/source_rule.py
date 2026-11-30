"""Per-category source rule: which system is the record of truth for a case.

Boston moved 311 categories to the new CRM one group at a time (animal cases in
mid 2025, street lights and trees in late 2025, parks in early 2026, and so on
until the final cutover on 2026-11-10). Case IDs differ between the systems, so
cases cannot be deduplicated by ID. Instead each category (legacy `reason`) gets
a move timestamp:

    legacy rows   kept when open_dt <= move_ts
    NEW rows      kept when open_dt >  move_ts

move_ts is derived from the data: the latest legacy open_dt in the last month
the category appears in legacy. Trailing months with only a handful of
straggler cases (below MIN_SHARE_OF_PEAK of the category's busiest month) are
ignored so one late legacy entry cannot hide months of NEW data. Categories
that never appear in legacy (e.g. 'Other') use the overall legacy cutover
(MAX(open_dt) across legacy, no trimming), stored as category '*'.

The derived values live in the seed `pipelines/sql/category_move_dates.csv`.

    python -m pipelines.src.source_rule derive   # rebuild the seed from CKAN
    python -m pipelines.src.source_rule check    # per category/month counts, both sources
"""

from __future__ import annotations

import argparse
import csv
import sys
from collections import defaultdict
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

from common.config import REPO_ROOT, get_settings
from common.log import get_logger
from pipelines.src import fetch_data
from pipelines.src.normalize import (
    CATEGORY_LOOKUP_PATH,
    SOURCE_LEGACY,
    SOURCE_NEW,
    load_category_lookup,
    normalize_records,
    to_timestamp,
)

logger = get_logger(__name__)

MOVE_DATES_PATH = REPO_ROOT / "pipelines" / "sql" / "category_move_dates.csv"
DEFAULT_CATEGORY = "*"
MIN_SHARE_OF_PEAK = 0.02
SEED_COLUMNS = (
    "category",
    "last_legacy_month",
    "move_ts",
    "legacy_cases",
    "trimmed_months",
    "trimmed_cases",
)

Record = dict[str, Any]


@dataclass(frozen=True)
class MonthCount:
    """Legacy cases for one category in one month (YYYY-MM)."""

    category: str | None
    month: str
    cases: int
    max_open_dt: datetime


@dataclass(frozen=True)
class MoveDate:
    category: str
    last_legacy_month: str
    move_ts: datetime
    legacy_cases: int
    trimmed_months: tuple[str, ...] = ()
    trimmed_cases: int = 0


@dataclass(frozen=True)
class MoveDates:
    by_category: Mapping[str, datetime]
    default: datetime

    def move_ts(self, category: str | None) -> datetime:
        if category is None:
            return self.default
        return self.by_category.get(category, self.default)


# --------------------------------------------------------------------------- #
# Deriving move dates
# --------------------------------------------------------------------------- #


def _move_date(category: str, months: Sequence[MonthCount], min_share: float) -> MoveDate:
    by_month: dict[str, list[MonthCount]] = defaultdict(list)
    for mc in months:
        by_month[mc.month].append(mc)
    totals = {m: sum(x.cases for x in rows) for m, rows in by_month.items()}
    peak = max(totals.values())
    significant = [m for m, n in totals.items() if n >= peak * min_share]
    last = max(significant)
    trimmed = tuple(sorted(m for m in totals if m > last))
    return MoveDate(
        category=category,
        last_legacy_month=last,
        move_ts=max(x.max_open_dt for x in by_month[last]),
        legacy_cases=sum(totals.values()),
        trimmed_months=trimmed,
        trimmed_cases=sum(totals[m] for m in trimmed),
    )


def derive_move_dates(
    counts: Iterable[MonthCount], min_share_of_peak: float = MIN_SHARE_OF_PEAK
) -> list[MoveDate]:
    """One MoveDate per legacy category, plus '*' for the overall cutover."""
    counts = list(counts)
    if not counts:
        raise ValueError("No legacy month counts to derive move dates from")
    by_category: dict[str, list[MonthCount]] = defaultdict(list)
    for mc in counts:
        if mc.category is not None:
            by_category[mc.category].append(mc)

    # The overall cutover is the plain legacy MAX(open_dt): no straggler trimming,
    # since the final weeks before the cutover are low volume but genuine.
    result = [_move_date(DEFAULT_CATEGORY, counts, 0.0)]
    for category in sorted(by_category):
        result.append(_move_date(category, by_category[category], min_share_of_peak))
    return result


def fetch_legacy_month_counts(resource_ids: Sequence[str]) -> list[MonthCount]:
    """Cases per reason per month, with the latest open_dt, across legacy resources."""
    merged: dict[tuple[str | None, str], tuple[int, datetime]] = {}
    for rid in resource_ids:
        # open_dt is text in some years, so cast before slicing.
        sql = (
            f"SELECT reason, left(open_dt::text, 7) AS m, COUNT(*) AS n, "
            f'MAX(open_dt::text) AS mx FROM "{rid}" '
            f"WHERE open_dt IS NOT NULL GROUP BY 1, 2"
        )
        for row in fetch_data.run_sql(sql):
            ts = to_timestamp(row["mx"])
            if ts is None or not row["m"]:
                continue
            key = (row["reason"], row["m"])
            n, mx = merged.get(key, (0, datetime.min))
            merged[key] = (n + int(row["n"]), max(mx, datetime.fromisoformat(ts)))
    return [MonthCount(c, m, n, mx) for (c, m), (n, mx) in merged.items()]


# --------------------------------------------------------------------------- #
# Seed file
# --------------------------------------------------------------------------- #


def write_move_dates(path: str | Path, move_dates: Iterable[MoveDate]) -> None:
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(SEED_COLUMNS)
        for md in move_dates:
            w.writerow(
                [
                    md.category,
                    md.last_legacy_month,
                    md.move_ts.isoformat(),
                    md.legacy_cases,
                    " ".join(md.trimmed_months),
                    md.trimmed_cases,
                ]
            )


def load_move_dates(path: str | Path = MOVE_DATES_PATH) -> MoveDates:
    by_category: dict[str, datetime] = {}
    default: datetime | None = None
    with open(path, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            ts = datetime.fromisoformat(row["move_ts"])
            if row["category"] == DEFAULT_CATEGORY:
                default = ts
            else:
                by_category[row["category"]] = ts
    if default is None:
        raise ValueError(f"{path} has no '{DEFAULT_CATEGORY}' row for the overall cutover")
    return MoveDates(by_category=by_category, default=default)


# --------------------------------------------------------------------------- #
# Applying the rule
# --------------------------------------------------------------------------- #


def _open_dt(record: Mapping[str, Any]) -> datetime | None:
    value = record.get("open_dt")
    return datetime.fromisoformat(value) if value else None


def keep_record(record: Mapping[str, Any], move_dates: MoveDates) -> bool:
    """True if this canonical record comes from the system of record for its category."""
    opened = _open_dt(record)
    if opened is None:
        return True  # cannot place it in time; nothing to compare against
    cut = move_dates.move_ts(record.get("reason"))
    source = record.get("source_system")
    if source == SOURCE_LEGACY:
        return opened <= cut
    if source == SOURCE_NEW:
        return opened > cut
    raise ValueError(f"Unknown source_system {source!r}")


def apply_source_rule(
    records: Iterable[Mapping[str, Any]], move_dates: MoveDates
) -> Iterator[Mapping[str, Any]]:
    for record in records:
        if keep_record(record, move_dates):
            yield record


# --------------------------------------------------------------------------- #
# Double counting check
# --------------------------------------------------------------------------- #


@dataclass
class Cell:
    """Counts for one category in one month, before and after the rule."""

    legacy_raw: int = 0
    new_raw: int = 0
    legacy_kept: int = 0
    new_kept: int = 0
    legacy_kept_last: datetime | None = None
    new_kept_first: datetime | None = None

    @property
    def total_kept(self) -> int:
        return self.legacy_kept + self.new_kept

    @property
    def double_counted(self) -> bool:
        """Both sources kept cases for the same category over overlapping time."""
        if not (self.legacy_kept and self.new_kept):
            return False
        return self.legacy_kept_last >= self.new_kept_first


def category_month_table(
    records: Iterable[Mapping[str, Any]], move_dates: MoveDates
) -> dict[tuple[str, str], Cell]:
    """(category, YYYY-MM) -> Cell, from canonical records of both sources."""
    table: dict[tuple[str, str], Cell] = defaultdict(Cell)
    for rec in records:
        opened = _open_dt(rec)
        if opened is None:
            continue
        category = rec.get("reason") or "(none)"
        cell = table[(category, opened.strftime("%Y-%m"))]
        kept = keep_record(rec, move_dates)
        if rec["source_system"] == SOURCE_LEGACY:
            cell.legacy_raw += 1
            if kept:
                cell.legacy_kept += 1
                if cell.legacy_kept_last is None or opened > cell.legacy_kept_last:
                    cell.legacy_kept_last = opened
        else:
            cell.new_raw += 1
            if kept:
                cell.new_kept += 1
                if cell.new_kept_first is None or opened < cell.new_kept_first:
                    cell.new_kept_first = opened
    return dict(table)


def find_double_counting(table: Mapping[tuple[str, str], Cell]) -> list[tuple[str, str]]:
    return sorted(key for key, cell in table.items() if cell.double_counted)


def format_table(table: Mapping[tuple[str, str], Cell], only_overlap: bool = True) -> str:
    """Text report. By default only months where both sources had raw cases."""
    lines = [
        f"{'category':40} {'month':7} {'leg_raw':>7} {'new_raw':>7} "
        f"{'leg_kept':>8} {'new_kept':>8} {'total':>6}  double"
    ]
    for (category, month), c in sorted(table.items()):
        if only_overlap and not (c.legacy_raw and c.new_raw):
            continue
        lines.append(
            f"{category[:40]:40} {month:7} {c.legacy_raw:7d} {c.new_raw:7d} "
            f"{c.legacy_kept:8d} {c.new_kept:8d} {c.total_kept:6d}  "
            f"{'YES' if c.double_counted else 'no'}"
        )
    return "\n".join(lines)


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #


def _legacy_resource_ids() -> list[str]:
    s = get_settings().sources
    return [*s.history_resource_ids, s.legacy_2026_resource_id]


def cmd_derive(args: argparse.Namespace) -> int:
    counts = fetch_legacy_month_counts(_legacy_resource_ids())
    move_dates = derive_move_dates(counts, args.min_share)
    write_move_dates(args.out, move_dates)
    for md in move_dates:
        trimmed = f"  (ignored {md.trimmed_cases} in {' '.join(md.trimmed_months)})"
        logger.info(
            "%-40s last=%s move_ts=%s%s",
            md.category,
            md.last_legacy_month,
            md.move_ts.isoformat(),
            trimmed if md.trimmed_cases else "",
        )
    logger.info("Wrote %d move dates to %s", len(move_dates), args.out)
    return 0


def cmd_check(args: argparse.Namespace) -> int:
    settings = get_settings().sources
    move_dates = load_move_dates(args.move_dates)
    lookup = load_category_lookup(args.lookup)
    since = args.since

    new_rows = fetch_data.iter_records(
        settings.new_system_resource_id,
        f"open_date >= '{since}'",
        columns=["open_date", "service_name"],
    )
    records: list[Record] = list(normalize_records(new_rows, SOURCE_NEW, lookup))
    for rid in _legacy_resource_ids():
        legacy_rows = fetch_data.iter_records(
            rid, f"open_dt >= '{since}'", columns=["open_dt", "reason"]
        )
        records.extend(normalize_records(legacy_rows, SOURCE_LEGACY))

    table = category_month_table(records, move_dates)
    print(format_table(table, only_overlap=not args.all))
    dropped_legacy = sum(c.legacy_raw - c.legacy_kept for c in table.values())
    dropped_new = sum(c.new_raw - c.new_kept for c in table.values())
    print(f"\nrows: {len(records)}  dropped legacy: {dropped_legacy}  dropped new: {dropped_new}")
    doubles = find_double_counting(table)
    if doubles:
        print(f"DOUBLE COUNTING in {len(doubles)} category-months: {doubles}")
        return 1
    print("No double counting: every category-month has one source per time span.")
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)

    derive = sub.add_parser("derive", help="rebuild the move date seed from legacy data")
    derive.add_argument("--out", type=Path, default=MOVE_DATES_PATH)
    derive.add_argument("--min-share", type=float, default=MIN_SHARE_OF_PEAK)
    derive.set_defaults(func=cmd_derive)

    check = sub.add_parser("check", help="count cases per category per month, both sources")
    check.add_argument("--move-dates", type=Path, default=MOVE_DATES_PATH)
    check.add_argument("--lookup", type=Path, default=CATEGORY_LOOKUP_PATH)
    check.add_argument("--since", default="2025-07-01", help="earliest open date to fetch")
    check.add_argument("--all", action="store_true", help="show every month, not only overlaps")
    check.set_defaults(func=cmd_check)

    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
