"""Source rule (union) and the duplicate guard.

Boston moved 311 categories to the new CRM one group at a time (animal cases in
mid 2025, street lights and trees in late 2025, parks in early 2026, and so on
until the final cutover on 2026-11-10). Case IDs differ between the systems, so
cases cannot be deduplicated by ID.

Source rule: union. Every legacy row and every NEW row is kept. In the months a
category was changing over, both systems hold different cases (combined
monthly totals match a normal month), so dropping either side loses real work.

Duplicate guard: if the same cases were ever entered in both systems, the
combined total for that category would jump in a month where both systems
have cases. `check` compares each such mixed category-month's combined total
(legacy + NEW) with the same month a year earlier and flags months more than
YOY_THRESHOLD above it. Single-source months cannot hold cross-system
duplicates, so they are not judged.

Diagnostics: `derive` records when each category (legacy `reason`) left legacy,
in `pipelines/sql/category_move_dates.csv`. It is not used to filter rows.

    python -m pipelines.src.source_rule check    # duplicate guard, both sources
    python -m pipelines.src.source_rule derive   # rebuild the move date diagnostics
"""

from __future__ import annotations

import argparse
import csv
import sys
from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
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

# Duplicate guard: flag a category-month whose combined total is more than 30%
# above the same month a year earlier. Baselines under MIN_BASELINE_CASES are
# skipped, since small categories swing by more than 30% on their own.
YOY_THRESHOLD = 0.30
MIN_BASELINE_CASES = 50
NO_CATEGORY = "(none)"


# --------------------------------------------------------------------------- #
# Move date diagnostics
# --------------------------------------------------------------------------- #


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
    """When each category left legacy, plus '*' for the overall cutover.

    A category's move is the latest legacy open_dt in the last month it appears
    in legacy; trailing months below min_share_of_peak of its busiest month are
    treated as stragglers. The overall cutover is the plain legacy MAX(open_dt).
    """
    counts = list(counts)
    if not counts:
        raise ValueError("No legacy month counts to derive move dates from")
    by_category: dict[str, list[MonthCount]] = defaultdict(list)
    for mc in counts:
        if mc.category is not None:
            by_category[mc.category].append(mc)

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
# Duplicate guard
# --------------------------------------------------------------------------- #


@dataclass
class MonthTotal:
    """Cases for one category in one month, by source."""

    legacy: int = 0
    new: int = 0

    @property
    def total(self) -> int:
        return self.legacy + self.new

    @property
    def mixed(self) -> bool:
        """Both systems have cases, so cross-system duplicates are possible."""
        return self.legacy > 0 and self.new > 0


@dataclass(frozen=True)
class Flag:
    category: str
    month: str
    legacy: int
    new: int
    baseline: int

    @property
    def total(self) -> int:
        return self.legacy + self.new

    @property
    def change(self) -> float:
        return self.total / self.baseline - 1


def _year_earlier(month: str) -> str:
    year, mm = month.split("-")
    return f"{int(year) - 1:04d}-{mm}"


def category_month_totals(
    records: Iterable[Mapping[str, Any]],
) -> dict[tuple[str, str], MonthTotal]:
    """(category, YYYY-MM) -> MonthTotal, from canonical records of both sources.

    Category is the legacy `reason`; NEW rows get it from the category lookup.
    """
    totals: dict[tuple[str, str], MonthTotal] = defaultdict(MonthTotal)
    for rec in records:
        open_dt = rec.get("open_dt")
        if not open_dt:
            continue
        key = (rec.get("reason") or NO_CATEGORY, open_dt[:7])
        source = rec.get("source_system")
        if source == SOURCE_LEGACY:
            totals[key].legacy += 1
        elif source == SOURCE_NEW:
            totals[key].new += 1
        else:
            raise ValueError(f"Unknown source_system {source!r}")
    return dict(totals)


def judged_cells(
    totals: Mapping[tuple[str, str], MonthTotal],
    min_baseline: int = MIN_BASELINE_CASES,
    months: Iterable[str] | None = None,
) -> list[tuple[str, str, MonthTotal, MonthTotal]]:
    """(category, month, cell, year-earlier cell) for each category-month the guard judges.

    Judged = both systems have cases that month, and the same month a year
    earlier has at least `min_baseline` cases. `months` limits which months
    are considered (default: all).
    """
    wanted = set(months) if months is not None else None
    result = []
    for (category, month), cell in sorted(totals.items()):
        if not cell.mixed or (wanted is not None and month not in wanted):
            continue
        base = totals.get((category, _year_earlier(month)))
        if base is None or base.total < min_baseline:
            continue
        result.append((category, month, cell, base))
    return result


def yoy_flags(
    totals: Mapping[tuple[str, str], MonthTotal],
    threshold: float = YOY_THRESHOLD,
    min_baseline: int = MIN_BASELINE_CASES,
    months: Iterable[str] | None = None,
) -> list[Flag]:
    """Judged category-months whose combined total is more than `threshold` above a year earlier."""
    return [
        Flag(category, month, cell.legacy, cell.new, base.total)
        for category, month, cell, base in judged_cells(totals, min_baseline, months)
        if cell.total > base.total * (1 + threshold)
    ]


def format_flags(flags: Sequence[Flag]) -> str:
    lines = [
        f"{'category':40} {'month':7} {'legacy':>7} {'new':>7} {'total':>7} "
        f"{'yr_ago':>7} {'change':>7}"
    ]
    for f in flags:
        lines.append(
            f"{f.category[:40]:40} {f.month:7} {f.legacy:7d} {f.new:7d} {f.total:7d} "
            f"{f.baseline:7d} {f.change:+7.0%}"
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
    lookup = load_category_lookup(args.lookup)
    since = args.since

    new_rows = fetch_data.iter_records(
        settings.new_system_resource_id,
        f"open_date >= '{since}'",
        columns=["open_date", "service_name"],
    )
    records = list(normalize_records(new_rows, SOURCE_NEW, lookup))
    for rid in _legacy_resource_ids():
        legacy_rows = fetch_data.iter_records(
            rid, f"open_dt >= '{since}'", columns=["open_dt", "reason"]
        )
        records.extend(normalize_records(legacy_rows, SOURCE_LEGACY))

    totals = category_month_totals(records)
    # Months after the first year of data have a baseline; the current month is
    # partial, so judge only complete months up to the previous one.
    current = datetime.now().strftime("%Y-%m")
    months = sorted({m for _, m in totals if m < current})
    judged = judged_cells(totals, args.min_baseline, months)
    flags = yoy_flags(totals, args.threshold, args.min_baseline, months)
    print(
        f"rows: {len(records)}  mixed category-months judged: {len(judged)}  flagged: {len(flags)}"
    )
    if flags:
        print(format_flags(flags))
        return 1
    print(
        f"No mixed category-month more than {args.threshold:.0%} above "
        "the same month a year earlier."
    )
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)

    check = sub.add_parser("check", help="duplicate guard: combined totals vs a year earlier")
    check.add_argument("--lookup", type=Path, default=CATEGORY_LOOKUP_PATH)
    check.add_argument("--since", default="2025-01-01", help="earliest open date to fetch")
    check.add_argument("--threshold", type=float, default=YOY_THRESHOLD)
    check.add_argument("--min-baseline", type=int, default=MIN_BASELINE_CASES)
    check.set_defaults(func=cmd_check)

    derive = sub.add_parser("derive", help="rebuild the move date diagnostics from legacy data")
    derive.add_argument("--out", type=Path, default=MOVE_DATES_PATH)
    derive.add_argument("--min-share", type=float, default=MIN_SHARE_OF_PEAK)
    derive.set_defaults(func=cmd_derive)

    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
