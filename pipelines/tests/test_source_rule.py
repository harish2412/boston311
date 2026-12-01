import csv
from datetime import datetime
from unittest.mock import patch

import pytest

from pipelines.src import normalize as nz
from pipelines.src import source_rule as sr

T = datetime.fromisoformat


def _mc(category, month, cases, max_ts):
    return sr.MonthCount(category, month, cases, T(max_ts))


# Trees: busy through Oct 2025, one straggler in Feb 2026.
# Housing: still in legacy at the overall cutover.
COUNTS = [
    _mc("Trees", "2025-09", 840, "2025-09-30T17:00:00"),
    _mc("Trees", "2025-10", 631, "2025-10-31T09:06:04"),
    _mc("Trees", "2026-02", 1, "2026-02-03T08:00:00"),
    _mc("Housing", "2025-10", 700, "2025-10-31T20:00:00"),
    _mc("Housing", "2026-11", 150, "2026-11-10T16:20:23.880"),
    _mc(None, "2026-11", 5, "2026-11-09T10:00:00"),
]


def _rec(source, reason, open_dt):
    return {"source_system": source, "reason": reason, "open_dt": open_dt}


# --------------------------------------------------------------------------- #
# Deriving move dates
# --------------------------------------------------------------------------- #


class TestDerive:
    def test_last_month_and_move_ts(self):
        result = {md.category: md for md in sr.derive_move_dates(COUNTS)}
        trees = result["Trees"]
        assert trees.last_legacy_month == "2025-10"
        assert trees.move_ts == T("2025-10-31T09:06:04")
        assert trees.legacy_cases == 1472
        assert trees.trimmed_months == ("2026-02",)
        assert trees.trimmed_cases == 1

    def test_category_still_active_at_cutover(self):
        result = {md.category: md for md in sr.derive_move_dates(COUNTS)}
        assert result["Housing"].move_ts == T("2026-11-10T16:20:23.880")
        assert result["Housing"].trimmed_cases == 0

    def test_default_is_overall_max_without_trimming(self):
        # Nov 2026 overall volume (155) is small next to the busiest month,
        # but the overall cutover must still be the true legacy max.
        default = sr.derive_move_dates(COUNTS)[0]
        assert default.category == sr.DEFAULT_CATEGORY
        assert default.move_ts == T("2026-11-10T16:20:23.880")
        assert default.trimmed_months == ()

    def test_null_reason_only_counts_toward_default(self):
        categories = [md.category for md in sr.derive_move_dates(COUNTS)]
        assert None not in categories
        assert categories == ["*", "Housing", "Trees"]

    def test_threshold_is_configurable(self):
        result = {md.category: md for md in sr.derive_move_dates(COUNTS, 0.0)}
        assert result["Trees"].last_legacy_month == "2026-02"

    def test_months_combined_across_resources(self):
        counts = [
            _mc("Trees", "2025-10", 10, "2025-10-05T00:00:00"),
            _mc("Trees", "2025-10", 10, "2025-10-20T00:00:00"),
        ]
        trees = sr.derive_move_dates(counts)[1]
        assert trees.legacy_cases == 20
        assert trees.move_ts == T("2025-10-20T00:00:00")

    def test_empty_input_raises(self):
        with pytest.raises(ValueError):
            sr.derive_move_dates([])

    def test_fetch_legacy_month_counts_merges_resources(self):
        pages = {
            "a": [{"reason": "Trees", "m": "2025-10", "n": 5, "mx": "2025-10-03 10:00:00.5"}],
            "b": [
                {"reason": "Trees", "m": "2025-10", "n": 7, "mx": "2025-10-09T08:00:00"},
                {"reason": None, "m": None, "n": 1, "mx": None},
            ],
        }

        def fake_run_sql(sql):
            return pages["a"] if '"a"' in sql else pages["b"]

        with patch.object(sr.fetch_data, "run_sql", side_effect=fake_run_sql) as run:
            counts = sr.fetch_legacy_month_counts(["a", "b"])
        assert counts == [_mc("Trees", "2025-10", 12, "2025-10-09T08:00:00")]
        assert "left(open_dt::text, 7)" in run.call_args_list[0][0][0]


# --------------------------------------------------------------------------- #
# Seed round trip
# --------------------------------------------------------------------------- #


def test_seed_round_trip(tmp_path):
    path = tmp_path / "moves.csv"
    sr.write_move_dates(path, sr.derive_move_dates(COUNTS))
    with open(path, encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    assert tuple(rows[0]) == sr.SEED_COLUMNS
    assert rows[2]["trimmed_months"] == "2026-02"

    loaded = sr.load_move_dates(path)
    assert loaded.default == T("2026-11-10T16:20:23.880")
    assert loaded.move_ts("Trees") == T("2025-10-31T09:06:04")
    assert loaded.move_ts("Other") == loaded.default
    assert loaded.move_ts(None) == loaded.default


def test_seed_without_default_row_raises(tmp_path):
    path = tmp_path / "moves.csv"
    path.write_text(
        "category,last_legacy_month,move_ts,legacy_cases,trimmed_months,trimmed_cases\n"
        "Trees,2025-10,2025-10-31T09:06:04,1,,0\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="'\\*'"):
        sr.load_move_dates(path)


def test_committed_seed_loads():
    loaded = sr.load_move_dates()
    assert loaded.by_category
    assert all(ts <= loaded.default for ts in loaded.by_category.values())


# Duplicate guard
# --------------------------------------------------------------------------- #


def _recs(source, reason, month, n):
    return [_rec(source, reason, f"{month}-15T10:00:00")] * n


class TestCategoryMonthTotals:
    def test_counts_both_sources(self):
        records = (
            _recs("legacy", "Code Enforcement", "2026-07", 3)
            + _recs("new", "Code Enforcement", "2026-07", 5)
            + _recs("new", None, "2026-07", 2)
            + [_rec("new", "Code Enforcement", None)]
        )
        totals = sr.category_month_totals(records)
        cell = totals[("Code Enforcement", "2026-07")]
        assert (cell.legacy, cell.new, cell.total) == (3, 5, 8)
        assert totals[(sr.NO_CATEGORY, "2026-07")].new == 2
        assert len(totals) == 2  # row without open_dt skipped

    def test_bad_source_raises(self):
        with pytest.raises(ValueError):
            sr.category_month_totals([_rec("crm", "Trees", "2026-01-01T00:00:00")])

    def test_works_on_normalized_records(self):
        lookup = nz.CategoryLookup(services={"Pruning Request": ("Tree Maint", "Trees")})
        new = nz.normalize_new(
            {"_id": 1, "service_name": "Pruning Request", "open_date": "2026-10-15T10:00:00"},
            lookup,
        )
        legacy = nz.normalize_legacy({"_id": 1, "reason": "Trees", "open_dt": "2025-10-15"})
        totals = sr.category_month_totals([new, legacy])
        assert totals[("Trees", "2026-10")].new == 1
        assert totals[("Trees", "2025-10")].legacy == 1


class TestYoyFlags:
    def test_changeover_month_with_union_is_not_flagged(self):
        # Legacy and NEW split the work: combined total in line with last year.
        totals = {
            ("Code Enforcement", "2025-07"): sr.MonthTotal(legacy=3545),
            ("Code Enforcement", "2026-07"): sr.MonthTotal(legacy=338, new=3028),
        }
        assert sr.yoy_flags(totals) == []

    def test_duplicates_are_flagged(self):
        # Same cases in both systems: combined total doubles.
        totals = {
            ("Code Enforcement", "2025-07"): sr.MonthTotal(legacy=3000),
            ("Code Enforcement", "2026-07"): sr.MonthTotal(legacy=3000, new=2900),
        }
        [flag] = sr.yoy_flags(totals)
        assert (flag.category, flag.month, flag.total, flag.baseline) == (
            "Code Enforcement",
            "2026-07",
            5900,
            3000,
        )
        assert flag.change == pytest.approx(5900 / 3000 - 1)

    @pytest.mark.parametrize("current,flagged", [(130, False), (131, True)])
    def test_threshold_is_strictly_above_30_percent(self, current, flagged):
        totals = {
            ("Trees", "2025-05"): sr.MonthTotal(legacy=100),
            ("Trees", "2026-05"): sr.MonthTotal(legacy=30, new=current - 30),
        }
        assert bool(sr.yoy_flags(totals)) is flagged

    def test_single_source_months_not_judged(self):
        # Snowy winter (legacy only) or a broader NEW category (NEW only):
        # big jumps, but no cross-system duplicates are possible.
        totals = {
            ("Street Cleaning", "2025-01"): sr.MonthTotal(legacy=2909),
            ("Street Cleaning", "2026-01"): sr.MonthTotal(legacy=8879),
            ("Animal Issues", "2025-06"): sr.MonthTotal(legacy=211),
            ("Animal Issues", "2026-06"): sr.MonthTotal(new=792),
        }
        assert sr.judged_cells(totals) == []
        assert sr.yoy_flags(totals) == []

    def test_small_or_missing_baseline_skipped(self):
        totals = {
            ("Valet", "2025-06"): sr.MonthTotal(legacy=2),
            ("Valet", "2026-06"): sr.MonthTotal(legacy=5, new=4),
            ("Trees", "2026-06"): sr.MonthTotal(legacy=1, new=900),  # no 2025-06 row
        }
        assert sr.yoy_flags(totals) == []
        assert len(sr.yoy_flags(totals, min_baseline=1)) == 1

    def test_judged_cells_returns_baseline(self):
        totals = {
            ("Graffiti", "2025-06"): sr.MonthTotal(legacy=210),
            ("Graffiti", "2026-06"): sr.MonthTotal(legacy=366, new=66),
        }
        [(category, month, cell, base)] = sr.judged_cells(totals)
        assert (category, month, cell.total, base.total) == ("Graffiti", "2026-06", 432, 210)

    def test_months_filter(self):
        totals = {
            ("Trees", "2025-05"): sr.MonthTotal(legacy=100),
            ("Trees", "2026-05"): sr.MonthTotal(legacy=1, new=500),
        }
        assert sr.yoy_flags(totals, months=["2026-06"]) == []
        assert len(sr.yoy_flags(totals, months=["2026-05"])) == 1

    def test_year_earlier(self):
        assert sr._year_earlier("2026-01") == "2025-01"
        assert sr._year_earlier("2026-12") == "2025-12"

    def test_format_flags(self):
        text = sr.format_flags([sr.Flag("Trees", "2026-05", 0, 500, 100)])
        assert "Trees" in text and "+400%" in text


class TestGuardReview:
    TOTALS = {
        # mixed, flagged (+106%)
        ("Graffiti", "2025-06"): sr.MonthTotal(legacy=210),
        ("Graffiti", "2026-06"): sr.MonthTotal(legacy=366, new=66),
        # mixed, flagged (+100%)
        ("Pothole", "2025-06"): sr.MonthTotal(legacy=100),
        ("Pothole", "2026-06"): sr.MonthTotal(legacy=100, new=100),
        # single-system, flagged (+275%) -> warning only
        ("Animal Issues", "2025-06"): sr.MonthTotal(legacy=211),
        ("Animal Issues", "2026-06"): sr.MonthTotal(new=792),
        # mixed, within threshold
        ("Code Enforcement", "2025-07"): sr.MonthTotal(legacy=3545),
        ("Code Enforcement", "2026-07"): sr.MonthTotal(legacy=338, new=3028),
    }

    def test_unreviewed_flag_fails(self):
        result = sr.evaluate_guard(self.TOTALS, reviewed={("Graffiti", "2026-06")})
        assert result.judged == 3
        assert [(f.category, f.month) for f in result.flags] == [
            ("Graffiti", "2026-06"),
            ("Pothole", "2026-06"),
        ]
        assert [(f.category, f.month) for f in result.unreviewed] == [("Pothole", "2026-06")]
        assert not result.passed

    def test_all_reviewed_passes_and_still_reports_flags(self):
        reviewed = {("Graffiti", "2026-06"), ("Pothole", "2026-06")}
        result = sr.evaluate_guard(self.TOTALS, reviewed)
        assert result.passed
        assert len(result.flags) == 2

    def test_single_system_jumps_are_warnings_only(self):
        result = sr.evaluate_guard(self.TOTALS, reviewed=set(self.TOTALS))
        assert [(f.category, f.month) for f in result.warnings] == [("Animal Issues", "2026-06")]
        assert result.passed

    def test_warnings_alone_never_fail(self):
        totals = {
            ("Animal Issues", "2025-06"): sr.MonthTotal(legacy=211),
            ("Animal Issues", "2026-06"): sr.MonthTotal(new=792),
        }
        result = sr.evaluate_guard(totals, reviewed=set())
        assert result.passed and len(result.warnings) == 1 and result.flags == []

    def test_single_system_cells(self):
        cells = sr.judged_cells(self.TOTALS, mixed=False)
        assert [(c, m) for c, m, _, _ in cells] == [("Animal Issues", "2026-06")]

    def test_format_flags_status_column(self):
        flags = sr.evaluate_guard(self.TOTALS, reviewed={("Graffiti", "2026-06")}).flags
        text = sr.format_flags(flags, reviewed={("Graffiti", "2026-06")})
        graffiti, pothole = text.splitlines()[1:]
        assert graffiti.endswith("reviewed")
        assert pothole.endswith("NEW")
        assert "status" not in sr.format_flags(flags)

    def test_load_reviewed(self, tmp_path):
        path = tmp_path / "reviewed.csv"
        path.write_text(
            'category,month,reviewed_date,note\nGraffiti,2026-06,2026-11-29,"reviewed, x"\n',
            encoding="utf-8",
        )
        assert sr.load_reviewed(path) == {("Graffiti", "2026-06")}

    def test_complete_months_drops_current_month(self):
        totals = {**self.TOTALS, ("Pothole", "2026-12"): sr.MonthTotal(legacy=0, new=999)}
        months = sr.complete_months(totals, today=datetime(2026, 12, 1))
        assert months == ["2025-06", "2025-07", "2026-06", "2026-07"]

    def test_run_guard_on_records_skips_current_month(self):
        records = [_rec("legacy", "Pothole", "2025-06-01T08:00:00")] * 100
        records += [_rec("legacy", "Pothole", "2026-06-01T08:00:00")] * 100
        records += [_rec("new", "Pothole", "2026-06-02T08:00:00")] * 100
        flagged = sr.run_guard(records, reviewed=set(), today=datetime(2026, 7, 1))
        assert [(f.category, f.month) for f in flagged.unreviewed] == [("Pothole", "2026-06")]
        partial = sr.run_guard(records, reviewed=set(), today=datetime(2026, 6, 15))
        assert partial.judged == 0 and partial.passed

    def test_guard_report(self):
        reviewed = {("Graffiti", "2026-06")}
        result = sr.evaluate_guard(self.TOTALS, reviewed)
        text = sr.guard_report(result, reviewed, reviewed_path="r.csv")
        summary = "mixed category-months judged: 3  flagged: 2  not reviewed: 1"
        assert sr.guard_summary(result) == summary
        assert text.splitlines()[0] == summary
        assert "WARNING: 1 single-system months" in text
        assert text.endswith("then add them to that file.") and "not in r.csv" in text
        passed = sr.evaluate_guard(self.TOTALS, set(self.TOTALS))
        assert sr.guard_report(passed, set(self.TOTALS)).endswith(
            "PASS: every flagged mixed month has been reviewed."
        )


def test_committed_reviewed_file():
    with open(sr.REVIEWED_PATH, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    assert tuple(rows[0]) == sr.REVIEWED_COLUMNS
    assert len(rows) == 10
    for row in rows:
        assert row["note"].startswith("reviewed, not duplicates")
        datetime.strptime(row["month"], "%Y-%m")
        datetime.strptime(row["reviewed_date"], "%Y-%m-%d")
    assert len(sr.load_reviewed()) == len(rows)
