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


@pytest.fixture
def move_dates():
    return sr.MoveDates(
        by_category={"Trees": T("2025-10-31T09:06:04"), "Housing": T("2026-11-10T16:20:23.88")},
        default=T("2026-11-10T16:20:23.88"),
    )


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


# --------------------------------------------------------------------------- #
# Applying the rule
# --------------------------------------------------------------------------- #


class TestKeepRecord:
    @pytest.mark.parametrize(
        "source,open_dt,kept",
        [
            ("legacy", "2025-10-20T00:00:00", True),
            ("legacy", "2025-10-31T09:06:04", True),  # boundary belongs to legacy
            ("legacy", "2026-02-03T08:00:00", False),  # straggler after the move
            ("new", "2025-10-31T09:06:04", False),
            ("new", "2025-10-31T09:06:05", True),
            ("new", "2025-09-01T00:00:00", False),  # NEW before the move
        ],
    )
    def test_trees(self, move_dates, source, open_dt, kept):
        assert sr.keep_record(_rec(source, "Trees", open_dt), move_dates) is kept

    def test_unknown_category_uses_default(self, move_dates):
        assert sr.keep_record(_rec("new", "Other", "2026-11-10T16:20:24"), move_dates)
        assert not sr.keep_record(_rec("new", "Other", "2026-11-10T16:00:00"), move_dates)
        assert not sr.keep_record(_rec("new", None, "2026-11-01T00:00:00"), move_dates)

    def test_missing_open_dt_kept(self, move_dates):
        assert sr.keep_record(_rec("new", "Trees", None), move_dates)

    def test_bad_source_raises(self, move_dates):
        with pytest.raises(ValueError):
            sr.keep_record(_rec("crm", "Trees", "2025-01-01T00:00:00"), move_dates)

    def test_apply_source_rule_filters(self, move_dates):
        records = [
            _rec("legacy", "Trees", "2025-10-01T00:00:00"),
            _rec("new", "Trees", "2025-10-01T00:00:00"),
            _rec("new", "Trees", "2025-11-01T00:00:00"),
        ]
        kept = list(sr.apply_source_rule(records, move_dates))
        assert kept == [records[0], records[2]]

    def test_works_on_normalized_records(self, move_dates):
        lookup = nz.CategoryLookup(services={"Pruning Request": ("Tree Maint", "Trees")})
        new = nz.normalize_new(
            {"_id": 1, "service_name": "Pruning Request", "open_date": "2025-10-15T10:00:00"},
            lookup,
        )
        legacy = nz.normalize_legacy({"_id": 1, "reason": "Trees", "open_dt": "2025-10-15"})
        assert not sr.keep_record(new, move_dates)
        assert sr.keep_record(legacy, move_dates)


# --------------------------------------------------------------------------- #
# Double counting check
# --------------------------------------------------------------------------- #


class TestCategoryMonthTable:
    RECORDS = [
        _rec("legacy", "Trees", "2025-10-02T00:00:00"),
        _rec("legacy", "Trees", "2025-10-30T00:00:00"),
        _rec("new", "Trees", "2025-10-15T00:00:00"),  # before move: dropped
        _rec("new", "Trees", "2025-10-31T12:00:00"),  # after move: kept
        _rec("new", "Trees", "2025-11-03T00:00:00"),
        _rec("legacy", "Trees", "2026-02-03T08:00:00"),  # straggler: dropped
        _rec("legacy", None, "2025-10-03T00:00:00"),
    ]

    def test_counts(self, move_dates):
        table = sr.category_month_table(self.RECORDS, move_dates)
        oct_ = table[("Trees", "2025-10")]
        assert (oct_.legacy_raw, oct_.new_raw) == (2, 2)
        assert (oct_.legacy_kept, oct_.new_kept) == (2, 1)
        assert oct_.total_kept == 3
        assert table[("Trees", "2026-02")].legacy_kept == 0
        assert table[("(none)", "2025-10")].legacy_kept == 1

    def test_rule_leaves_no_double_counting(self, move_dates):
        table = sr.category_month_table(self.RECORDS, move_dates)
        assert sr.find_double_counting(table) == []

    def test_detects_double_counting_when_both_sources_kept(self, move_dates):
        # Without the rule (keep everything) both systems cover the same span.
        records = [
            _rec("legacy", "Trees", "2025-10-20T00:00:00"),
            _rec("new", "Trees", "2025-10-10T00:00:00"),
        ]
        with patch.object(sr, "keep_record", return_value=True):
            table = sr.category_month_table(records, move_dates)
        assert sr.find_double_counting(table) == [("Trees", "2025-10")]

    def test_format_table_only_overlap(self, move_dates):
        table = sr.category_month_table(self.RECORDS, move_dates)
        text = sr.format_table(table)
        assert "2025-10" in text
        assert "2025-11" not in text
        assert "2025-11" in sr.format_table(table, only_overlap=False)
