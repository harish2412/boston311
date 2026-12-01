import json
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from pipelines.src import dag_utils as du
from pipelines.src import source_rule as sr
from pipelines.src.normalize import CANONICAL_COLUMNS

SOURCES = SimpleNamespace(
    history_resource_ids=("hist-2025",),
    legacy_2026_resource_id="legacy-2026",
    new_system_resource_id="new-system",
    daily_lookback_days=28,
)
SETTINGS = SimpleNamespace(sources=SOURCES)
NOW = datetime(2026, 12, 1, 15, 30, tzinfo=UTC)

LEGACY_ROW = {
    "_id": 7,
    "case_enquiry_id": 101005000123,
    "open_dt": "2026-11-05 08:00:00",
    "reason": "Street Cleaning",
    "type": "Requests for Street Cleaning",
    "case_status": "Open",
    "latitude": 42.35,
    "longitude": -71.06,
    "_full_text": "'street':1",
}
NEW_ROW = {
    "_id": 7,
    "case_id": "BCS-00240446",
    "open_date": "2026-11-20T09:00:00",
    "service_name": "Pothole",
    "case_status": "In progress",
    "ward": 21,
    "precinct": 7,
}


# --------------------------------------------------------------------------- #
# Sources and JSONL
# --------------------------------------------------------------------------- #


class TestGetRecentIso:
    def test_format(self):
        assert du.get_recent_iso(28, NOW) == "2026-11-03T00:00:00Z"

    def test_default_now(self):
        result = du.get_recent_iso(1)
        assert result.endswith("T00:00:00Z") and len(result) == 20


def test_utc_now_iso_format():
    value = du.utc_now_iso()
    assert value.endswith("Z") and "." not in value
    datetime.fromisoformat(value.replace("Z", "+00:00"))


class TestSources:
    def test_daily_uses_each_sources_date_column(self):
        legacy, new = du.daily_sources(SETTINGS, NOW)
        assert legacy == du.SourceSpec("legacy-2026", "legacy", "open_dt >= '2026-11-03T00:00:00Z'")
        assert new == du.SourceSpec("new-system", "new", "open_date >= '2026-11-03T00:00:00Z'")

    def test_daily_lookback_from_settings(self):
        settings = SimpleNamespace(
            sources=SimpleNamespace(**{**vars(SOURCES), "daily_lookback_days": 7})
        )
        assert "2026-11-24" in du.daily_sources(settings, NOW)[1].where_sql

    def test_weekly_is_every_row_of_every_source(self):
        specs = du.weekly_sources(SETTINGS)
        assert [(s.resource_id, s.source_system) for s in specs] == [
            ("hist-2025", "legacy"),
            ("legacy-2026", "legacy"),
            ("new-system", "new"),
        ]
        assert all(s.where_sql is None for s in specs)


def _fake_iter_records(resource_id, where_sql=None, *args, **kwargs):
    return iter({"legacy-2026": [LEGACY_ROW], "new-system": [NEW_ROW]}[resource_id])


class TestWriteSourcesJsonl:
    def _write(self, path):
        specs = [
            du.SourceSpec("legacy-2026", "legacy", "open_dt >= 'x'"),
            du.SourceSpec("new-system", "new", "open_date >= 'x'"),
        ]
        with patch.object(du.fetch_data, "iter_records", side_effect=_fake_iter_records) as m:
            count = du.write_sources_jsonl(path, specs, ingested_at="2026-12-01T10:00:00Z")
        return count, m

    def test_writes_normalized_rows_from_every_source(self, tmp_path):
        path = tmp_path / "sub" / "out.jsonl"
        count, mock = self._write(path)
        assert count == 2
        assert [c.args for c in mock.call_args_list] == [
            ("legacy-2026", "open_dt >= 'x'"),
            ("new-system", "open_date >= 'x'"),
        ]
        rows = list(du.iter_jsonl(path))
        assert [r["source_system"] for r in rows] == ["legacy", "new"]
        assert [r["case_enquiry_id"] for r in rows] == ["101005000123", "BCS-00240446"]

    def test_rows_have_exactly_the_target_columns(self, tmp_path):
        path = tmp_path / "out.jsonl"
        self._write(path)
        for row in du.iter_jsonl(path):
            assert tuple(row) == du.TARGET_COLUMNS
            assert row["_ingested_at"] == "2026-12-01T10:00:00Z"
            assert "_full_text" not in row

    def test_timestamps_are_loaded_as_utc(self, tmp_path):
        path = tmp_path / "out.jsonl"
        self._write(path)
        legacy, new = du.iter_jsonl(path)
        assert legacy["open_dt"] == "2026-11-05T13:00:00Z"  # 08:00 EST
        assert new["open_dt"] == "2026-11-20T14:00:00Z"  # 09:00 EST
        assert legacy["closed_dt"] is None

    def test_to_load_row_does_not_change_the_record(self):
        rec = {c: None for c in CANONICAL_COLUMNS} | {"open_dt": "2026-07-01T08:00:00"}
        row = du.to_load_row(rec, "2026-12-01T10:00:00Z")
        assert row["open_dt"] == "2026-07-01T12:00:00Z"
        assert rec["open_dt"] == "2026-07-01T08:00:00"

    def test_new_rows_go_through_the_category_lookup(self, tmp_path):
        path = tmp_path / "out.jsonl"
        self._write(path)
        new = list(du.iter_jsonl(path))[1]
        assert new["case_status"] == "Open"
        assert new["reason"] is not None  # Pothole is in the lookup
        assert new["precinct"] == "2107"

    def test_empty_sources_write_empty_file(self, tmp_path):
        path = tmp_path / "out.jsonl"
        with patch.object(du.fetch_data, "iter_records", return_value=iter([])):
            assert du.write_sources_jsonl(path, [du.SourceSpec("x", "legacy")]) == 0
        assert path.exists()
        assert not du.file_has_rows(path)


class TestRemoveLocalFile:
    def test_removes_file(self, tmp_path):
        path = tmp_path / "a.jsonl"
        path.write_text("{}\n", encoding="utf-8")
        assert du.remove_local_file(path)
        assert not path.exists()

    def test_missing_file_is_fine(self, tmp_path):
        assert not du.remove_local_file(tmp_path / "nope.jsonl")


class TestFileHasRows:
    def test_missing(self, tmp_path):
        assert not du.file_has_rows(tmp_path / "nope.jsonl")

    def test_non_empty(self, tmp_path):
        path = tmp_path / "a.jsonl"
        path.write_text('{"a": 1}\n', encoding="utf-8")
        assert du.file_has_rows(path)


# --------------------------------------------------------------------------- #
# BigQuery
# --------------------------------------------------------------------------- #


def test_compose_creates_the_production_pool_with_one_slot():
    from common.config import REPO_ROOT

    compose = (REPO_ROOT / "infra" / "docker-compose.airflow.yml").read_text(encoding="utf-8")
    assert f"airflow pools set {du.PRODUCTION_POOL} 1 " in " ".join(compose.split())


class TestSchema:
    def test_columns_are_canonical_plus_ingested_at(self):
        assert (*CANONICAL_COLUMNS, "_ingested_at") == du.TARGET_COLUMNS

    def test_types(self):
        types = dict(du.TARGET_SCHEMA)
        assert types["case_enquiry_id"] == "STRING"
        assert types["_id"] == "INT64"
        assert types["location_zipcode"] == "INT64"
        assert types["latitude"] == types["longitude"] == "FLOAT64"
        for col in ("open_dt", "sla_target_dt", "closed_dt", "_ingested_at"):
            assert types[col] == "TIMESTAMP"
        assert types["precinct"] == "STRING"
        assert types["source_system"] == types["neighborhood_detail"] == "STRING"

    def test_schema_fields(self):
        fields = du.schema_fields()
        assert [f["name"] for f in fields] == list(du.TARGET_COLUMNS)
        assert all(f["mode"] == "NULLABLE" for f in fields)

    def test_create_target_sql(self):
        sql = du.create_target_sql("p.d.t")
        assert "CREATE TABLE IF NOT EXISTS `p.d.t`" in sql
        assert "case_enquiry_id STRING" in sql
        assert "PARTITION BY DATE(_ingested_at)" in sql
        assert sql.count(",") == len(du.TARGET_COLUMNS) - 1


class TestMergeSql:
    sql = du.merge_sql("p.d.stg", "p.d.tgt")

    def test_tables(self):
        assert "MERGE `p.d.tgt` T" in self.sql
        assert "FROM `p.d.stg`" in self.sql

    def test_dedup_and_null_filter(self):
        assert "case_enquiry_id IS NOT NULL" in self.sql
        assert "PARTITION BY case_enquiry_id ORDER BY _ingested_at DESC" in self.sql

    def test_update_skips_keys_and_insert_has_every_column(self):
        update = self.sql.split("UPDATE SET")[1].split("WHEN NOT MATCHED")[0]
        assert "case_enquiry_id =" not in update and "_id =" not in update.replace("_ingested", "")
        assert "source_system = S.source_system" in update
        insert = self.sql.split("INSERT (")[1].split(")")[0]
        assert insert.split(", ") == list(du.TARGET_COLUMNS)

    def test_newer_rows_win(self):
        assert "S._ingested_at >= T._ingested_at" in self.sql


class TestOverwriteSql:
    def test_statements(self):
        sql = du.overwrite_sql("p.d.stg", "p.d.tgt")
        assert "CREATE OR REPLACE TEMP TABLE _dedup" in sql
        assert "ROW_NUMBER()" in sql and "case_enquiry_id IS NOT NULL" in sql
        assert "TRUNCATE TABLE `p.d.tgt`;" in sql
        assert "INSERT INTO `p.d.tgt`" in sql and "FROM _dedup;" in sql


# --------------------------------------------------------------------------- #
# Duplicate guard
# --------------------------------------------------------------------------- #


def _write_guard_file(path):
    """Trees: 100 legacy cases in Mar 2025, then 80 legacy + 80 NEW in Mar 2026 (+60%).

    Times are UTC, as the weekly file stores them. The NEW cases were opened at
    22:00 on 31 March Boston time (April in UTC) and must still count as March.
    """

    def row(source, open_dt):
        return {"source_system": source, "reason": "Trees", "open_dt": open_dt}

    rows = [row("legacy", "2025-03-10T12:00:00Z")] * 100
    rows += [row("legacy", "2026-03-10T12:00:00Z")] * 80
    rows += [row("new", "2026-04-01T02:00:00Z")] * 80
    # 31 Dec 2024 at 22:00 Boston time: before the guard window, ignored.
    rows += [row("legacy", "2025-01-01T03:00:00Z")] * 500
    with open(path, "w", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")


def _reviewed_file(path, *pairs):
    lines = [",".join(sr.REVIEWED_COLUMNS)]
    lines += [f"{c},{m},2026-12-01,checked" for c, m in pairs]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


TODAY = datetime(2026, 12, 1)


class TestCheckDuplicates:
    def test_guard_records_respects_window(self, tmp_path):
        path = tmp_path / "w.jsonl"
        _write_guard_file(path)
        records = list(du.guard_records(path))
        assert len(records) == 260
        assert {r["open_dt"][:7] for r in records} == {"2025-03", "2026-03"}

    def test_unreviewed_flag_emails_and_raises(self, tmp_path):
        path = tmp_path / "w.jsonl"
        _write_guard_file(path)
        reviewed = _reviewed_file(tmp_path / "r.csv")
        with (
            patch.object(du, "send_email") as send,
            patch.object(du.logger, "info") as log,
            pytest.raises(du.DuplicateGuardError) as err,
        ):
            du.check_duplicates(path, reviewed, today=TODAY)
        # The error is the one-line summary; the full report is logged and emailed.
        assert str(err.value).startswith(
            "mixed category-months judged: 1  flagged: 1  not reviewed: 1"
        )
        assert "\n" not in str(err.value) and "Trees" not in str(err.value)
        assert "FAIL" in log.call_args.args[1]
        subject, body = send.call_args.args
        assert "1 unreviewed" in subject
        assert "Trees" in body and "2026-03" in body and "FAIL" in body

    def test_reviewed_flag_passes_with_one_line_summary(self, tmp_path):
        path = tmp_path / "w.jsonl"
        _write_guard_file(path)
        reviewed = _reviewed_file(tmp_path / "r.csv", ("Trees", "2026-03"))
        with patch.object(du, "send_email") as send, patch.object(du.logger, "info") as log:
            summary = du.check_duplicates(path, reviewed, today=TODAY)
        send.assert_not_called()
        assert summary == "mixed category-months judged: 1  flagged: 1  not reviewed: 0"
        report = log.call_args.args[1]
        assert "PASS" in report and "Trees" in report and "reviewed" in report
