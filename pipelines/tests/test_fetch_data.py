from unittest.mock import Mock, patch

import pytest

from common import config as cfg
from pipelines.src import fetch_data

RID = "test-resource"


@pytest.fixture(autouse=True)
def test_settings(monkeypatch):
    monkeypatch.setenv("B311_PROJECT_ID", "test-project")
    monkeypatch.setenv("B311_CKAN_SQL_URL", "https://ckan.test/sql")
    monkeypatch.setenv("B311_PAGE_SIZE", "3")
    settings = cfg.load_settings(env_file=None)
    monkeypatch.setattr(fetch_data, "get_settings", lambda: settings)
    monkeypatch.setattr(fetch_data.time, "sleep", lambda _s: None)
    return settings


def _response(records=None, success=True, result=True):
    resp = Mock()
    resp.raise_for_status.return_value = None
    body = {"success": success}
    if result:
        body["result"] = {"records": records or []}
    resp.json.return_value = body
    return resp


def _rows(*ids):
    return [{"_id": i, "case_id": f"C{i}"} for i in ids]


# --------------------------------------------------------------------------- #
# SQL building
# --------------------------------------------------------------------------- #


class TestBuildWindowSql:
    def test_with_filter(self):
        sql = fetch_data.build_window_sql(RID, "open_dt >= '2025-01-01'", 100, 50)
        assert sql == (
            f"SELECT * FROM \"{RID}\" WHERE (open_dt >= '2025-01-01') AND _id > 100 "
            "ORDER BY _id LIMIT 50"
        )

    @pytest.mark.parametrize("where", [None, "", "   ", "1=1"])
    def test_without_filter(self, where):
        sql = fetch_data.build_window_sql(RID, where, 0, 10)
        assert sql == f'SELECT * FROM "{RID}" WHERE _id > 0 ORDER BY _id LIMIT 10'

    def test_compound_filter_is_wrapped(self):
        where = "type = 'Pothole' OR neighborhood = 'Dorchester'"
        sql = fetch_data.build_window_sql(RID, where, 0, 10)
        assert f"({where}) AND _id > 0" in sql

    def test_column_selection_always_includes_id(self):
        sql = fetch_data.build_window_sql(RID, None, 0, 10, columns=["open_date", "_id", "type"])
        assert sql.startswith(f'SELECT "_id", "open_date", "type" FROM "{RID}"')

    def test_any_resource_id(self):
        sql = fetch_data.build_window_sql("254adca6-64ab-4c5c-9fc0-a6da622be185", None, 0, 1)
        assert 'FROM "254adca6-64ab-4c5c-9fc0-a6da622be185"' in sql


# --------------------------------------------------------------------------- #
# HTTP + retries
# --------------------------------------------------------------------------- #


class TestDoRequest:
    def test_success_uses_configured_url(self):
        with patch.object(fetch_data.requests, "get", return_value=_response(_rows(1))) as get:
            result = fetch_data._do_request("SELECT 1")
        assert result["records"] == _rows(1)
        args, kwargs = get.call_args
        assert args[0] == "https://ckan.test/sql"
        assert kwargs["params"] == {"sql": "SELECT 1"}
        assert kwargs["timeout"] == 30

    def test_retries_then_succeeds(self):
        side = [Exception("boom"), Exception("boom"), _response([])]
        with patch.object(fetch_data.requests, "get", side_effect=side) as get:
            assert fetch_data.run_sql("SELECT 1") == []
        assert get.call_count == 3

    def test_gives_up_after_max_retries(self):
        with (
            patch.object(fetch_data.requests, "get", side_effect=Exception("down")) as get,
            pytest.raises(Exception, match="down"),
        ):
            fetch_data._do_request("SELECT 1")
        assert get.call_count == fetch_data.MAX_RETRIES

    def test_success_false_raises(self):
        with (
            patch.object(fetch_data.requests, "get", return_value=_response(success=False)),
            pytest.raises(RuntimeError, match="success=False"),
        ):
            fetch_data._do_request("SELECT 1")

    def test_missing_records_returns_empty(self):
        with patch.object(fetch_data.requests, "get", return_value=_response(result=False)):
            assert fetch_data.run_sql("SELECT 1") == []

    def test_invalid_json_raises(self):
        resp = _response()
        resp.json.side_effect = ValueError("bad json")
        with (
            patch.object(fetch_data.requests, "get", return_value=resp),
            pytest.raises(ValueError),
        ):
            fetch_data._do_request("SELECT 1")


# --------------------------------------------------------------------------- #
# Paging
# --------------------------------------------------------------------------- #


class TestPaging:
    def test_fetch_window_uses_default_page_size(self):
        with patch.object(fetch_data, "run_sql", return_value=[]) as run:
            fetch_data.fetch_window(RID)
        assert run.call_args[0][0].endswith("LIMIT 3")

    def test_pages_until_short_page(self):
        pages = [_rows(1, 2, 3), _rows(4, 5, 6), _rows(7)]
        with patch.object(fetch_data, "run_sql", side_effect=pages) as run:
            rows = fetch_data.fetch_all(RID, "x = 1")
        assert [r["_id"] for r in rows] == [1, 2, 3, 4, 5, 6, 7]
        sqls = [c[0][0] for c in run.call_args_list]
        assert "_id > 0 " in sqls[0]
        assert "_id > 3 " in sqls[1]
        assert "_id > 6 " in sqls[2]
        assert all("(x = 1)" in s for s in sqls)

    def test_stops_on_empty_page(self):
        pages = [_rows(1, 2, 3), []]
        with patch.object(fetch_data, "run_sql", side_effect=pages) as run:
            rows = fetch_data.fetch_all(RID)
        assert len(rows) == 3
        assert run.call_count == 2

    def test_empty_resource(self):
        with patch.object(fetch_data, "run_sql", return_value=[]):
            assert fetch_data.fetch_all(RID) == []

    def test_keyset_uses_max_id_even_if_out_of_order(self):
        pages = [[{"_id": 5}, {"_id": 9}, {"_id": 7}], []]
        with patch.object(fetch_data, "run_sql", side_effect=pages) as run:
            fetch_data.fetch_all(RID)
        assert "_id > 9 " in run.call_args_list[1][0][0]

    def test_explicit_page_size(self):
        pages = [_rows(1, 2), _rows(3)]
        with patch.object(fetch_data, "run_sql", side_effect=pages) as run:
            rows = fetch_data.fetch_all(RID, page_size=2)
        assert len(rows) == 3
        assert run.call_args_list[0][0][0].endswith("LIMIT 2")

    def test_page_without_ids_raises(self):
        with (
            patch.object(fetch_data, "run_sql", return_value=[{"case_id": "x"}]),
            pytest.raises(RuntimeError, match="no integer _id"),
        ):
            fetch_data.fetch_all(RID)

    def test_non_advancing_id_raises(self):
        pages = [_rows(1, 2, 3), _rows(1, 2, 3)]
        with (
            patch.object(fetch_data, "run_sql", side_effect=pages),
            pytest.raises(RuntimeError, match="did not advance"),
        ):
            fetch_data.fetch_all(RID)

    def test_columns_passed_to_every_page(self):
        pages = [_rows(1, 2, 3), []]
        with patch.object(fetch_data, "run_sql", side_effect=pages) as run:
            fetch_data.fetch_all(RID, columns=["case_id"])
        assert all(c[0][0].startswith('SELECT "_id", "case_id"') for c in run.call_args_list)

    def test_iter_records_is_lazy(self):
        with patch.object(fetch_data, "run_sql", side_effect=[_rows(1, 2, 3), []]) as run:
            it = fetch_data.iter_records(RID)
            assert next(it)["_id"] == 1
            assert run.call_count == 1
