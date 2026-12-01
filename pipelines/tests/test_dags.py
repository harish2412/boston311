"""DAG files import cleanly and have the expected tasks.

Needs Airflow, which is not in the root dev environment; this runs inside the
Airflow image and is skipped elsewhere.
"""

import pytest

pytest.importorskip("airflow")

from airflow.models import DagBag  # noqa: E402

from common.config import REPO_ROOT  # noqa: E402

DAG_FOLDER = REPO_ROOT / "pipelines" / "dags"


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(dag_folder=str(DAG_FOLDER))


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}


def _downstream(dag, task_id):
    return set(dag.get_task(task_id).downstream_task_ids)


def test_daily(dagbag):
    dag = dagbag.dags["boston311_daily"]
    chain = [
        "create_target_if_missing",
        "fetch_daily_data",
        "check_nonempty",
        "upload_to_gcs",
        "load_to_bq_staging",
        "merge_to_target",
        "cleanup_local_file",
    ]
    assert set(dag.task_ids) == set(chain)
    for a, b in zip(chain, chain[1:], strict=False):
        assert _downstream(dag, a) == {b}
    _assert_cleanup(dag)


def test_weekly(dagbag):
    dag = dagbag.dags["boston311_weekly"]
    assert _downstream(dag, "check_nonempty") == {"upload_to_gcs", "duplicate_guard"}
    assert _downstream(dag, "load_to_bq_staging") == {"overwrite_to_target"}
    assert dag.get_task("duplicate_guard").retries == 0
    assert set(dag.get_task("cleanup_local_file").upstream_task_ids) == {
        "overwrite_to_target",
        "duplicate_guard",
    }
    _assert_cleanup(dag)


def test_production_writes_share_one_pool(dagbag):
    from pipelines.src.dag_utils import PRODUCTION_POOL

    daily = dagbag.dags["boston311_daily"]
    weekly = dagbag.dags["boston311_weekly"]
    assert daily.get_task("merge_to_target").pool == PRODUCTION_POOL
    assert weekly.get_task("overwrite_to_target").pool == PRODUCTION_POOL
    assert daily.get_task("fetch_daily_data").pool == "default_pool"


def _assert_cleanup(dag):
    """Cleanup runs last whatever happened, without deciding the run's state."""
    cleanup = dag.get_task("cleanup_local_file")
    assert cleanup.is_teardown
    assert cleanup.trigger_rule == "all_done_setup_success"  # set by as_teardown()
    assert [t.task_id for t in dag.leaves] == ["cleanup_local_file"]
    assert dag.get_task("check_nonempty").ignore_downstream_trigger_rules is False
