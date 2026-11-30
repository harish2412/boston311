import os
from datetime import datetime

import pytest

from common import config as cfg


@pytest.fixture
def clean_env(monkeypatch):
    # Drop every B311_* var so values from a real .env (loaded by other tests) can't leak in.
    for name in [n for n in os.environ if n.startswith("B311_")]:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("B311_PROJECT_ID", "test-project")
    return monkeypatch


def test_defaults_match_original_names(clean_env):
    s = cfg.load_settings(env_file=None)

    assert s.project_id == "test-project"
    assert s.region == "us-central1"
    assert s.bq_location == "US"
    assert s.datasets.raw == "boston311"
    assert s.datasets.serving == "boston311_service"
    assert s.datasets.monitoring == "monitoring"

    t = s.tables
    assert t.production_fqn == "test-project.boston311.service_requests_2025"
    assert (
        t.raw_fqn(t.staging_daily) == "test-project.boston311.service_requests_2025_staging_daily"
    )
    assert t.raw_fqn(t.chatbot) == "test-project.boston311.chatbot"
    assert t.raw_fqn(t.dashboard) == "test-project.boston311.dashboard"
    assert t.slice_metrics == "bos311_slice_metrics_weekly"
    assert t.bias_alerts == "bos311_bias_alerts_weekly"
    assert t.bias_actions == "bos311_bias_actions_taken"
    assert t.counts_by_neighborhood_week == "tbl_counts_by_neighborhood_week"
    assert t.counts_by_department_week == "tbl_counts_by_department_week"
    assert t.case_durations == "tbl_case_durations"
    assert t.ref_neighborhoods == "ref_neighborhoods"
    assert t.train_features_fqn == "test-project.boston311_service.tbl_train_features"
    assert t.open_case_features_fqn == "test-project.boston311_service.v_open_case_features"
    assert t.cases_ranking_fqn == "test-project.boston311_service.cases_ranking_ml"
    assert t.model_metrics_fqn == "test-project.monitoring.priority_model_metrics"

    assert s.models.priority_model_name == "priority_xgb"
    assert s.models.critical_top_fraction == pytest.approx(0.05)


def test_sources(clean_env):
    src = cfg.load_settings(env_file=None).sources
    assert src.history_resource_ids == ("9d7c2214-4709-478a-a2e8-fb2020a5bb94",)
    assert src.legacy_2026_resource_id == "1a0b420d-99f1-4887-9851-990b2a5a6e17"
    assert src.new_system_resource_id == "254adca6-64ab-4c5c-9fc0-a6da622be185"
    assert src.cutover_ts == datetime(2026, 11, 10, 16, 20)
    assert src.page_size == 5000
    assert src.daily_lookback_days == 28


def test_env_overrides(clean_env):
    clean_env.setenv("B311_GCS_BUCKET", "my-bucket")
    clean_env.setenv("B311_TABLE_PRODUCTION", "requests")
    clean_env.setenv("B311_PAGE_SIZE", "100")
    clean_env.setenv("B311_ALERT_TO", "a@example.com, b@example.com")
    clean_env.setenv("B311_HISTORY_RESOURCE_IDS", "id-2024, id-2025,")

    s = cfg.load_settings(env_file=None)
    assert s.sources.history_resource_ids == ("id-2024", "id-2025")
    assert s.storage.bucket == "my-bucket"
    assert s.storage.uri("raw/x.jsonl") == "gs://my-bucket/raw/x.jsonl"
    assert s.tables.production_fqn == "test-project.boston311.requests"
    assert s.sources.page_size == 100
    assert s.alerts.alert_to == ("a@example.com", "b@example.com")


def test_bucket_defaults_to_project_name(clean_env):
    assert cfg.load_settings(env_file=None).storage.bucket == "test-project-data"


def test_env_file_is_loaded(clean_env, tmp_path):
    clean_env.delenv("B311_PROJECT_ID")
    env_file = tmp_path / ".env"
    env_file.write_text("B311_PROJECT_ID=from-file\nB311_DATASET=ds_from_file\n")

    s = cfg.load_settings(env_file=env_file)
    assert s.project_id == "from-file"
    assert s.datasets.raw == "ds_from_file"


def test_missing_project_raises(clean_env, monkeypatch):
    clean_env.delenv("B311_PROJECT_ID")
    monkeypatch.setattr(cfg, "_default_project", lambda: None)
    with pytest.raises(cfg.ConfigError):
        cfg.load_settings(env_file=None)


@pytest.mark.parametrize(
    ("name", "value"),
    [("B311_PAGE_SIZE", "abc"), ("B311_CUTOVER_TS", "not-a-date")],
)
def test_invalid_values_raise(clean_env, name, value):
    clean_env.setenv(name, value)
    with pytest.raises(cfg.ConfigError):
        cfg.load_settings(env_file=None)


def test_to_dict_is_json_serialisable(clean_env):
    import json

    data = cfg.load_settings(env_file=None).to_dict()
    assert json.loads(json.dumps(data))["sources"]["cutover_ts"] == "2026-11-10T16:20:00"
