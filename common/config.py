"""Central configuration for every service.

All GCP resource names (project, buckets, datasets, tables), CKAN source IDs and
model names live here. Values come from environment variables, which are loaded
from the repo root `.env` file when present. Nothing else in the repo should
hardcode a project ID, bucket, dataset or table name.

Usage:
    from common.config import get_settings
    s = get_settings()
    s.tables.production_fqn   # "my-project.boston311.service_requests_2025"

Run `python -m common.config` to print the resolved settings as JSON
(used by infra/setup_gcp.ps1).
"""

from __future__ import annotations

import json
import os
from dataclasses import asdict, dataclass, field
from datetime import datetime
from functools import lru_cache
from pathlib import Path

from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parent.parent
ENV_FILE = REPO_ROOT / ".env"


class ConfigError(RuntimeError):
    """Raised when a required setting is missing or invalid."""


def _env(name: str, default: str | None = None) -> str | None:
    value = os.getenv(name)
    if value is None or value.strip() == "":
        return default
    return value.strip()


def _env_int(name: str, default: int) -> int:
    raw = _env(name)
    if raw is None:
        return default
    try:
        return int(raw)
    except ValueError as exc:
        raise ConfigError(f"{name} must be an integer, got {raw!r}") from exc


def _env_float(name: str, default: float) -> float:
    raw = _env(name)
    if raw is None:
        return default
    try:
        return float(raw)
    except ValueError as exc:
        raise ConfigError(f"{name} must be a number, got {raw!r}") from exc


def _env_list(name: str, default: tuple[str, ...] = ()) -> tuple[str, ...]:
    """Comma separated value -> tuple of non-empty, stripped items."""
    raw = _env(name)
    if raw is None:
        return default
    return tuple(item.strip() for item in raw.split(",") if item.strip())


def _default_project() -> str | None:
    """Fall back to the project attached to Application Default Credentials."""
    for name in ("GOOGLE_CLOUD_PROJECT", "GCLOUD_PROJECT"):
        if _env(name):
            return _env(name)
    try:
        import google.auth

        _, project = google.auth.default()
        return project
    except Exception:
        return None


# --------------------------------------------------------------------------- #
# Sections
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class Sources:
    """Boston 311 CKAN resources (data.boston.gov)."""

    ckan_sql_url: str
    # Frozen legacy-schema years used for full refreshes and backfill (2025 by default).
    history_resource_ids: tuple[str, ...]
    legacy_2026_resource_id: str
    new_system_resource_id: str
    # Source rule: legacy rows with open_dt before this timestamp,
    # NEW SYSTEM rows with open_date on or after it (Boston local time, naive).
    cutover_ts: datetime
    page_size: int
    request_timeout_s: int
    daily_lookback_days: int


@dataclass(frozen=True)
class Datasets:
    raw: str
    serving: str
    monitoring: str


@dataclass(frozen=True)
class Tables:
    project: str
    datasets: Datasets

    # raw dataset
    production: str
    staging_daily: str
    staging_weekly: str
    chatbot: str
    dashboard: str
    slice_metrics: str
    bias_alerts: str
    bias_actions: str
    search_index: str
    category_lookup: str

    # serving dataset
    counts_by_neighborhood_week: str
    counts_by_department_week: str
    case_durations: str
    ref_neighborhoods: str
    stg_neighborhoods_json: str
    train_features: str
    open_case_features: str
    cases_ranking: str
    cases_ranking_features: str
    dashboard_daily_metrics: str

    # monitoring dataset
    model_metrics: str

    def fqn(self, dataset: str, table: str) -> str:
        """Fully qualified `project.dataset.table` id (no backticks)."""
        return f"{self.project}.{dataset}.{table}"

    def raw_fqn(self, table: str) -> str:
        return self.fqn(self.datasets.raw, table)

    def serving_fqn(self, table: str) -> str:
        return self.fqn(self.datasets.serving, table)

    def monitoring_fqn(self, table: str) -> str:
        return self.fqn(self.datasets.monitoring, table)

    @property
    def production_fqn(self) -> str:
        return self.raw_fqn(self.production)

    @property
    def cases_ranking_fqn(self) -> str:
        return self.serving_fqn(self.cases_ranking)

    @property
    def train_features_fqn(self) -> str:
        return self.serving_fqn(self.train_features)

    @property
    def open_case_features_fqn(self) -> str:
        return self.serving_fqn(self.open_case_features)

    @property
    def model_metrics_fqn(self) -> str:
        return self.monitoring_fqn(self.model_metrics)


@dataclass(frozen=True)
class Storage:
    """One GCS bucket, separated by prefix."""

    bucket: str
    location: str
    raw_prefix: str
    model_prefix: str
    rag_prefix: str
    neighborhoods_geojson_blob: str
    neighborhoods_ndjson_blob: str

    def uri(self, blob: str) -> str:
        return f"gs://{self.bucket}/{blob.lstrip('/')}"


@dataclass(frozen=True)
class Models:
    priority_model_name: str
    mlflow_experiment: str
    mlflow_tracking_uri: str
    critical_top_fraction: float
    router_model: str
    extractor_model: str
    sql_model: str
    answer_model: str
    embedding_model: str
    sqlcoder_base_model: str
    sqlcoder_endpoint_id: str | None


@dataclass(frozen=True)
class Alerts:
    alert_to: tuple[str, ...]


@dataclass(frozen=True)
class Settings:
    project_id: str
    region: str
    bq_location: str
    log_level: str
    sources: Sources
    datasets: Datasets
    tables: Tables
    storage: Storage
    models: Models
    alerts: Alerts = field(default_factory=lambda: Alerts(alert_to=()))

    def to_dict(self) -> dict:
        data = asdict(self)
        data["sources"]["cutover_ts"] = self.sources.cutover_ts.isoformat()
        return data


# --------------------------------------------------------------------------- #
# Loading
# --------------------------------------------------------------------------- #


def load_settings(env_file: Path | None = ENV_FILE, *, override: bool = False) -> Settings:
    """Build Settings from the environment (after loading `.env` if it exists)."""
    if env_file is not None and Path(env_file).exists():
        load_dotenv(env_file, override=override)

    project_id = _env("B311_PROJECT_ID") or _default_project()
    if not project_id:
        raise ConfigError(
            "B311_PROJECT_ID is not set and no default project was found in "
            "Application Default Credentials. Set it in .env."
        )

    region = _env("B311_REGION", "us-central1")
    bq_location = _env("B311_BQ_LOCATION", "US")

    cutover_raw = _env("B311_CUTOVER_TS", "2026-11-10T16:20:00")
    try:
        cutover_ts = datetime.fromisoformat(cutover_raw)
    except ValueError as exc:
        raise ConfigError(f"B311_CUTOVER_TS must be ISO 8601, got {cutover_raw!r}") from exc

    sources = Sources(
        ckan_sql_url=_env(
            "B311_CKAN_SQL_URL", "https://data.boston.gov/api/3/action/datastore_search_sql"
        ),
        history_resource_ids=_env_list(
            "B311_HISTORY_RESOURCE_IDS", ("9d7c2214-4709-478a-a2e8-fb2020a5bb94",)
        ),
        legacy_2026_resource_id=_env(
            "B311_LEGACY_2026_RESOURCE_ID", "1a0b420d-99f1-4887-9851-990b2a5a6e17"
        ),
        new_system_resource_id=_env(
            "B311_NEW_SYSTEM_RESOURCE_ID", "254adca6-64ab-4c5c-9fc0-a6da622be185"
        ),
        cutover_ts=cutover_ts,
        page_size=_env_int("B311_PAGE_SIZE", 5000),
        request_timeout_s=_env_int("B311_REQUEST_TIMEOUT_S", 30),
        daily_lookback_days=_env_int("B311_DAILY_LOOKBACK_DAYS", 28),
    )

    datasets = Datasets(
        raw=_env("B311_DATASET", "boston311"),
        serving=_env("B311_SERVING_DATASET", "boston311_service"),
        monitoring=_env("B311_MONITORING_DATASET", "monitoring"),
    )

    tables = Tables(
        project=project_id,
        datasets=datasets,
        production=_env("B311_TABLE_PRODUCTION", "service_requests_2025"),
        staging_daily=_env("B311_TABLE_STAGING_DAILY", "service_requests_2025_staging_daily"),
        staging_weekly=_env("B311_TABLE_STAGING_WEEKLY", "service_requests_2025_staging_weekly"),
        chatbot=_env("B311_TABLE_CHATBOT", "chatbot"),
        dashboard=_env("B311_TABLE_DASHBOARD", "dashboard"),
        slice_metrics=_env("B311_TABLE_SLICE_METRICS", "bos311_slice_metrics_weekly"),
        bias_alerts=_env("B311_TABLE_BIAS_ALERTS", "bos311_bias_alerts_weekly"),
        bias_actions=_env("B311_TABLE_BIAS_ACTIONS", "bos311_bias_actions_taken"),
        search_index=_env("B311_SEARCH_INDEX", "idx_b311_text"),
        category_lookup=_env("B311_TABLE_CATEGORY_LOOKUP", "category_lookup"),
        counts_by_neighborhood_week=_env(
            "B311_TABLE_COUNTS_NEIGHBORHOOD_WEEK", "tbl_counts_by_neighborhood_week"
        ),
        counts_by_department_week=_env(
            "B311_TABLE_COUNTS_DEPARTMENT_WEEK", "tbl_counts_by_department_week"
        ),
        case_durations=_env("B311_TABLE_CASE_DURATIONS", "tbl_case_durations"),
        ref_neighborhoods=_env("B311_TABLE_REF_NEIGHBORHOODS", "ref_neighborhoods"),
        stg_neighborhoods_json=_env("B311_TABLE_STG_NEIGHBORHOODS", "_stg_neighborhoods_json"),
        train_features=_env("B311_TABLE_TRAIN_FEATURES", "tbl_train_features"),
        open_case_features=_env("B311_TABLE_OPEN_CASE_FEATURES", "v_open_case_features"),
        cases_ranking=_env("B311_TABLE_CASES_RANKING", "cases_ranking_ml"),
        cases_ranking_features=_env(
            "B311_TABLE_CASES_RANKING_FEATURES", "cases_ranking_ml_features"
        ),
        dashboard_daily_metrics=_env("B311_TABLE_DASHBOARD_DAILY", "dashboard_daily_metrics"),
        model_metrics=_env("B311_TABLE_MODEL_METRICS", "priority_model_metrics"),
    )

    storage = Storage(
        bucket=_env("B311_GCS_BUCKET", f"{project_id}-data"),
        location=_env("B311_GCS_LOCATION", region),
        raw_prefix=_env("B311_GCS_RAW_PREFIX", "raw"),
        model_prefix=_env("B311_GCS_MODEL_PREFIX", "models"),
        rag_prefix=_env("B311_GCS_RAG_PREFIX", "rag"),
        neighborhoods_geojson_blob=_env(
            "B311_GCS_NEIGHBORHOODS_GEOJSON", "reference/boston_neighborhoods.geojson"
        ),
        neighborhoods_ndjson_blob=_env(
            "B311_GCS_NEIGHBORHOODS_NDJSON", "tmp/boston_neighborhoods.ndjson"
        ),
    )

    models = Models(
        priority_model_name=_env("B311_PRIORITY_MODEL_NAME", "priority_xgb"),
        mlflow_experiment=_env("B311_MLFLOW_EXPERIMENT", "priority_xgb_ci"),
        mlflow_tracking_uri=_env("B311_MLFLOW_TRACKING_URI", (REPO_ROOT / "mlruns").as_uri()),
        critical_top_fraction=_env_float("B311_CRITICAL_TOP_FRACTION", 0.05),
        router_model=_env("B311_ROUTER_MODEL", "gemini-2.0-flash-001"),
        extractor_model=_env("B311_EXTRACTOR_MODEL", "gemini-2.0-flash-001"),
        sql_model=_env("B311_SQL_MODEL", "gemini-2.0-flash-001"),
        answer_model=_env("B311_ANSWER_MODEL", "gemini-2.0-flash-001"),
        embedding_model=_env("B311_EMBEDDING_MODEL", "all-MiniLM-L6-v2"),
        sqlcoder_base_model=_env("B311_SQLCODER_BASE_MODEL", "defog/sqlcoder-7b-2"),
        sqlcoder_endpoint_id=_env("B311_SQLCODER_ENDPOINT_ID"),
    )

    alert_to = _env_list("B311_ALERT_TO")

    return Settings(
        project_id=project_id,
        region=region,
        bq_location=bq_location,
        log_level=(_env("B311_LOG_LEVEL", "INFO") or "INFO").upper(),
        sources=sources,
        datasets=datasets,
        tables=tables,
        storage=storage,
        models=models,
        alerts=Alerts(alert_to=alert_to),
    )


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Cached settings for application code. Tests should call load_settings()."""
    return load_settings()


if __name__ == "__main__":
    print(json.dumps(get_settings().to_dict(), indent=2))
