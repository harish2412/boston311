"""Smoke test: real settings load and the BigQuery client can talk to the project.

Marked `integration`. Skipped automatically when Application Default Credentials
are not available (e.g. CI without GCP auth).
"""

import pytest

from common.config import get_settings


def _adc_available() -> bool:
    try:
        import google.auth

        google.auth.default()
        return True
    except Exception:
        return False


@pytest.mark.integration
@pytest.mark.skipif(not _adc_available(), reason="No Application Default Credentials")
def test_real_settings_load():
    s = get_settings()
    assert s.project_id
    assert s.tables.production_fqn.startswith(f"{s.project_id}.")


@pytest.mark.integration
@pytest.mark.skipif(not _adc_available(), reason="No Application Default Credentials")
def test_bigquery_client_connects():
    from google.cloud import bigquery

    s = get_settings()
    client = bigquery.Client(project=s.project_id, location=s.bq_location)
    rows = list(client.query("SELECT 1 AS ok").result())
    assert rows[0]["ok"] == 1
