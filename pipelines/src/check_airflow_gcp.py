"""Check that Airflow tasks can reach GCP the way the DAGs do.

It needs Airflow, so run it inside a container, not the root venv. It checks the
ADC file, the google_cloud_default connection (a project and no key file), the
provider hook's project and a token refresh (no billable call), and exits 1 at
the first failure.

    docker compose --env-file .env -f infra/docker-compose.airflow.yml \
        exec airflow-scheduler python -m pipelines.src.check_airflow_gcp
"""

from __future__ import annotations

import json
import os
import sys

CONN_ID = "google_cloud_default"


def _ok(message: str) -> None:
    print(f"OK    {message}")


def _fail(message: str) -> int:
    print(f"FAIL  {message}")
    return 1


def main() -> int:
    from common.config import get_settings

    expected_project = get_settings().project_id

    adc = os.getenv("GOOGLE_APPLICATION_CREDENTIALS")
    if not adc:
        return _fail("GOOGLE_APPLICATION_CREDENTIALS is not set")
    try:
        with open(adc, encoding="utf-8") as f:
            cred_type = json.load(f).get("type")
    except (OSError, ValueError) as exc:
        return _fail(f"cannot read ADC file {adc}: {exc}")
    _ok(f"GOOGLE_APPLICATION_CREDENTIALS={adc} (type {cred_type})")

    from airflow.sdk import Connection

    try:
        conn = Connection.get(CONN_ID)
    except Exception as exc:
        return _fail(f"connection {CONN_ID} does not resolve: {exc}")
    extra = conn.extra_dejson
    project = extra.get("project") or extra.get("extra__google_cloud_platform__project")
    key_set = [k for k in ("key_path", "keyfile_dict", "key_secret_name") if extra.get(k)]
    if conn.conn_type != "google_cloud_platform":
        return _fail(f"{CONN_ID} conn_type is {conn.conn_type!r}")
    if project != expected_project:
        return _fail(f"{CONN_ID} project is {project!r}, expected {expected_project!r}")
    if key_set:
        return _fail(f"{CONN_ID} sets {key_set}, but it should use ADC")
    _ok(f"{CONN_ID}: conn_type google_cloud_platform, project {project}, no key file")

    from airflow.providers.google.common.hooks.base_google import GoogleBaseHook

    try:
        hook = GoogleBaseHook(gcp_conn_id=CONN_ID)
        credentials, hook_project = hook.get_credentials_and_project_id()
    except Exception as exc:
        return _fail(f"hook could not load credentials: {exc}")
    if hook_project != expected_project:
        return _fail(f"hook project is {hook_project!r}, expected {expected_project!r}")
    _ok(f"hook credentials {type(credentials).__name__}, project {hook_project}")

    from google.auth.transport.requests import Request

    try:
        credentials.refresh(Request())
    except Exception as exc:
        return _fail(
            f"could not get an access token: {exc}. "
            "Run `gcloud auth application-default login` and restart the containers."
        )
    _ok("access token refreshed")
    print("PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
