# Boston 311

Data pipelines for Boston's 311 service requests. Two Airflow DAGs pull cases from the city's open data portal, map two different source schemas into one, and load the result into BigQuery.

## Team

This is a team project from Northeastern University.

- Harish Padmanabhan
- Sabari Mathavan Balasubramanian
- Devadarshini Pazhanivel Thenmozhi
- Harrish Ebi Francis Peter Joshua
- Eroniction Presley
- Sharon Jennifer Justin Devaraj

## Background

Boston moved 311 to a new case system one group of categories at a time. The last categories moved on 2026-11-10. Older cases are in the legacy datasets, and new cases arrive in a separate dataset with different column names. This repo handles cases from both systems and loads them into one schema.

## How it works

```mermaid
flowchart LR
    L1[Legacy 2025] --> F[Fetch]
    L2[Legacy 2026] --> F
    N[New system] --> F
    F --> Z[Normalize]
    Z --> J[JSONL in GCS]
    J --> S[BigQuery staging]
    S --> P[BigQuery production]
    Z -. weekly .-> G[Duplicate guard]
    G -. unreviewed flags .-> E[Email alert]
```

**Fetch.** `pipelines/src/fetch_data.py` pages through the CKAN `datastore_search_sql` API on data.boston.gov for any resource ID.

**Normalize.** `pipelines/src/normalize.py` has one adapter per source. Each maps rows to one canonical schema, which uses the legacy column names. It adds `source_system` and `neighborhood_detail`, builds a point geometry from latitude and longitude, and maps new-system statuses like "In progress" to the legacy Open and Closed values. The full column mapping is in `docs/ARCHITECTURE.md`.

**Category lookup.** `pipelines/sql/category_lookup.csv` maps the new system's service names, departments, and neighborhoods to the legacy values. The priority model learned the legacy values, so new cases need them too.

**Source rule.** Every row from both systems is kept. Case IDs never collide between the two, so no cross-source dedup is needed. A cutoff rule would lose real cases. In July 2026, Code Enforcement had 338 legacy cases and 3,028 new-system cases, and the combined 3,366 matches a normal month. A cutoff by move date dropped about 11,400 real new-system cases. These numbers are in `docs/ARCHITECTURE.md`.

**Duplicate guard.** `python -m pipelines.src.source_rule check` looks at category-months where both systems have cases. It flags any month more than 30% above the same month a year earlier. Flags already checked by hand live in `pipelines/sql/guard_reviewed.csv`. A flag only means a category needs a look, since demand can rise for real reasons.

**DAGs.** Both DAGs fetch, normalize, write one JSONL file to GCS, load a staging table, and then update production. Both send an email on success and failure.

| DAG | Schedule (UTC) | What it loads | How it updates production |
|---|---|---|---|
| `boston311_daily` | daily at 00:00 | the last 28 days of legacy 2026 and new-system cases | MERGE on `case_enquiry_id` |
| `boston311_weekly` | Mondays at 04:00 | every history year, legacy 2026, and the new system | dedup, truncate, insert |

The two DAGs share a one-slot Airflow pool, so they never write production at the same time. The weekly DAG also runs the duplicate guard and fails that task on any unreviewed flag. Timestamps are converted from Boston local time to UTC at load.

## In progress

- The daily DAG has run once against BigQuery, on 2026-12-01. It loaded 17,763 new-system rows and 202 legacy rows (`docs/PLAN.md`). That run was before the UTC change, and the weekly DAG has not run end to end yet.
- Serving tables for the dashboard and chatbot
- Training features and the case priority model (`ml_priority/`)
- The Flask dashboard (`dashboard/`)
- The chatbot backend and frontend (`chatbot/`)
- CI and Cloud Run deploys

The `ml_priority/`, `dashboard/`, and `chatbot/` folders are empty stubs for now. The full plan is in `docs/PLAN.md`.

## Tech

- Python 3.11 with uv
- Apache Airflow 3 in Docker Compose
- Google Cloud Storage and BigQuery
- pytest, ruff, and pre-commit

## How to run

You need a Google Cloud project, the gcloud CLI, Docker, and uv.

```bash
uv sync
cp .env.example .env          # set B311_PROJECT_ID and the alert settings
gcloud auth application-default login
```

Create the GCS bucket and BigQuery datasets. The script is safe to run again.

```powershell
.\infra\setup_gcp.ps1
```

Run the tests and print the resolved settings. Tests that need GCP are skipped when there are no credentials.

```bash
uv run pytest
uv run python -m common.config
```

Run the duplicate guard by hand.

```bash
uv run python -m pipelines.src.source_rule check
```

Start local Airflow. The UI is at http://localhost:8080.

```bash
docker compose --env-file .env -f infra/docker-compose.airflow.yml up -d --build
```

## Project structure

```
common/                 Shared config and logging
pipelines/
  dags/                 Daily and weekly DAGs
  src/                  Fetch, normalize, source rule, DAG tasks, email alerts
  sql/                  Category lookup and guard review files
  tests/
infra/                  Airflow image, Docker Compose file, GCP setup script
docs/                   ARCHITECTURE.md and PLAN.md
ml_priority/            Stub
dashboard/              Stub
chatbot/                Stub
pyproject.toml          uv dependency groups
```
