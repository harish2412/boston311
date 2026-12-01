# Build Plan

Baseline first. Each phase ends with passing tests and a commit. One phase per working session.

## Phase 0. Setup
- [x] Folder skeleton from the repo layout in docs/ARCHITECTURE.md, empty `__init__.py` files
- [x] `common/config.py` reading `.env`, with every table, dataset, bucket, and model name from docs/ARCHITECTURE.md
- [x] `requirements.txt` per service, `pytest.ini`, pre-commit with ruff
- [x] `infra/setup_gcp.ps1` that creates the GCS bucket and BigQuery datasets (idempotent)
- [x] Smoke test that config loads and the BigQuery client connects

## Phase 1. Ingestion pipelines
Reference code is in `reference/data_pipelines/`.
Boston moved 311 to a new CRM one category group at a time (mid 2025 to the final cutover on 2026-11-10). Each legacy resource stops carrying a category when it moves, and new cases arrive in a separate NEW SYSTEM resource with different column names. See "Source schemas" in docs/ARCHITECTURE.md.
- [x] `pipelines/src/fetch_data.py` (CKAN datastore_search_sql, paging) for any resource ID, plus tests
- [x] `pipelines/src/normalize.py` with one adapter per source that maps rows to the canonical schema (the original column names), adds `source_system` (`legacy` or `new`) and `neighborhood_detail`, derives `geom_4326` from lat/lon, and leaves unmappable fields NULL. Unit tests with sample rows from both sources
- [x] Category lookup seed `pipelines/sql/category_lookup.csv` (service, department, neighborhood), reviewed by Hari 2026-11-29
- [x] Source rule is the union of legacy and NEW (drop nothing, IDs never collide). Duplicate guard `python -m pipelines.src.source_rule check` flags mixed category-months (both systems have cases) more than 30% above the same month a year earlier. Reviewed flags live in `pipelines/sql/guard_reviewed.csv`, and single-system jumps are warnings only. The root dev environment is managed by uv (`uv sync`, Python 3.11 from `.python-version`). `[dependency-groups]` in pyproject.toml is the source of truth, and a test fails if a requirements file disagrees. Move dates per category are kept as diagnostics in `pipelines/sql/category_move_dates.csv`. Time zones confirmed, both sources are naive Boston local time
- [x] Run the duplicate guard in the weekly DAG and alert on flags (task `duplicate_guard` reads the weekly file. Unreviewed flags email and fail the task, and the load does not wait for it)
- [x] `B311_CUTOVER_TS` dropped from config. No step filters on it, and legacy 2026 falls out of the daily window by itself (one empty CKAN request a day after 2026-12-08)
- [x] In normalize, map NEW SYSTEM case_status values (e.g. "In progress") to the legacy Open/Closed values. List every distinct value first and test the mapping
- [x] Daily DAG pulls the last 28 days from the NEW SYSTEM resource (and legacy until it stops changing), normalizes, writes GCS JSONL, loads staging and MERGEs into production
- [x] Weekly DAG does a full refresh from history + 2026 legacy + NEW SYSTEM, normalized, with ROW_NUMBER dedup on case_enquiry_id
- [x] Local Airflow 3 in Docker Compose (`infra/docker-compose.airflow.yml`), with both DAGs parsing in the image
- [ ] DAGs run end to end against BigQuery. Daily ran 2026-12-01 (17,763 new + 202 legacy rows, legacy ending at the cutover), before the UTC change. Rerun daily, then run weekly
- [x] Email alert helper (`pipelines/src/email_alerts.py`)

## Phase 2. Serving tables
Reference code is in `boston311_build_filtered_tables.py`, `boston311_chat_service.py` and `boston311_fairness_weekly.py`.
open_dt, closed_dt and sla_target_dt are now true UTC (see "Ingestion DAGs" in docs/ARCHITECTURE.md). Port the reference's plain `DATE(open_dt)` as `DATE(open_dt, "America/New_York")`. Its `DATETIME(open_dt, "America/New_York")` is now correct as written.
- [ ] Filtered tables DAG (chatbot, dashboard)
- [ ] Chat service DAG (weekly counts, case durations, search index, neighborhoods reference from geojson)
- [ ] Fairness weekly DAG (slice metrics, bias alerts, actions taken)

## Phase 3. ML features (MISSING FROM REFERENCE)
`tbl_train_features` and `v_open_case_features` were built outside the repo, and the `y_priority` label definition is not in code.
- [ ] Recover or redefine the label with Hari before writing SQL
- hour_of_day, day_of_week and month must be Boston local, as in `EXTRACT(HOUR FROM open_dt AT TIME ZONE "America/New_York")` (timestamps are stored as true UTC)
- [ ] `pipelines/sql/train_features.sql` and `open_case_features.sql` producing neighborhood, reason, department, hour_of_day, day_of_week, month, neigh_open_14d, prev_repeat_90d_30m, dept_pressure_30d and y_priority
- [ ] DAG task that rebuilds both

## Phase 4. Priority model
Reference code is in `reference/ml_prioritization_dashboard/`.
- [ ] train.py with candidates, inverse frequency weights, MLflow, selection on val PR-AUC, retrain, test eval, rollback gate and GCS registry push
- [ ] score.py scores open cases, marks the top 5% CRITICAL and writes `cases_ranking_ml`
- [ ] bias_check.py and bias_mitigation.py (Fairlearn MetricFrame reports)
- [ ] explain.py (SHAP) and experiment plots
- [ ] monitor.py (Evidently drift, current version) and retrain.py
- [ ] Training Dockerfile

## Phase 5. Flask dashboard
- [ ] Pages for overview, work queues, neighborhoods, SLA performance, demand trends and analytics
- [ ] Reads only from BigQuery serving tables
- Local dates and hours need the zone (`DATE(open_dt, "America/New_York")`). `sla_target_dt < CURRENT_TIMESTAMP()` is correct as written

## Phase 6. Chatbot backend and frontend
Reference code is in `reference/chatbot-backend/` and `reference/chatbot-frontend/`.
`case_enquiry_id` is now STRING (NEW SYSTEM ids look like `BCS-00240446`). The original schema prompt (`sql_model/prompt_template.py`) and endpoint test describe it as INTEGER, so update them when porting.
- [ ] Router (topic relevance, procedural vs data query) with Gemini
- [ ] FAQ retriever
- [ ] Query parser and FAISS keyword RAG (index built by script, stored in GCS)
- [ ] SQL generation behind one interface (start with Gemini, swap to sqlcoder in Phase 7)
- [ ] Read only SQL execution, answer generation, query cache, step timing monitoring
- [ ] Endpoints /chat, /health, /cache/*, /monitor/metrics
- [ ] RAG evaluation scripts, HTML frontend

## Phase 7. sqlcoder fine tune
The original `training_data.jsonl` and trainer notebook describe `case_enquiry_id` as INTEGER in the schema text. Update them to STRING before training, and review any examples that compare it to a number.
Timestamps are now true UTC. The training examples that use plain `DATE(open_dt)` (6) or `EXTRACT(HOUR ...)` (3) need `"America/New_York"` added. The `TIMESTAMP_SUB(CURRENT_TIMESTAMP(), ...)` examples are fine. Say in the schema prompt that times are UTC.
- [ ] QLoRA training script plus SLURM job for Explorer
- [ ] Adapter pushed to Hugging Face or GCS
- [ ] Serving decision (Vertex endpoint vs cheaper option), then plug into the SQL interface

## Phase 8. CI/CD and deploy
- [ ] Pipeline tests on PR
- [ ] Priority model CI with performance and fairness gates, artifacts, failure email
- [ ] Monitor and retrain workflow
- [ ] Cloud Run deploy for dashboard and chatbot (Workload Identity Federation, no SA keys)
- [ ] New README matching what exists

## Later enhancements (do not start until Phase 8 is done)
- SLA breach survival model
- LangGraph SQL agent with self correction and a text to SQL eval harness
- Resident case lookup using model predictions
- Duplicate report clustering, demand forecasting
