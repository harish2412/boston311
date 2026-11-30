# Build Plan

Baseline first. Each phase ends with passing tests and a commit. One phase per working session.

## Phase 0. Setup
- [x] Folder skeleton from the repo layout in docs/ARCHITECTURE.md, empty `__init__.py` files
- [x] `common/config.py` reading `.env`, with every table, dataset, bucket, and model name from docs/ARCHITECTURE.md
- [x] `requirements.txt` per service, `pytest.ini`, pre-commit with ruff
- [x] `infra/setup_gcp.ps1` that creates the GCS bucket and BigQuery datasets (idempotent)
- [x] Smoke test: config loads and BigQuery client connects

## Phase 1. Ingestion pipelines
Reference: `reference/data_pipelines/`
NOTE: Boston moved 311 to a new CRM in Nov 2026. The old-schema 2026 resource stops at the cutover; new cases arrive in a separate NEW SYSTEM resource with different column names. See "Source schemas" in docs/ARCHITECTURE.md.
- [ ] `pipelines/src/fetch_data.py` (CKAN datastore_search_sql, paging) for any resource ID, plus tests
- [ ] `pipelines/src/normalize.py`: one adapter per source that maps rows to the canonical schema (the original column names), adds a `source_system` column (`legacy` or `new`), derives `geom_4326` from lat/lon, leaves unmappable fields NULL. Unit tests with sample rows from both sources
- [ ] Draft the category lookup seed (see docs/ARCHITECTURE.md) from value counts of both sources; Hari reviews before it is used
- [ ] Apply the source rule (legacy before cutover, NEW after) instead of ID dedup; IDs differ between systems
- [ ] Derive the cutover from MAX(open_dt) of the legacy 2026 resource instead of a fixed time (`B311_CUTOVER_TS` stays as an override), and confirm the time zone of both sources' timestamps before comparing them
- [ ] In normalize, map NEW SYSTEM case_status values (e.g. "In progress") to the legacy Open/Closed values; list every distinct value first and test the mapping
- [ ] Daily DAG: last 28 days from the NEW SYSTEM resource (and legacy until it stops changing), normalize, GCS JSONL, staging load, MERGE into production
- [ ] Weekly DAG: full refresh from history + 2026 legacy + NEW SYSTEM, normalized, ROW_NUMBER dedup on case_enquiry_id
- [ ] Local Airflow in Docker Compose, DAGs run end to end against BigQuery
- [ ] Email alert helper

## Phase 2. Serving tables
Reference: `boston311_build_filtered_tables.py`, `boston311_chat_service.py`, `boston311_fairness_weekly.py`
- [ ] Filtered tables DAG (chatbot, dashboard)
- [ ] Chat service DAG (weekly counts, case durations, search index, neighborhoods reference from geojson)
- [ ] Fairness weekly DAG (slice metrics, bias alerts, actions taken)

## Phase 3. ML features (MISSING FROM REFERENCE)
`tbl_train_features` and `v_open_case_features` were built outside the repo, and the `y_priority` label definition is not in code.
- [ ] Recover or redefine the label with Hari before writing SQL
- [ ] `pipelines/sql/train_features.sql` and `open_case_features.sql` producing: neighborhood, reason, department, hour_of_day, day_of_week, month, neigh_open_14d, prev_repeat_90d_30m, dept_pressure_30d, y_priority
- [ ] DAG task that rebuilds both

## Phase 4. Priority model
Reference: `reference/ml_prioritization_dashboard/`
- [ ] train.py: candidates, inverse frequency weights, MLflow, select on val PR-AUC, retrain, test eval, rollback gate, GCS registry push
- [ ] score.py: score open cases, top 5% CRITICAL, write `cases_ranking_ml`
- [ ] bias_check.py and bias_mitigation.py (Fairlearn MetricFrame reports)
- [ ] explain.py (SHAP) and experiment plots
- [ ] monitor.py (Evidently drift, current version) and retrain.py
- [ ] Training Dockerfile

## Phase 5. Flask dashboard
- [ ] Pages: overview, work queues, neighborhoods, SLA performance, demand trends, analytics
- [ ] Reads only from BigQuery serving tables

## Phase 6. Chatbot backend and frontend
Reference: `reference/chatbot-backend/`, `reference/chatbot-frontend/`
- [ ] Router (topic relevance, procedural vs data query) with Gemini
- [ ] FAQ retriever
- [ ] Query parser and FAISS keyword RAG (index built by script, stored in GCS)
- [ ] SQL generation behind one interface (start with Gemini, swap to sqlcoder in Phase 7)
- [ ] Read only SQL execution, answer generation, query cache, step timing monitoring
- [ ] Endpoints: /chat, /health, /cache/*, /monitor/metrics
- [ ] RAG evaluation scripts, HTML frontend

## Phase 7. sqlcoder fine tune
- [ ] QLoRA training script plus SLURM job for Explorer
- [ ] Adapter pushed to Hugging Face or GCS
- [ ] Serving decision (Vertex endpoint vs cheaper option), then plug into the SQL interface

## Phase 8. CI/CD and deploy
- [ ] Pipeline tests on PR
- [ ] Priority model CI with performance and fairness gates, artifacts, failure email
- [ ] Monitor and retrain workflow
- [ ] Cloud Run deploy for dashboard and chatbot (Workload Identity Federation, no SA keys)
- [ ] New README matching what exists

## Later: enhancements (do not start until Phase 8 is done)
- SLA breach survival model
- LangGraph SQL agent with self correction and a text to SQL eval harness
- Resident case lookup using model predictions
- Duplicate report clustering, demand forecasting
