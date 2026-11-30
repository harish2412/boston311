# Architecture

## Repo layout
```
common/            shared config.py (all table, dataset, bucket names) and logging
pipelines/         dags/, src/, sql/, tests/
ml_priority/       train, score, bias, explain, monitor, retrain, tests/
dashboard/         Flask app, templates/, static/
chatbot/backend/   app/, router/, faq/, parser/, rag/, sql_model/, answer/, cache/, monitoring/, eval/, tests/
chatbot/training/  sqlcoder QLoRA script, training_data.jsonl, SLURM job
chatbot/frontend/  static HTML client
infra/             docker-compose.airflow.yml, Dockerfiles, setup scripts
.github/workflows/ CI and deploy
docs/              PLAN.md, ARCHITECTURE.md
```

## Data flow
Boston 311 CKAN API (data.boston.gov) -> Airflow -> GCS raw JSONL -> BigQuery staging -> BigQuery production
-> serving tables and feature tables -> priority model scores -> Flask dashboard
-> chatbot (FastAPI) queries BigQuery

## Source schemas
All downstream code (features, model, dashboard, chatbot) uses the canonical schema = the legacy column names.

| Source | Resource ID | Coverage |
|---|---|---|
| Legacy 2025 | 9d7c2214-4709-478a-a2e8-fb2020a5bb94 | Full year, frozen |
| Legacy 2026 | 1a0b420d-99f1-4887-9851-990b2a5a6e17 | 2026-01-01 to the cutover (~2026-11-10) |
| NEW SYSTEM | 254adca6-64ab-4c5c-9fc0-a6da622be185 | New CRM, live (date range to confirm) |

Proposed column mapping, new to canonical (VERIFY values before relying on it):
| Canonical (legacy) | NEW SYSTEM |
|---|---|
| case_enquiry_id | case_id |
| open_dt | open_date |
| closed_dt | close_date |
| sla_target_dt | target_close_date |
| on_time | on_time |
| case_status | case_status |
| closure_reason | closure_reason (closure_comments has no legacy equivalent) |
| reason | case_topic (?) |
| type | service_name (?) |
| department | assigned_department (?) |
| queue | assigned_team (?) |
| subject | none, derive from department if possible |
| case_title | none |
| location | full_address |
| location_street_name | street_name |
| location_zipcode | zip_code |
| source | report_source |
| pwd_district | public_works_district |
| neighborhood, city_council_district, fire_district, police_district, ward, precinct, submitted_photo, closed_photo, latitude, longitude | same names |
| neighborhood_services_district | none |
| geom_4326 | derive from latitude/longitude |

Category values (reason, type, department) may use a new taxonomy. The priority model is trained on legacy values, so new values must be mapped or the model retrained on both.

## BigQuery names (original values; set real ones in .env)
| Purpose | Dataset | Table |
|---|---|---|
| Production requests | boston311 | service_requests_2025 |
| Daily staging | boston311 | service_requests_2025_staging_daily |
| Chatbot filtered | boston311 | chatbot |
| Dashboard filtered | boston311 | dashboard |
| Fairness slices | boston311 | bos311_slice_metrics_weekly |
| Bias alerts | boston311 | bos311_bias_alerts_weekly |
| Bias actions | boston311 | bos311_bias_actions_taken |
| Weekly counts | boston311_service | tbl_counts_by_neighborhood_week, tbl_counts_by_department_week |
| Case durations | boston311_service | tbl_case_durations |
| Neighborhoods ref | boston311_service | ref_neighborhoods |
| Training features | boston311_service | tbl_train_features |
| Open case features | boston311_service | v_open_case_features |
| Model scores | boston311_service | cases_ranking_ml |
| Model metrics | monitoring | priority_model_metrics |

## Priority model
Features: neighborhood, reason, department (one hot); hour_of_day, day_of_week, month, neigh_open_14d, prev_repeat_90d_30m, dept_pressure_30d.
Label: y_priority (definition to be recovered). Output: priority_score, top ~5% CRITICAL, rank_overall.

## Chatbot pipeline
question -> router (off_topic | procedural | data_query)
- procedural -> FAQ retriever -> answer
- data_query -> parse_query -> retrieve_keywords (FAISS) -> generate_sql (sqlcoder) -> BigQuery (read only) -> generate_answer (Gemini)
Every step logs timing to monitoring. Results cached by normalized question.
