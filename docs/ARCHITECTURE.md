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
