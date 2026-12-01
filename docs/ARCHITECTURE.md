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
| Legacy 2026 | 1a0b420d-99f1-4887-9851-990b2a5a6e17 | 2026-01-01 to the final cutover (2026-11-10 16:20) |
| NEW SYSTEM | 254adca6-64ab-4c5c-9fc0-a6da622be185 | 2025-08-01 to today, live |

Column mapping, new to canonical (implemented in `pipelines/src/normalize.py`):
| Canonical (legacy) | NEW SYSTEM |
|---|---|
| case_enquiry_id | case_id. STRING in both sources (NEW ids look like `BCS-00240446`) |
| open_dt | open_date |
| closed_dt | close_date |
| sla_target_dt | target_close_date |
| on_time | on_time (same ONTIME / OVERDUE values) |
| case_status | case_status: Closed -> Closed; In progress, Create, Submit, Needs Reallocation, Error -> Open (none of these has a close_date) |
| closure_reason | closure_reason (closure_comments has no legacy equivalent) |
| type, reason | service_name via the category lookup (case_topic always equals service_name) |
| subject, department | assigned_department via the category lookup |
| queue | assigned_team |
| case_title | none (NULL) |
| location | full_address (format differs: commas vs double spaces) |
| location_street_name | street_number + street_name (legacy includes the house number) |
| location_zipcode | zip_code |
| source | report_source (values differ: BOS311 / Call vs legacy app and call names) |
| pwd_district | public_works_district, numeric values zero padded ("3" -> "03"); subdistricts such as 6A/7B kept as published |
| ward | ward as "Ward N" |
| precinct | ward and precinct as "WWPP" (21, 7 -> "2107") |
| neighborhood | neighborhood via the lookup (legacy groupings) |
| neighborhood_detail | new column: the NEW neighborhood name as published; NULL for legacy rows |
| city_council_district, fire_district, police_district, submitted_photo, closed_photo, latitude, longitude | same names (numbers cast to text where legacy stores text) |
| neighborhood_services_district | none (NULL) |
| geom_4326 | EWKB hex point (SRID 4326) from latitude/longitude, same encoding as legacy |
| source_system | new column: `legacy` or `new` |

### Findings (checked 2026-11-29)
- Legacy 2026 has 191,730 rows, open_dt 2026-01-01 to 2026-11-10 16:20:23 (the final cutover). No new cases after that.
- NEW SYSTEM has ~99K rows from 2025-08-01. It is not a partial pilot: Boston moved whole categories to the new CRM one group at a time, and each category disappears from legacy when it moves. Examples of the last legacy month: Animal Issues 2025-06, Street Lights 2025-10, Trees 2025-10, Park Maintenance 2026-03, Street Cleaning / Sanitation / Highway Maintenance 2026-06, Code Enforcement 2026-08, Signs & Signals 2026-09, parking enforcement 2026-10, Housing / Building / Health 2026-11.
- Case IDs differ between systems, so cross-source dedup by ID is not possible.
- Both sources store naive Boston local time. Evidence: legacy `closure_reason` text embeds the zone ("Closed date : ... EDT 2026") and matches closed_dt; NEW call volume peaks 8am-4pm like legacy, and times written in NEW closure comments match close_date. No conversion is needed to compare them.
- NEW `service_name` uses new labels (e.g. "Pothole", "Illegal Parking") that differ from legacy `type` labels. There is no equivalent of the legacy `reason` grouping.
- NEW `assigned_department` uses full names with codes, e.g. "Public Works Department (PWD)". Legacy has `subject` (full name) and `department` (short code).
- NEW neighborhoods are finer than legacy (Allston and Brighton separate, North End, Chinatown, Bay Village, ...). Legacy groups them (e.g. "Allston / Brighton", "Downtown / Financial District").
- The CKAN 2025 resource stores open_dt as text, the 2026 resources as timestamp. CKAN SQL blocks EXTRACT; use `left(open_dt::text, 7)` for months.

### Source rule: union
`pipelines/src/source_rule.py`.
- Keep every legacy row and every NEW row; drop nothing. Case IDs never collide (numeric vs `BCS-...`), so the union needs no dedup across sources.
- Why: in the months a category was changing over, both systems hold different cases. Example: Code Enforcement July 2026 has 338 legacy + 3,028 NEW cases, and the combined 3,366 matches a normal month. A cutoff rule (legacy before the move, NEW after) dropped about 11,400 real NEW cases.
- Category = legacy `reason` (NEW rows get it from the category lookup); used by the guard below and by features.

**Duplicate guard.** `python -m pipelines.src.source_rule check` fetches both sources from 2025-01-01, normalizes them, and judges only mixed category-months, where both systems have cases (a single-source month cannot hold cases entered in both systems). For each, the combined total (legacy + NEW) is compared with the same month a year earlier; more than 30% above it is flagged. Flags already checked by hand are listed in `pipelines/sql/guard_reviewed.csv` (category, month, reviewed_date, note); they are still printed, but the command exits 1 only for a flag missing from that file. Single-system months above the threshold are printed as warnings and never fail (they come from demand swings or from the lookup grouping, not duplicates). Months whose year-earlier total is under 50 cases are skipped (small categories swing more than 30% on their own), and the current partial month is not judged. A flag means the category needs a look for cases entered in both systems; it is not proof of duplicates (demand can also rise, e.g. a snowy March).

**Move date diagnostics.** `python -m pipelines.src.source_rule derive` writes `pipelines/sql/category_move_dates.csv`: for each category, the last month it appears in legacy and the latest legacy open_dt in that month (trailing months below 2% of the category's busiest month are noted as stragglers). The `*` row is the overall cutover, legacy MAX(open_dt). These are for reference only and do not filter rows.

### Category lookup
`pipelines/sql/category_lookup.csv` (seed CSV loaded to BigQuery), reviewed by Hari on 2026-11-29. One row per NEW value, keyed by `source_field`:
- `service_name` -> legacy `type`, `reason`
- `assigned_department` -> legacy `subject`, `department`
- `neighborhood` -> legacy neighborhood grouping (the NEW name is kept in `neighborhood_detail`)

Principle: map to the values legacy data actually recorded, since the model learned those (e.g. Animal Care & Control -> department INFO, the code legacy used for animal cases). Reasons come from each legacy type's most common reason. Neighborhood groupings come from a ward/precinct crosswalk: the legacy grouping with most cases in the same precincts. Service names with no reasonable legacy match map to 'Other' (2.3% of NEW volume). The `match` column (exact / close / approx / none) and `note` record confidence.
The priority model trains on legacy data as in the original; new-system open cases are scored after passing through the lookup.

## Ingestion DAGs
`pipelines/dags/` (Airflow 3), task code in `pipelines/src/dag_utils.py`. Both DAGs: fetch from CKAN, normalize to the canonical schema, write one local JSONL file with `_ingested_at`, upload to `gs://<bucket>/<raw_prefix>/<ds>/`, load to a staging table with an explicit schema, then update production. Both email on success and failure (`pipelines/src/email_alerts.py`; SMTP from `MONITOR_SMTP_*`, recipients from `B311_ALERT_TO`).

| DAG | Schedule | Sources | Into production |
|---|---|---|---|
| `boston311_daily` | daily | legacy 2026 (`open_dt`) and NEW SYSTEM (`open_date`), last `B311_DAILY_LOOKBACK_DAYS` (28) | MERGE on case_enquiry_id, newest `_ingested_at` wins |
| `boston311_weekly` | Mon 04:00 UTC | every row of the history years, legacy 2026, NEW SYSTEM | ROW_NUMBER dedup on case_enquiry_id, TRUNCATE, INSERT |

Production schema = canonical columns + `_ingested_at`, partitioned by `DATE(_ingested_at)`. Types as in the original table except `case_enquiry_id` STRING; the original `_full_text` (CKAN search column) is dropped since nothing reads it. `open_dt`, `sla_target_dt` and `closed_dt` are converted from Boston local time (America/New_York) to true UTC at load, so TIMESTAMP means what it says and comparisons with `CURRENT_TIMESTAMP()` are right. The original loaded the local times as if they were UTC. In the repeated hour when clocks fall back, the first (EDT) reading is used. Local hour, weekday, month or date must name the zone: `EXTRACT(HOUR FROM open_dt AT TIME ZONE "America/New_York")`, `DATE(open_dt, "America/New_York")`; a plain `DATE(open_dt)` gives the UTC date. Canonical records in Python stay local; the weekly guard converts the file back to local before counting months.

Schedules are UTC: daily at 00:00, weekly Mondays at 04:00. The two DAGs never write production at the same time: `merge_to_target` and `overwrite_to_target` share the one-slot pool `boston311_production`, so whichever comes second waits, even when a run is slow, retries or is triggered by hand. Fetching and the staging loads (separate tables) may still run side by side. `airflow-init` creates the pool locally; on Composer it must be created once (`airflow pools set boston311_production 1 ...`).

The weekly `duplicate_guard` task runs `source_rule.run_guard` on the weekly file (rows from 2025-01-01, as the CLI does). Flags missing from `guard_reviewed.csv` send an alert email and fail that task; the load does not wait for it.

Local Airflow: `infra/docker-compose.airflow.yml` (LocalExecutor, Postgres, image from `infra/airflow.Dockerfile`). DAGs, `pipelines/`, `common/` and the gcloud ADC file are mounted read only; settings come from the repo `.env`, passed with `docker compose --env-file .env` so compose can also fill `B311_PROJECT_ID` into the `google_cloud_default` connection (`AIRFLOW_CONN_GOOGLE_CLOUD_DEFAULT`: project only, no key file, so the provider uses the ADC file at `GOOGLE_APPLICATION_CREDENTIALS`). Airflow 3 creates no default connections. `python -m pipelines.src.check_airflow_gcp`, run in a container, checks the ADC file, the connection, the hook's project and a token refresh. Tasks hand the file over through `/tmp`, which works because the LocalExecutor runs every task in the scheduler container. A final `cleanup_local_file` task deletes the file. It is an Airflow teardown task, so it runs even after an upstream failure or skip, and a failed upstream task still marks the run failed (a plain `all_done` leaf task would let the run show success).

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
