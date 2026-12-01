"""Daily ingestion: recent cases from legacy 2026 and NEW SYSTEM, merged into production.

create_target_if_missing >> fetch_daily_data >> check_nonempty >> upload_to_gcs
>> load_to_bq_staging >> merge_to_target >> cleanup_local_file

cleanup_local_file deletes the /tmp file whatever happened upstream. It is a
teardown task, so a failed upstream task still marks the run failed (a plain
all_done leaf would let the run show success).
"""

from datetime import datetime, timedelta

from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import GCSToBigQueryOperator
from airflow.providers.google.cloud.transfers.local_to_gcs import LocalFilesystemToGCSOperator
from airflow.providers.standard.operators.python import PythonOperator, ShortCircuitOperator
from airflow.sdk import DAG

from common.config import get_settings
from pipelines.src import dag_utils
from pipelines.src.email_alerts import on_dag_failure, on_dag_success

settings = get_settings()
tables = settings.tables
storage = settings.storage

TARGET_FQN = tables.production_fqn
STAGING_FQN = tables.raw_fqn(tables.staging_daily)

LOCAL_PATH = "/tmp/boston311_daily_{{ ds_nodash }}.jsonl"
GCS_OBJECT = f"{storage.raw_prefix}/{{{{ ds }}}}/boston311_daily_{{{{ ds_nodash }}}}.jsonl"

default_args = {
    "owner": "boston311",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="boston311_daily",
    default_args=default_args,
    start_date=datetime(2025, 10, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["boston311", "bigquery", "gcs", "daily"],
    on_success_callback=on_dag_success,
    on_failure_callback=on_dag_failure,
) as dag:
    create_target_table = BigQueryInsertJobOperator(
        task_id="create_target_if_missing",
        configuration={
            "query": {"query": dag_utils.create_target_sql(TARGET_FQN), "useLegacySql": False}
        },
        project_id=settings.project_id,
        location=settings.bq_location,
    )

    fetch_recent = PythonOperator(
        task_id="fetch_daily_data",
        python_callable=dag_utils.fetch_daily,
        op_kwargs={"path": LOCAL_PATH},
    )

    check_nonempty = ShortCircuitOperator(
        task_id="check_nonempty",
        python_callable=dag_utils.file_has_rows,
        op_kwargs={"path": LOCAL_PATH},
        # Skip only the load chain; the cleanup task keeps its own trigger rule.
        ignore_downstream_trigger_rules=False,
    )

    upload_to_gcs = LocalFilesystemToGCSOperator(
        task_id="upload_to_gcs",
        src=LOCAL_PATH,
        dst=GCS_OBJECT,
        bucket=storage.bucket,
        mime_type="application/json",
    )

    load_to_bq_staging = GCSToBigQueryOperator(
        task_id="load_to_bq_staging",
        bucket=storage.bucket,
        source_objects=[GCS_OBJECT],
        destination_project_dataset_table=STAGING_FQN,
        schema_fields=dag_utils.schema_fields(),
        autodetect=False,
        source_format="NEWLINE_DELIMITED_JSON",
        write_disposition="WRITE_TRUNCATE",
        create_disposition="CREATE_IF_NEEDED",
        max_bad_records=50,
        project_id=settings.project_id,
        location=settings.bq_location,
    )

    merge_to_target = BigQueryInsertJobOperator(
        task_id="merge_to_target",
        configuration={
            "query": {
                "query": dag_utils.merge_sql(STAGING_FQN, TARGET_FQN),
                "useLegacySql": False,
            }
        },
        project_id=settings.project_id,
        location=settings.bq_location,
        # One slot shared with the weekly overwrite: never write production at once.
        pool=dag_utils.PRODUCTION_POOL,
    )

    # as_teardown() below sets trigger_rule to all_done_setup_success, which
    # with no setup task acts as all_done: it runs after failures and skips too.
    cleanup_local_file = PythonOperator(
        task_id="cleanup_local_file",
        python_callable=dag_utils.remove_local_file,
        op_kwargs={"path": LOCAL_PATH},
        retries=0,
    )

    (
        create_target_table
        >> fetch_recent
        >> check_nonempty
        >> upload_to_gcs
        >> load_to_bq_staging
        >> merge_to_target
        >> cleanup_local_file.as_teardown()
    )
