"""Daily UTC source partitions; retries are safe because ingestion uses keyed MERGE."""
from datetime import datetime, timedelta, timezone
import os
import shlex

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

CLI = shlex.quote(os.environ.get("RETAIL_CLI", "/opt/retail-venv/bin/retail"))

with DAG(
    dag_id='retail_daily',
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule='0 6 * * *',
    catchup=False,
    max_active_runs=1,
    default_args={'retries': 2, 'retry_delay': timedelta(minutes=1)},
    tags=['retail', 'dbt', 'portfolio'],
    description='Source extract → transactional raw upserts → tested dbt marts → KPI export',
) as dag:
    # ds is Airflow's formatted logical date, never a free-form dag_run.conf value.
    date_args = '--start {{ ds }} --end {{ ds }}'
    generate = BashOperator(task_id='extract', bash_command=(
        CLI + ' generate ' + date_args))
    load = BashOperator(task_id='load_raw', bash_command=(
        CLI + ' load --target "$DBT_TARGET" ' + date_args))
    transform = BashOperator(task_id='build_and_test', bash_command=(
        CLI + ' build --target "$DBT_TARGET"'))
    export = BashOperator(task_id='export_kpis', bash_command=(
        CLI + ' report --target "$DBT_TARGET"'))
    generate >> load >> transform >> export
