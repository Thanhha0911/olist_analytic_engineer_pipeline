"""
DAG 2 — dbt Transform (2 AM)
Chạy toàn bộ dbt pipeline sau khi ingestion hoàn thành.

Task sequence:
  wait_for_ingestion          ← ExternalTaskSensor
        ↓
  dbt_run_staging
        ↓
  dbt_test_staging            ← FAIL HERE = downstream tasks bị skip tự động
        ↓
  dbt_run_intermediate
        ↓
  dbt_run_marts
        ↓
  dbt_test_marts
        ↓
  dbt_docs_generate

Retry: 1 lần, delay 3 phút.
"""

import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.sensors.external_task import ExternalTaskSensor

log = logging.getLogger(__name__)

# ── Constants ─────────────────────────────────────────────────────────────────
DBT_PROJECT_DIR  = '/opt/airflow/dbt'
DBT_PROFILES_DIR = '/opt/airflow/dbt'
DBT_BASE_CMD     = f'dbt --no-use-colors --profiles-dir {DBT_PROFILES_DIR} --project-dir {DBT_PROJECT_DIR}'


# ── Failure callback ──────────────────────────────────────────────────────────
def on_failure_log(context):
    dag_id   = context['dag'].dag_id
    task_id  = context['task_instance'].task_id
    exc_date = context['execution_date']
    error    = context.get('exception', 'unknown')
    message  = f"[FAILURE] DAG={dag_id} TASK={task_id} date={exc_date} error={error}"
    log.error(message)
    try:
        with open('/opt/airflow/data/pipeline_failures.log', 'a') as f:
            f.write(message + '\n')
    except Exception as e:
        log.warning(f"Could not write failure log: {e}")


# ── Default args ──────────────────────────────────────────────────────────────
default_args = {
    'owner': 'analytics_engineer',
    'retries': 1,
    'retry_delay': timedelta(minutes=3),
    'on_failure_callback': on_failure_log,
}


# ── DAG definition ────────────────────────────────────────────────────────────
with DAG(
    dag_id='dbt_transform',
    default_args=default_args,
    description='dbt staging → intermediate → marts transform pipeline',
    schedule_interval='0 2 * * *',   # 2 AM daily, runs after ingestion (1 AM)
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=['dbt', 'transform', 'duckdb'],
) as dag:

    # ── 1. Wait for ingestion DAG's last task ─────────────────────────────────
    wait_for_ingestion = ExternalTaskSensor(
        task_id='wait_for_ingestion',
        external_dag_id='daily_ingestion',
        external_task_id='validate_raw_row_counts',
        # ingestion is scheduled 1h before transform → look back 1h
        execution_delta=timedelta(hours=1),
        timeout=3600,        # wait at most 1h
        poke_interval=60,    # check every minute
        mode='reschedule',   # release worker slot while waiting
        soft_fail=False,
    )

    # ── 2. dbt run staging ────────────────────────────────────────────────────
    dbt_run_staging = BashOperator(
        task_id='dbt_run_staging',
        bash_command=f'{DBT_BASE_CMD} run --select staging',
    )

    # ── 3. dbt test staging (GATE — fail here blocks everything downstream) ───
    dbt_test_staging = BashOperator(
        task_id='dbt_test_staging',
        bash_command=f'{DBT_BASE_CMD} test --select staging',
    )

    # ── 4. dbt run intermediate ───────────────────────────────────────────────
    dbt_run_intermediate = BashOperator(
        task_id='dbt_run_intermediate',
        bash_command=f'{DBT_BASE_CMD} run --select intermediate',
    )

    # ── 5. dbt run marts ─────────────────────────────────────────────────────
    dbt_run_marts = BashOperator(
        task_id='dbt_run_marts',
        bash_command=f'{DBT_BASE_CMD} run --select marts',
    )

    # ── 6. dbt test marts ────────────────────────────────────────────────────
    dbt_test_marts = BashOperator(
        task_id='dbt_test_marts',
        bash_command=f'{DBT_BASE_CMD} test --select marts',
    )

    # ── 7. dbt docs generate ─────────────────────────────────────────────────
    dbt_docs_generate = BashOperator(
        task_id='dbt_docs_generate',
        bash_command=f'{DBT_BASE_CMD} docs generate',
    )

    # ── Task dependencies ─────────────────────────────────────────────────────
    (
        wait_for_ingestion
        >> dbt_run_staging
        >> dbt_test_staging        # GATE: fail here = all downstream tasks skipped
        >> dbt_run_intermediate
        >> dbt_run_marts
        >> dbt_test_marts
        >> dbt_docs_generate
    )
