"""
DAG 1 — Daily Ingestion (1 AM)
Incremental load từ PostgreSQL source vào DuckDB raw layer.

Task sequence:
  extract_load_postgres_to_duckdb
        ↓
  validate_raw_row_counts

Retry: 2 lần, delay 5 phút mỗi lần.
"""

import sys
import logging
from datetime import datetime, timedelta

# Thêm cả hai path để import hoạt động trong Airflow container
sys.path.insert(0, '/opt/airflow')
sys.path.insert(0, '/opt/airflow/ingestion')

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator

log = logging.getLogger(__name__)


# ── Failure callback ──────────────────────────────────────────────────────────
def on_failure_log(context):
    """Log failure details to Airflow log and append to a failure log file."""
    dag_id = context['dag'].dag_id
    task_id = context['task_instance'].task_id
    execution_date = context['execution_date']
    exception = context.get('exception', 'unknown')

    message = (
        f"[FAILURE] DAG={dag_id} TASK={task_id} "
        f"execution_date={execution_date} error={exception}"
    )
    log.error(message)

    # Persist to file for downstream alerting
    try:
        with open('/opt/airflow/data/pipeline_failures.log', 'a') as f:
            f.write(message + '\n')
    except Exception as e:
        log.warning(f"Could not write failure log: {e}")


# ── Default args ──────────────────────────────────────────────────────────────
default_args = {
    'owner': 'analytics_engineer',
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'retry_exponential_backoff': False,
    'on_failure_callback': on_failure_log,
}


# ── Callable: wraps run_incremental_load và push stats to XCom ────────────────
def run_ingestion(**context):
    """Import lazily to avoid module-level failures during DAG parse."""
    from ingestion.extract_load import run_incremental_load
    stats = run_incremental_load()
    log.info(f"Ingestion stats: {stats}")
    # Push stats for downstream task visibility
    context['ti'].xcom_push(key='ingestion_stats', value=stats)
    return stats


# ── DAG definition ────────────────────────────────────────────────────────────
with DAG(
    dag_id='daily_ingestion',
    default_args=default_args,
    description='Incremental load từ PostgreSQL source vào DuckDB raw layer',
    schedule_interval='0 1 * * *',   # 1 AM daily
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,               # prevent concurrent runs
    tags=['ingestion', 'postgres', 'duckdb'],
) as dag:

    extract_load = PythonOperator(
        task_id='extract_load_postgres_to_duckdb',
        python_callable=run_ingestion,
    )

    validate_raw = BashOperator(
        task_id='validate_raw_row_counts',
        bash_command=r"""
python - << 'EOF'
import duckdb, sys
con = duckdb.connect('/opt/airflow/data/warehouse/olist.duckdb')

tables = con.execute(
    "SELECT table_name FROM information_schema.tables WHERE table_schema = 'raw_olist'"
).fetchdf()

print("Raw tables found:", tables['table_name'].tolist())

expected = 10   # 9 original + marketing_qualified_leads + closed_deals
actual = len(tables)
if actual < expected:
    print(f"VALIDATION FAILED: expected at least {expected} tables, got {actual}", file=sys.stderr)
    sys.exit(1)

orders_count = con.execute("SELECT COUNT(*) FROM raw_olist.orders").fetchone()[0]
print(f"raw_olist.orders row count: {orders_count}")
if orders_count == 0:
    print("VALIDATION FAILED: orders table is empty", file=sys.stderr)
    sys.exit(1)

mql_count = con.execute("SELECT COUNT(*) FROM raw_olist.marketing_qualified_leads").fetchone()[0]
print(f"raw_olist.marketing_qualified_leads row count: {mql_count}")
if mql_count == 0:
    print("VALIDATION FAILED: marketing_qualified_leads table is empty", file=sys.stderr)
    sys.exit(1)

deals_count = con.execute("SELECT COUNT(*) FROM raw_olist.closed_deals").fetchone()[0]
print(f"raw_olist.closed_deals row count: {deals_count}")
if deals_count == 0:
    print("VALIDATION FAILED: closed_deals table is empty", file=sys.stderr)
    sys.exit(1)

print("Validation PASSED")
EOF
        """,
    )

    extract_load >> validate_raw
