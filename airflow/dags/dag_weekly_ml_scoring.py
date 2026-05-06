"""
DAG 3 — Weekly ML Scoring (Sunday 3 AM)
Load features từ DuckDB, score delivery delay predictions, write kết quả back.

Task sequence:
  load_features_to_parquet
        ↓
  run_ml_scoring
        ↓
  write_predictions_to_duckdb
        ↓
  validate_prediction_distribution

Graceful handling: nếu model file chưa tồn tại (chưa train), task run_ml_scoring
sẽ log warning và skip predictions thay vì crash toàn bộ pipeline.
"""

import logging
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

log = logging.getLogger(__name__)

DUCKDB_PATH    = '/opt/airflow/data/warehouse/olist.duckdb'
FEATURES_PATH  = '/opt/airflow/data/ml_features.parquet'
PREDICTIONS_PATH = '/opt/airflow/data/ml_predictions.parquet'
MODEL_PATH     = '/opt/airflow/ml/models/delivery_delay_v1.pkl'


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
    'retry_delay': timedelta(minutes=5),
    'on_failure_callback': on_failure_log,
}


# ── Task callables ────────────────────────────────────────────────────────────
def load_features_to_parquet(**context):
    """Extract int_delivery_sla feature table from DuckDB → parquet."""
    import duckdb
    import pandas as pd

    log.info(f"Connecting to DuckDB: {DUCKDB_PATH}")
    con = duckdb.connect(DUCKDB_PATH, read_only=True)

    df = con.execute("""
        SELECT
            order_id,
            purchase_day_of_week,
            purchase_month,
            seller_state,
            customer_state,
            total_weight_g,
            total_volume_cm3,
            category_count,
            seller_historical_delay_rate,
            is_delayed          -- target for validation
        FROM main_intermediate.int_delivery_sla
    """).fetchdf()

    con.close()

    os.makedirs(os.path.dirname(FEATURES_PATH), exist_ok=True)
    df.to_parquet(FEATURES_PATH, index=False)
    log.info(f"Saved {len(df)} feature rows to {FEATURES_PATH}")
    context['ti'].xcom_push(key='feature_row_count', value=len(df))


def run_ml_scoring(**context):
    """Load trained model and generate predictions. Skips gracefully if model missing."""
    import pandas as pd

    if not os.path.exists(MODEL_PATH):
        log.warning(
            f"Model not found at {MODEL_PATH}. "
            "Skipping scoring — train model first with ml/train_model.py"
        )
        context['ti'].xcom_push(key='scoring_skipped', value=True)
        return

    import pickle
    import numpy as np

    log.info(f"Loading model from {MODEL_PATH}")
    with open(MODEL_PATH, 'rb') as f:
        model = pickle.load(f)

    df = pd.read_parquet(FEATURES_PATH)

    feature_cols = [
        'purchase_day_of_week', 'purchase_month',
        'total_weight_g', 'total_volume_cm3', 'category_count',
        'seller_historical_delay_rate'
    ]

    # Encode categorical state columns
    df['seller_state_enc']   = df['seller_state'].astype('category').cat.codes
    df['customer_state_enc'] = df['customer_state'].astype('category').cat.codes
    feature_cols += ['seller_state_enc', 'customer_state_enc']

    X = df[feature_cols].fillna(0)
    df['predicted_delay_proba'] = model.predict_proba(X)[:, 1]
    df['predicted_is_delayed']  = (df['predicted_delay_proba'] >= 0.5).astype(int)

    result = df[['order_id', 'predicted_delay_proba', 'predicted_is_delayed', 'is_delayed']]
    result.to_parquet(PREDICTIONS_PATH, index=False)

    accuracy = (df['predicted_is_delayed'] == df['is_delayed']).mean()
    log.info(f"Scoring complete — {len(df)} orders, accuracy={accuracy:.3f}")
    context['ti'].xcom_push(key='scoring_skipped', value=False)
    context['ti'].xcom_push(key='model_accuracy', value=round(float(accuracy), 4))


def write_predictions_to_duckdb(**context):
    """Write predictions parquet back into DuckDB as ml_predictions.delivery_delay."""
    import duckdb
    import pandas as pd

    scoring_skipped = context['ti'].xcom_pull(
        task_ids='run_ml_scoring', key='scoring_skipped'
    )
    if scoring_skipped:
        log.warning("Scoring was skipped — no predictions to write.")
        return

    df = pd.read_parquet(PREDICTIONS_PATH)
    df['scored_at'] = datetime.now()

    con = duckdb.connect(DUCKDB_PATH)
    con.execute("CREATE SCHEMA IF NOT EXISTS ml_predictions")
    con.execute("DROP TABLE IF EXISTS ml_predictions.delivery_delay")
    con.execute(
        "CREATE TABLE ml_predictions.delivery_delay AS SELECT * FROM df"
    )
    row_count = con.execute(
        "SELECT COUNT(*) FROM ml_predictions.delivery_delay"
    ).fetchone()[0]
    con.close()

    log.info(f"Written {row_count} prediction rows to ml_predictions.delivery_delay")


def validate_prediction_distribution(**context):
    """Sanity check prediction distribution — alert if >90% predicted delayed (drift signal)."""
    import duckdb

    scoring_skipped = context['ti'].xcom_pull(
        task_ids='run_ml_scoring', key='scoring_skipped'
    )
    if scoring_skipped:
        log.warning("Scoring was skipped — skipping prediction validation.")
        return

    con = duckdb.connect(DUCKDB_PATH, read_only=True)
    stats = con.execute("""
        SELECT
            COUNT(*)                                           as total,
            SUM(predicted_is_delayed)                         as predicted_delayed,
            ROUND(AVG(predicted_delay_proba) * 100, 2)        as avg_delay_proba_pct,
            ROUND(AVG(predicted_is_delayed)  * 100, 2)        as pct_predicted_delayed
        FROM ml_predictions.delivery_delay
    """).fetchdf()
    con.close()

    log.info(f"Prediction stats:\n{stats.to_string(index=False)}")

    pct_delayed = stats['pct_predicted_delayed'].iloc[0]
    if pct_delayed > 90:
        raise ValueError(
            f"ANOMALY: {pct_delayed}% of orders predicted as delayed (>90% threshold). "
            "Possible model drift — review training data."
        )
    if pct_delayed < 1:
        raise ValueError(
            f"ANOMALY: only {pct_delayed}% of orders predicted as delayed (<1% threshold). "
            "Possible scoring error — check feature pipeline."
        )

    log.info(f"Validation PASSED — {pct_delayed}% predicted delayed (expected 5–50%)")


# ── DAG definition ────────────────────────────────────────────────────────────
with DAG(
    dag_id='weekly_ml_scoring',
    default_args=default_args,
    description='Weekly delivery delay ML scoring using DuckDB features',
    schedule_interval='0 3 * * 0',   # 3 AM every Sunday
    start_date=datetime(2024, 1, 7),
    catchup=False,
    max_active_runs=1,
    tags=['ml', 'scoring', 'duckdb'],
) as dag:

    t1_load_features = PythonOperator(
        task_id='load_features_to_parquet',
        python_callable=load_features_to_parquet,
    )

    t2_run_scoring = PythonOperator(
        task_id='run_ml_scoring',
        python_callable=run_ml_scoring,
    )

    t3_write_predictions = PythonOperator(
        task_id='write_predictions_to_duckdb',
        python_callable=write_predictions_to_duckdb,
    )

    t4_validate = PythonOperator(
        task_id='validate_prediction_distribution',
        python_callable=validate_prediction_distribution,
    )

    t1_load_features >> t2_run_scoring >> t3_write_predictions >> t4_validate
