import psycopg2
import duckdb
import json
import os
from datetime import datetime
from config import POSTGRES_SOURCE, DUCKDB_PATH

def get_pg_connection():
    return psycopg2.connect(**POSTGRES_SOURCE)

def get_duck_connection():
    os.makedirs(os.path.dirname(DUCKDB_PATH), exist_ok=True)
    return duckdb.connect(DUCKDB_PATH)

def setup_duckdb_schemas(duck_conn):
    duck_conn.execute("CREATE SCHEMA IF NOT EXISTS meta;")
    duck_conn.execute("""
        CREATE TABLE IF NOT EXISTS meta.ingestion_watermarks (
            table_name VARCHAR PRIMARY KEY,
            last_watermark TIMESTAMP,
            last_run_at TIMESTAMP,
            rows_loaded INTEGER
        );
    """)
    duck_conn.execute("CREATE SCHEMA IF NOT EXISTS raw_olist;")

def log_run_stats(stats: dict):
    # data/ingestion_log.jsonl
    log_path = os.path.join(os.path.dirname(os.path.dirname(__file__)), 'data', 'ingestion_log.jsonl')
    with open(log_path, 'a') as f:
        if 'timestamp' not in stats:
            stats['timestamp'] = datetime.now().isoformat()
        
        # Convert datetime objects to string for JSON serialization
        def default_serializer(obj):
            if isinstance(obj, datetime):
                return obj.isoformat()
            raise TypeError(f"Type {type(obj)} not serializable")
            
        f.write(json.dumps(stats, default=default_serializer) + '\n')
