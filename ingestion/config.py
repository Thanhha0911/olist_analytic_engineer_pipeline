import os
from dotenv import load_dotenv

current_dir = os.path.dirname(os.path.abspath(__file__))
project_root = os.path.dirname(current_dir)
env_path = os.path.join(project_root, 'docker', '.env')

load_dotenv(env_path)

POSTGRES_SOURCE = {
    "host": os.getenv("POSTGRES_SOURCE_HOST", "localhost"),
    "port": int(os.getenv("POSTGRES_SOURCE_PORT", 5432)),
    "database": os.getenv("POSTGRES_SOURCE_DB", "olist_source"),
    "user": os.getenv("POSTGRES_SOURCE_USER", "olist_user"),
    "password": os.getenv("POSTGRES_SOURCE_PASSWORD", "olist_pass"),
}

raw_duckdb_path = os.getenv("DUCKDB_PATH", "../data/warehouse/olist.duckdb")
# Resolve relative to docker directory since .env is there
DUCKDB_PATH = os.path.normpath(os.path.join(project_root, "docker", raw_duckdb_path))
RAW_CSV_DIR = os.path.join(project_root, "data", "raw_csv")
