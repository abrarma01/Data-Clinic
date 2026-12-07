"""Airflow DAG: ingestion for admissions (calls E1's run_ingestion)."""
from common import build_ingestion_dag

dag = build_ingestion_dag("admissions")
