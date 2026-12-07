"""Airflow DAG: ingestion for lab_results (calls E1's run_ingestion)."""
from common import build_ingestion_dag

dag = build_ingestion_dag("lab_results")
