"""Airflow DAG: orchestrates the full AI data pipeline.

raw -> bronze -> silver -> gold -> dbt marts -> embeddings index.
Daily schedule, no catchup, single active run (idempotent layers make
reruns safe). Each stage is a task; failures retry with backoff.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT = "/opt/ai-data-platform"

default_args = {
    "owner": "thiago",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="ai_data_pipeline",
    description="Ingest docs -> Medallion -> embeddings -> RAG index",
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["ai", "medallion", "rag"],
) as dag:

    ingest = BashOperator(
        task_id="ingest_raw_to_bronze",
        bash_command=f"python {PROJECT}/ingestion/extract.py",
    )

    bronze_to_silver = BashOperator(
        task_id="bronze_to_silver",
        bash_command=f"python {PROJECT}/spark_jobs/bronze_to_silver.py",
    )

    silver_to_gold = BashOperator(
        task_id="silver_to_gold",
        bash_command=f"python {PROJECT}/spark_jobs/silver_to_gold.py",
    )

    dbt_marts = BashOperator(
        task_id="dbt_run_marts",
        bash_command=f"cd {PROJECT}/dbt && dbt run --profiles-dir .",
    )

    build_index = BashOperator(
        task_id="build_vector_index",
        bash_command=f"python {PROJECT}/embeddings/build_index.py",
    )

    build_features = BashOperator(
        task_id="build_feature_store",
        bash_command=(
            f"python {PROJECT}/feature_store/build_features.py && "
            f"cd {PROJECT}/feature_store && feast apply && "
            "feast materialize-incremental $(date -u +%Y-%m-%dT%H:%M:%S)"
        ),
    )

    ingest >> bronze_to_silver >> silver_to_gold >> [dbt_marts, build_index, build_features]
