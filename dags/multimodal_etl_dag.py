"""DAG Apache Airflow orchestrant le flux ETL multimodal (Extract -> Transform -> Quality -> Load)."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from airflow import DAG
from airflow.operators.python import PythonOperator

from data_extractor.application.etl_tasks import (
    run_extract_task,
    run_load_task,
    run_quality_gate_task,
    run_transform_task,
)
from data_extractor.infrastructure.logging_config import configure_logging

DEFAULT_ARGS: dict[str, Any] = {
    "owner": "data_engineering",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def _extract_callable(**context: Any) -> dict[str, Any]:
    """Tâche Airflow 1 : Extraction multimodale paramétrable via dag_run.conf."""
    configure_logging(level="INFO")
    dag_run = context.get("dag_run")
    conf: dict[str, Any] = (dag_run.conf or {}) if dag_run is not None else {}
    run_tag = str(context.get("ds_nodash", "manual"))

    sources = conf.get("sources", ["rss_les_decodeurs", "fakeddit"])
    max_items = int(conf.get("max_items", 10))
    download_images = bool(conf.get("download_images", False))
    skip_image_check = bool(conf.get("skip_image_check", False))
    rate_limit = float(conf.get("rate_limit", 1.0))
    newsdata_max_pages = int(conf.get("newsdata_max_pages", 1))
    fakeddit_split = str(conf.get("fakeddit_split", "validate"))
    seed = int(conf.get("seed", 42))

    return run_extract_task(
        sources=sources,
        output_dir=f"/opt/airflow/data/airflow_runs/{run_tag}/raw",
        max_items=max_items,
        language=str(conf.get("language", "fr")),
        query=conf.get("query"),
        download_images=download_images,
        verify_images=not skip_image_check,
        rate_limit_delay_s=rate_limit,
        newsdata_max_pages=newsdata_max_pages,
        fakeddit_dir="/opt/airflow/data/Fakeddit",
        fakeddit_split=fakeddit_split,
        seed=seed,
    )


def _transform_callable(**context: Any) -> dict[str, Any]:
    """Tâche Airflow 2 : Transformation reproductible (reprise directe Étape 3)."""
    configure_logging(level="INFO")
    ti = context["ti"]
    dag_run = context.get("dag_run")
    conf: dict[str, Any] = (dag_run.conf or {}) if dag_run is not None else {}
    run_tag = str(context.get("ds_nodash", "manual"))

    extract_meta = ti.xcom_pull(task_ids="extract_multimodal_data")
    return run_transform_task(
        raw_json_path=extract_meta["raw_json_path"],
        processed_dir=f"/opt/airflow/data/airflow_runs/{run_tag}/processed",
        min_text_words=int(conf.get("min_text_words", 3)),
        only_multimodal=bool(conf.get("only_multimodal", False)),
    )


def _quality_gate_callable(**context: Any) -> dict[str, Any]:
    """Tâche Airflow 3 : Contrôle qualité avant écriture en base PostgreSQL."""
    configure_logging(level="INFO")
    ti = context["ti"]
    transform_meta = ti.xcom_pull(task_ids="transform_and_validate_data")
    return run_quality_gate_task(transform_meta=transform_meta, min_records=1)


def _load_callable(**context: Any) -> dict[str, Any]:
    """Tâche Airflow 4 : Chargement idempotent et chiffré dans PostgreSQL 18 (rôle etl_writer)."""
    configure_logging(level="INFO")
    ti = context["ti"]
    extract_meta = ti.xcom_pull(task_ids="extract_multimodal_data") or {}
    transform_meta = ti.xcom_pull(task_ids="transform_and_validate_data")
    quality_meta = ti.xcom_pull(task_ids="quality_gate_check") or {}
    run_id = str(context.get("run_id", "manual_run"))

    task_durations = {
        "extract_s": float(extract_meta.get("duration_s", 0.0)),
        "transform_s": float(transform_meta.get("duration_s", 0.0)),
        "quality_s": float(quality_meta.get("duration_s", 0.0)),
    }
    return run_load_task(
        transformed_json_path=transform_meta["transformed_json_path"],
        run_id=run_id,
        task_durations=task_durations,
    )


with DAG(
    dag_id="multimodal_etl_pipeline",
    description="ETL multimodal automatisé : Extraction (RSS/API/Fakeddit) -> Transformation -> Contrôle qualité -> PostgreSQL 18 sécurisé",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["multimodal", "etl", "nlp", "vision", "postgresql"],
) as dag:
    extract_task = PythonOperator(
        task_id="extract_multimodal_data",
        python_callable=_extract_callable,
    )

    transform_task = PythonOperator(
        task_id="transform_and_validate_data",
        python_callable=_transform_callable,
    )

    quality_gate_task = PythonOperator(
        task_id="quality_gate_check",
        python_callable=_quality_gate_callable,
    )

    load_task = PythonOperator(
        task_id="load_to_postgres_db",
        python_callable=_load_callable,
    )

    extract_task >> transform_task >> quality_gate_task >> load_task
