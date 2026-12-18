"""Apache Airflow DAG untuk Batch Pipeline SmartIoT-Campus.

Alur dependensi:
  [fetch_outdoor_weather, ingest_maintenance_csv]
      >> validate_raw_layer
      >> run_spark_batch_etl
      >> post_load_dq_gate

Dilengkapi jadwal otomatis (tiap 15 menit), retry 2x (jeda 30 detik),
serta notifikasi error otomatis ke Discord Webhook (`on_failure_callback`).
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import logging
import os
import sys

APP_ROOT = "/opt/airflow/app"
DAGS_ROOT = os.path.dirname(__file__)
for path in (APP_ROOT, DAGS_ROOT):
    if path not in sys.path:
        sys.path.insert(0, path)

from airflow import DAG
from airflow.operators.python import PythonOperator
import boto3
from botocore.config import Config
import psycopg2

from discord_notifier import send_discord_failure_alert
from ingestion.batch_extractors.maintenance_extractor import extract_and_upload_maintenance
from ingestion.batch_extractors.outdoor_weather_extractor import extract_and_upload_outdoor_weather
from processing.batch.spark_batch_etl import run_batch_etl

LOGGER = logging.getLogger("smartiot-batch-dag")

DEFAULT_ARGS = {
    "owner": "smartiot-team",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "on_failure_callback": send_discord_failure_alert,
}


def task_fetch_outdoor_weather(**context) -> str:
    return extract_and_upload_outdoor_weather()


def task_ingest_maintenance_csv(**context) -> str:
    return extract_and_upload_maintenance(count=20)


def task_validate_raw_layer(**context) -> dict[str, int]:
    run_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    bucket = os.getenv("MINIO_BUCKET_RAW", "iot-raw")
    s3 = boto3.client(
        "s3",
        endpoint_url=os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.getenv("MINIO_ROOT_USER", "minio_admin"),
        aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD", "change_me_minio_secret_123"),
        region_name="us-east-1",
        config=Config(s3={"addressing_style": "path"}),
    )

    weather_keys = s3.list_objects_v2(Bucket=bucket, Prefix=f"outdoor_weather/dt={run_date}/").get("KeyCount", 0)
    maint_keys = s3.list_objects_v2(Bucket=bucket, Prefix=f"maintenance/dt={run_date}/").get("KeyCount", 0)

    if weather_keys == 0 or maint_keys == 0:
        raise RuntimeError(
            f"Raw batch files belum lengkap untuk {run_date}: weather={weather_keys}, maintenance={maint_keys}"
        )

    LOGGER.info("Raw layer check lulus (weather=%d, maintenance=%d)", weather_keys, maint_keys)
    return {"weather_files": weather_keys, "maintenance_files": maint_keys}


def task_run_spark_batch_etl(**context) -> int:
    run_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    rows_upserted = run_batch_etl(run_date=run_date)
    LOGGER.info("Spark Batch ETL selesai: %d baris ringkasan energi per jam.", rows_upserted)
    return rows_upserted


def task_post_load_dq_gate(**context) -> dict[str, float]:
    dag_run = context.get("dag_run")
    conf = getattr(dag_run, "conf", None) or {}
    simulate_failure = bool(conf.get("simulate_failure", False)) or (
        os.getenv("SIMULATE_FAILURE", "false").lower() == "true"
    )
    if simulate_failure:
        raise RuntimeError("Simulated pipeline failure triggered for Failure Handling test & Discord alert!")

    with psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "smartiot_dw"),
        user=os.getenv("ETL_DB_USER", "etl_writer"),
        password=os.getenv("ETL_DB_PASSWORD", "change_me_etl_writer_pass"),
    ) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM fact_energy_hourly_summary;")
            summary_count = int(cur.fetchone()[0])

            cur.execute(
                """
                SELECT pass_rate_pct
                FROM dq_audit_log
                WHERE pipeline_stage = 'batch'
                ORDER BY run_time DESC
                LIMIT 1;
                """
            )
            row = cur.fetchone()
            pass_rate = float(row[0]) if row else 100.0

    if summary_count == 0:
        raise RuntimeError("DQ Gate gagal: fact_energy_hourly_summary masih 0 baris.")
    if pass_rate < 75.0:
        raise RuntimeError(f"DQ Gate gagal: batch pass_rate_pct={pass_rate}% di bawah batas 75%.")

    LOGGER.info("Post-load DQ Gate lulus (summary_rows=%d, pass_rate=%.2f%%)", summary_count, pass_rate)
    return {"summary_rows": summary_count, "pass_rate_pct": pass_rate}


with DAG(
    dag_id="smartiot_batch_pipeline",
    description="End-to-end SmartIoT batch ingestion, Spark ETL, kWh/Cost KPI & DQ gate",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule="*/15 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["smartiot", "batch", "spark", "dq"],
) as dag:
    fetch_weather = PythonOperator(
        task_id="fetch_outdoor_weather",
        python_callable=task_fetch_outdoor_weather,
    )

    ingest_maintenance = PythonOperator(
        task_id="ingest_maintenance_csv",
        python_callable=task_ingest_maintenance_csv,
    )

    validate_raw = PythonOperator(
        task_id="validate_raw_layer",
        python_callable=task_validate_raw_layer,
    )

    spark_batch = PythonOperator(
        task_id="run_spark_batch_etl",
        python_callable=task_run_spark_batch_etl,
    )

    dq_gate = PythonOperator(
        task_id="post_load_dq_gate",
        python_callable=task_post_load_dq_gate,
    )

    [fetch_weather, ingest_maintenance] >> validate_raw >> spark_batch >> dq_gate
