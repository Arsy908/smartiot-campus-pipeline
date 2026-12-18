"""PySpark Batch ETL job untuk SmartIoT-Campus.

Diorkestrasi oleh Apache Airflow setiap 15 menit (atau manual trigger).
Membaca data mentah (outdoor weather JSON, maintenance/tarif CSV, dan arsip
Parquet sensor IoT) dari MinIO `iot-raw`, membersihkan & menolak data invalid
ke `iot-quarantine`, menggabungkan ketiga sumber per ruangan & jam, lalu
menghitung total kWh, estimasi biaya listrik (IDR), dan Efficiency Score ke PostgreSQL.
"""

from __future__ import annotations

import argparse
import csv
from datetime import datetime, timezone
import io
import json
import logging
import os
import sys

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from processing.batch.dq_rules import (
    POWER_MAX,
    POWER_MIN,
    TEMP_MAX,
    TEMP_MIN,
    clean_and_validate_maintenance_record,
    compute_efficiency_score,
)

LOGGER = logging.getLogger("spark-batch-etl")
if not LOGGER.handlers:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(name)s - %(message)s"))
    LOGGER.addHandler(handler)
LOGGER.setLevel(logging.INFO)


def _get_s3_client():
    import boto3
    from botocore.config import Config

    return boto3.client(
        "s3",
        endpoint_url=os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.getenv("MINIO_ROOT_USER", "minio_admin"),
        aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD", "change_me_minio_secret_123"),
        region_name="us-east-1",
        config=Config(s3={"addressing_style": "path"}),
    )


def _s3_prefix_exists(bucket: str, prefix: str) -> bool:
    s3 = _get_s3_client()
    resp = s3.list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=1)
    return resp.get("KeyCount", 0) > 0


def _get_pg_conn():
    import psycopg2

    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "smartiot_dw"),
        user=os.getenv("ETL_DB_USER", "etl_writer"),
        password=os.getenv("ETL_DB_PASSWORD", "change_me_etl_writer_pass"),
    )


def _build_spark_session():
    from pyspark.sql import SparkSession

    minio_endpoint = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    minio_user = os.getenv("MINIO_ROOT_USER", "minio_admin")
    minio_pass = os.getenv("MINIO_ROOT_PASSWORD", "change_me_minio_secret_123")
    extra_jars_dir = os.getenv("SPARK_JARS_DIR", "/opt/spark-jars")

    builder = (
        SparkSession.builder.appName("SmartIoT-BatchETL")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.hadoop.fs.s3a.endpoint", minio_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", minio_user)
        .config("spark.hadoop.fs.s3a.secret.key", minio_pass)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
    )

    if os.path.isdir(extra_jars_dir):
        jars = [
            os.path.join(extra_jars_dir, fname)
            for fname in os.listdir(extra_jars_dir)
            if fname.endswith(".jar")
        ]
        if jars:
            builder = builder.config("spark.jars", ",".join(jars))

    return builder.getOrCreate()


def _upsert_outdoor_weather(spark, raw_bucket: str, run_date: str) -> float:
    from psycopg2.extras import execute_values
    from pyspark.sql import functions as F

    prefix = f"outdoor_weather/dt={run_date}/"
    if not _s3_prefix_exists(raw_bucket, prefix):
        LOGGER.warning("Belum ada file raw cuaca outdoor untuk %s", run_date)
        return 27.5

    df = (
        spark.read.option("multiLine", "true")
        .json(f"s3a://{raw_bucket}/{prefix}*.json")
        .filter(F.col("location").isNotNull())
        .withColumn("observed_ts", F.to_timestamp("observed_at"))
        .dropDuplicates(["location", "observed_ts"])
    )

    rows = df.collect()
    upsert_data = []
    latest_outdoor_temp = 27.5
    for r in rows:
        temp_val = float(r["outdoor_temp_c"])
        latest_outdoor_temp = temp_val
        upsert_data.append(
            (
                r["location"],
                r["observed_ts"],
                temp_val,
                float(r["outdoor_humidity_pct"]),
                float(r["precipitation_mm"]),
                float(r["wind_speed_kmh"]),
                int(r["weather_code"]),
            )
        )

    if upsert_data:
        with _get_pg_conn() as conn:
            with conn.cursor() as cur:
                execute_values(
                    cur,
                    """
                    INSERT INTO fact_outdoor_weather (
                        location, observed_at, outdoor_temp_c, outdoor_humidity_pct,
                        precipitation_mm, wind_speed_kmh, weather_code
                    )
                    VALUES %s
                    ON CONFLICT (location, observed_at) DO UPDATE SET
                        outdoor_temp_c = EXCLUDED.outdoor_temp_c,
                        outdoor_humidity_pct = EXCLUDED.outdoor_humidity_pct,
                        precipitation_mm = EXCLUDED.precipitation_mm,
                        wind_speed_kmh = EXCLUDED.wind_speed_kmh,
                        weather_code = EXCLUDED.weather_code,
                        ingested_at = NOW()
                    """,
                    upsert_data,
                )
            conn.commit()
    LOGGER.info("Berhasil upsert %d baris cuaca outdoor.", len(upsert_data))
    return latest_outdoor_temp


def _process_maintenance_csv(
    spark, raw_bucket: str, quarantine_bucket: str, run_date: str
) -> tuple[dict[str, int], float]:
    from psycopg2.extras import execute_values

    prefix = f"maintenance/dt={run_date}/"
    if not _s3_prefix_exists(raw_bucket, prefix):
        LOGGER.warning("Belum ada file CSV maintenance untuk %s", run_date)
        return {}, 1444.70

    df = spark.read.option("header", "true").csv(f"s3a://{raw_bucket}/{prefix}*.csv")
    raw_rows = [row.asDict() for row in df.collect()]

    total_count = len(raw_rows)
    valid_rows = []
    rejected_rows = []
    breakdown: dict[str, int] = {}
    seen_tickets: set[str] = set()
    latest_tariff = 1444.70

    for row in raw_rows:
        is_valid, cleaned, reason = clean_and_validate_maintenance_record(row)
        if not is_valid:
            key = reason or "UNKNOWN_ERROR"
            breakdown[key] = breakdown.get(key, 0) + 1
            rejected_rows.append({**row, "rejection_reason": key})
            continue
        if cleaned["ticket_id"] in seen_tickets:
            breakdown["DUPLICATE_TICKET_ID"] = breakdown.get("DUPLICATE_TICKET_ID", 0) + 1
            continue
        seen_tickets.add(cleaned["ticket_id"])
        latest_tariff = float(cleaned["tariff_idr_per_kwh"])
        valid_rows.append(cleaned)

    if rejected_rows:
        s3 = _get_s3_client()
        q_key = (
            f"maintenance_rejected/dt={run_date}/rejected_{datetime.now(timezone.utc).strftime('%H%M%S')}.json"
        )
        s3.put_object(
            Bucket=quarantine_bucket,
            Key=q_key,
            Body=json.dumps(rejected_rows, indent=2).encode("utf-8"),
            ContentType="application/json",
        )
        LOGGER.info("Karantina %d baris CSV invalid ke s3://%s/%s", len(rejected_rows), quarantine_bucket, q_key)

    open_tickets_by_room: dict[str, int] = {}
    if valid_rows:
        upsert_data = [
            (
                r["ticket_id"],
                r["device_id"],
                r["room_id"],
                r["maintenance_type"],
                r["status"],
                r["tariff_idr_per_kwh"],
                r["reported_at"],
            )
            for r in valid_rows
        ]
        with _get_pg_conn() as conn:
            with conn.cursor() as cur:
                execute_values(
                    cur,
                    """
                    INSERT INTO fact_device_maintenance (
                        ticket_id, device_id, room_id, maintenance_type,
                        status, tariff_idr_per_kwh, reported_at
                    )
                    VALUES %s
                    ON CONFLICT (ticket_id) DO UPDATE SET
                        status = EXCLUDED.status,
                        tariff_idr_per_kwh = EXCLUDED.tariff_idr_per_kwh,
                        ingested_at = NOW()
                    """,
                    upsert_data,
                )
                cur.execute(
                    """
                    SELECT room_id, COUNT(*)
                    FROM fact_device_maintenance
                    WHERE status IN ('OPEN', 'IN_PROGRESS')
                    GROUP BY room_id
                    """
                )
                open_tickets_by_room = {row[0]: int(row[1]) for row in cur.fetchall()}
            conn.commit()

    if total_count > 0:
        valid_count = len(valid_rows)
        rejected_count = total_count - valid_count
        pass_rate = round((valid_count / total_count) * 100.0, 2)
        with _get_pg_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO dq_audit_log (
                        pipeline_stage, dataset_name, total_records,
                        valid_records, rejected_records, pass_rate_pct, rejection_breakdown
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb)
                    """,
                    (
                        "batch",
                        "device_maintenance",
                        total_count,
                        valid_count,
                        rejected_count,
                        pass_rate,
                        json.dumps(breakdown),
                    ),
                )
            conn.commit()

    LOGGER.info(
        "Batch DQ maintenance: total=%d, valid=%d, rejected=%d",
        total_count,
        len(valid_rows),
        total_count - len(valid_rows),
    )
    return open_tickets_by_room, latest_tariff


def _compute_and_upsert_hourly_summary(
    spark,
    raw_bucket: str,
    run_date: str,
    outdoor_temp_c: float,
    open_tickets_by_room: dict[str, int],
    tariff_idr_per_kwh: float,
) -> int:
    from psycopg2.extras import execute_values
    from pyspark.sql import functions as F

    env_prefix = f"environment/dt={run_date}/"
    energy_prefix = f"energy/dt={run_date}/"

    env_hourly: dict[tuple[str, datetime], tuple[float, float]] = {}
    energy_hourly: dict[tuple[str, datetime], float] = {}

    if _s3_prefix_exists(raw_bucket, env_prefix):
        env_df = (
            spark.read.parquet(f"s3a://{raw_bucket}/{env_prefix}*/*.parquet")
            .filter(F.col("temperature_c").between(TEMP_MIN, TEMP_MAX) & F.col("co2_ppm").between(250.0, 5000.0))
            .withColumn("hour_bucket", F.date_trunc("hour", F.to_timestamp("event_time")))
            .groupBy("room_id", "hour_bucket")
            .agg(F.avg("temperature_c").alias("avg_temp"), F.avg("co2_ppm").alias("avg_co2"))
        )
        for r in env_df.collect():
            if r["room_id"] and r["hour_bucket"]:
                env_hourly[(r["room_id"], r["hour_bucket"])] = (float(r["avg_temp"]), float(r["avg_co2"]))

    if _s3_prefix_exists(raw_bucket, energy_prefix):
        eng_df = (
            spark.read.parquet(f"s3a://{raw_bucket}/{energy_prefix}*/*.parquet")
            .filter(F.col("power_watt").between(POWER_MIN, POWER_MAX))
            .withColumn("hour_bucket", F.date_trunc("hour", F.to_timestamp("event_time")))
            .groupBy("room_id", "hour_bucket")
            .agg(F.avg("power_watt").alias("avg_power_watt"))
        )
        for r in eng_df.collect():
            if r["room_id"] and r["hour_bucket"]:
                energy_hourly[(r["room_id"], r["hour_bucket"])] = float(r["avg_power_watt"])

    # Fallback ke tabel streaming 1m jika arsip Parquet hari ini belum tersedia
    if not env_hourly or not energy_hourly:
        with _get_pg_conn() as conn:
            with conn.cursor() as cur:
                if not env_hourly:
                    cur.execute(
                        """
                        SELECT room_id, date_trunc('hour', window_start), AVG(avg_temp_c), AVG(avg_co2_ppm)
                        FROM fact_env_1m
                        WHERE window_start >= NOW() - INTERVAL '24 hours'
                        GROUP BY room_id, date_trunc('hour', window_start)
                        """
                    )
                    for rm, hr, tmp, co2 in cur.fetchall():
                        env_hourly[(rm, hr)] = (float(tmp), float(co2))
                if not energy_hourly:
                    cur.execute(
                        """
                        SELECT room_id, date_trunc('hour', window_start), AVG(avg_power_watt)
                        FROM fact_energy_1m
                        WHERE window_start >= NOW() - INTERVAL '24 hours'
                        GROUP BY room_id, date_trunc('hour', window_start)
                        """
                    )
                    for rm, hr, pw in cur.fetchall():
                        energy_hourly[(rm, hr)] = float(pw)

    keys = sorted(set(env_hourly.keys()) | set(energy_hourly.keys()))
    if not keys:
        now_hour = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
        keys = [(r, now_hour) for r in ("R01", "R02", "R03", "R04", "R05")]

    summary_rows = []
    for room_id, hour_bucket in keys:
        if room_id not in ("R01", "R02", "R03", "R04", "R05"): 
            continue
        avg_temp, avg_co2 = env_hourly.get((room_id, hour_bucket), (24.5, 550.0))
        avg_power_watt = energy_hourly.get((room_id, hour_bucket), 2200.0)
        total_kwh = round(avg_power_watt / 1000.0, 4)
        est_cost_idr = round(total_kwh * tariff_idr_per_kwh, 2)
        open_tickets = open_tickets_by_room.get(room_id, 0)

        eff_score, eff_grade = compute_efficiency_score(
            avg_temp_c=avg_temp,
            outdoor_temp_c=outdoor_temp_c,
            avg_co2_ppm=avg_co2,
            total_kwh=total_kwh,
            open_tickets=open_tickets,
        )
        summary_rows.append(
            (
                room_id,
                hour_bucket,
                round(avg_temp, 2),
                round(outdoor_temp_c, 2),
                round(avg_co2, 2),
                total_kwh,
                est_cost_idr,
                open_tickets,
                eff_score,
                eff_grade,
            )
        )

    if summary_rows:
        with _get_pg_conn() as conn:
            with conn.cursor() as cur:
                execute_values(
                    cur,
                    """
                    INSERT INTO fact_energy_hourly_summary (
                        room_id, hour_bucket, avg_indoor_temp_c, outdoor_temp_c, avg_co2_ppm,
                        total_kwh, estimated_cost_idr, open_maintenance_tickets,
                        efficiency_score, efficiency_grade
                    )
                    VALUES %s
                    ON CONFLICT (room_id, hour_bucket) DO UPDATE SET
                        avg_indoor_temp_c = EXCLUDED.avg_indoor_temp_c,
                        outdoor_temp_c = EXCLUDED.outdoor_temp_c,
                        avg_co2_ppm = EXCLUDED.avg_co2_ppm,
                        total_kwh = EXCLUDED.total_kwh,
                        estimated_cost_idr = EXCLUDED.estimated_cost_idr,
                        open_maintenance_tickets = EXCLUDED.open_maintenance_tickets,
                        efficiency_score = EXCLUDED.efficiency_score,
                        efficiency_grade = EXCLUDED.efficiency_grade,
                        computed_at = NOW()
                    """,
                    summary_rows,
                )
            conn.commit()
    LOGGER.info("Berhasil upsert %d baris fact_energy_hourly_summary.", len(summary_rows))
    return len(summary_rows)


def run_batch_etl(run_date: str | None = None) -> int:
    target_date = run_date or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    raw_bucket = os.getenv("MINIO_BUCKET_RAW", "iot-raw")
    quarantine_bucket = os.getenv("MINIO_BUCKET_QUARANTINE", "iot-quarantine")

    spark = _build_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    try:
        outdoor_temp = _upsert_outdoor_weather(spark, raw_bucket, target_date)
        open_tickets, tariff = _process_maintenance_csv(spark, raw_bucket, quarantine_bucket, target_date)
        return _compute_and_upsert_hourly_summary(
            spark, raw_bucket, target_date, outdoor_temp, open_tickets, tariff
        )
    finally:
        spark.stop()


def _run_local_batch_demo() -> None:
    """Simulasi logika Batch ETL (Cleaning CSV + Join + Hitung Biaya kWh) secara lokal."""
    from ingestion.batch_extractors.maintenance_extractor import build_maintenance_csv
    from ingestion.iot_simulator.sensor_simulator import ROOMS

    raw_csv = build_maintenance_csv(count=15, include_dirty=True)
    reader = csv.DictReader(io.StringIO(raw_csv))

    cleaned_rows = []
    rejected_rows = []
    open_tickets: dict[str, int] = {}
    tariff = 1444.70

    for row in reader:
        ok, cleaned, reason = clean_and_validate_maintenance_record(row)
        if ok:
            cleaned_rows.append(cleaned)
            tariff = float(cleaned["tariff_idr_per_kwh"])
            if cleaned["status"] in {"OPEN", "IN_PROGRESS"}:
                open_tickets[cleaned["room_id"]] = open_tickets.get(cleaned["room_id"], 0) + 1
        else:
            rejected_rows.append((row.get("ticket_id"), reason, row.get("maintenance_type"), row.get("room_id")))

    print("\n=== 1. BATCH DATA QUALITY (MAINTENANCE CSV: BEFORE vs AFTER) ===")
    print(f"Total CSV Input: {len(cleaned_rows) + len(rejected_rows)} | Lolos & Dibersihkan: {len(cleaned_rows)} | Ditolak ke Quarantine: {len(rejected_rows)}")
    for r in rejected_rows:
        print(f"  [QUARANTINE] ticket={r[0]} reason={r[1]} raw_type={r[2]!r} raw_room={r[3]!r}")

    outdoor_temp = 29.2
    print("\n=== 2. HASIL JOIN BATCH ETL (SENSOR + CUACA OUTDOOR 29.2 C + TARIF Rp 1.444,70/kWh) ===")
    print(f"{'Room':<6} | {'Nama Ruangan':<20} | {'kWh/Jam':<8} | {'Biaya (IDR)':<12} | {'Tiket Open':<10} | {'Score (Grade)'}")
    print("-" * 82)
    for room_id, prof in ROOMS.items():
        kwh = round(prof["power_base"] / 1000.0, 2)
        cost = round(kwh * tariff, 0)
        tickets = open_tickets.get(room_id, 0)
        score, grade = compute_efficiency_score(
            avg_temp_c=prof["temp_base"],
            outdoor_temp_c=outdoor_temp,
            avg_co2_ppm=prof["co2_base"],
            total_kwh=kwh,
            open_tickets=tickets,
        )
        print(f"{room_id:<6} | {prof['name']:<20} | {kwh:<8.2f} | Rp {cost:<9,.0f} | {tickets:<10} | {score} ({grade})")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="SmartIoT-Campus Spark Batch ETL")
    parser.add_argument(
        "--run-date",
        default=datetime.now(timezone.utc).strftime("%Y-%m-%d"),
        help="Partisi tanggal UTC YYYY-MM-DD",
    )
    parser.add_argument(
        "--demo",
        action="store_true",
        help="Simulasikan Batch Cleaning, Quarantine, dan Hitung Biaya kWh secara lokal tanpa Spark/Docker",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    if args.demo:
        _run_local_batch_demo()
    else:
        run_batch_etl(run_date=args.run_date)
