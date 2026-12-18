"""PySpark Structured Streaming job untuk SmartIoT-Campus.

Membaca stream `iot.environment` dan `iot.energy` dari Apache Kafka,
menyimpan arsip mentah (Parquet) ke MinIO `iot-raw`, membuang data kotor ke `iot-quarantine`,
melakukan deduplikasi & agregasi window 1 menit per ruangan, mendeteksi alert real-time,
dan menyimpan hasil + log audit Data Quality ke PostgreSQL.
"""

from __future__ import annotations

from datetime import datetime, timezone
import json
import logging
import os
import sys
import time

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from processing.batch.dq_rules import (
    ALERT_CO2_THRESHOLD,
    ALERT_VOLTAGE_HIGH,
    ALERT_VOLTAGE_LOW,
    CO2_MAX,
    CO2_MIN,
    CURRENT_MAX,
    CURRENT_MIN,
    HUMIDITY_MAX,
    HUMIDITY_MIN,
    POWER_MAX,
    POWER_MIN,
    ROOM_POWER_THRESHOLDS,
    ROOM_TEMP_THRESHOLDS,
    TEMP_MAX,
    TEMP_MIN,
    VALID_ROOMS,
    VOLTAGE_MAX,
    VOLTAGE_MIN,
    classify_power_status,
    classify_room_comfort,
)


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "service": "spark-stream",
            "message": record.getMessage(),
        }
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload)


def setup_logger() -> logging.Logger:
    logger = logging.getLogger("spark-stream")
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(JsonFormatter())
        logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    return logger


LOGGER = setup_logger()

ENV_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("device_id", StringType(), True),
        StructField("room_id", StringType(), True),
        StructField("event_time", StringType(), True),
        StructField("temperature_c", DoubleType(), True),
        StructField("humidity_pct", DoubleType(), True),
        StructField("co2_ppm", DoubleType(), True),
    ]
)

ENERGY_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("device_id", StringType(), True),
        StructField("room_id", StringType(), True),
        StructField("event_time", StringType(), True),
        StructField("voltage_v", DoubleType(), True),
        StructField("current_a", DoubleType(), True),
        StructField("power_watt", DoubleType(), True),
    ]
)


def _get_pg_conn():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "smartiot_dw"),
        user=os.getenv("ETL_DB_USER", "etl_writer"),
        password=os.getenv("ETL_DB_PASSWORD", "change_me_etl_writer_pass"),
    )


def _log_dq_audit(
    dataset_name: str,
    total_records: int,
    valid_records: int,
    rejected_records: int,
    breakdown: dict[str, int],
) -> None:
    if total_records <= 0:
        return
    pass_rate = round((valid_records / total_records) * 100.0, 2)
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
                    "streaming",
                    dataset_name,
                    total_records,
                    valid_records,
                    rejected_records,
                    pass_rate,
                    json.dumps(breakdown),
                ),
            )
        conn.commit()


def _archive_to_minio(df: DataFrame, bucket: str, prefix: str) -> None:
    if df.rdd.isEmpty():
        return
    now = datetime.now(timezone.utc)
    path = f"s3a://{bucket}/{prefix}/dt={now.strftime('%Y-%m-%d')}/hr={now.strftime('%H')}"
    df.write.mode("append").parquet(path)


def _build_env_rejection_col() -> F.Column:
    valid_room_list = sorted(VALID_ROOMS)
    return (
        F.when(F.col("event_id").isNull() | (F.trim(F.col("event_id")) == ""), "NULL_OR_EMPTY_EVENT_ID")
        .when(F.col("device_id").isNull() | (F.trim(F.col("device_id")) == ""), "NULL_OR_EMPTY_DEVICE_ID")
        .when(F.col("room_id").isNull() | ~F.col("room_id").isin(valid_room_list), "UNKNOWN_ROOM_ID")
        .when(F.col("parsed_time").isNull(), "INVALID_EVENT_TIME")
        .when(F.col("parsed_time") > (F.current_timestamp() + F.expr("INTERVAL 5 MINUTES")), "FUTURE_EVENT_TIME")
        .when(
            F.col("temperature_c").isNull()
            | (F.col("temperature_c") < TEMP_MIN)
            | (F.col("temperature_c") > TEMP_MAX),
            "OUT_OF_RANGE_TEMP",
        )
        .when(
            F.col("humidity_pct").isNull()
            | (F.col("humidity_pct") < HUMIDITY_MIN)
            | (F.col("humidity_pct") > HUMIDITY_MAX),
            "OUT_OF_RANGE_HUMIDITY",
        )
        .when(F.col("co2_ppm").isNull() | (F.col("co2_ppm") < CO2_MIN) | (F.col("co2_ppm") > CO2_MAX), "OUT_OF_RANGE_CO2")
        .otherwise(F.lit(None).cast(StringType()))
    )


def _build_energy_rejection_col() -> F.Column:
    valid_room_list = sorted(VALID_ROOMS)
    return (
        F.when(F.col("event_id").isNull() | (F.trim(F.col("event_id")) == ""), "NULL_OR_EMPTY_EVENT_ID")
        .when(F.col("device_id").isNull() | (F.trim(F.col("device_id")) == ""), "NULL_OR_EMPTY_DEVICE_ID")
        .when(F.col("room_id").isNull() | ~F.col("room_id").isin(valid_room_list), "UNKNOWN_ROOM_ID")
        .when(F.col("parsed_time").isNull(), "INVALID_EVENT_TIME")
        .when(F.col("parsed_time") > (F.current_timestamp() + F.expr("INTERVAL 5 MINUTES")), "FUTURE_EVENT_TIME")
        .when(
            F.col("voltage_v").isNull() | (F.col("voltage_v") < VOLTAGE_MIN) | (F.col("voltage_v") > VOLTAGE_MAX),
            "OUT_OF_RANGE_VOLTAGE",
        )
        .when(
            F.col("current_a").isNull() | (F.col("current_a") < CURRENT_MIN) | (F.col("current_a") > CURRENT_MAX),
            "OUT_OF_RANGE_CURRENT",
        )
        .when(
            F.col("power_watt").isNull() | (F.col("power_watt") < POWER_MIN) | (F.col("power_watt") > POWER_MAX),
            "OUT_OF_RANGE_POWER",
        )
        .otherwise(F.lit(None).cast(StringType()))
    )


def process_env_batch(batch_df: DataFrame, batch_id: int) -> None:
    if batch_df.rdd.isEmpty():
        return

    raw_bucket = os.getenv("MINIO_BUCKET_RAW", "iot-raw")
    quarantine_bucket = os.getenv("MINIO_BUCKET_QUARANTINE", "iot-quarantine")

    parsed = (
        batch_df.select(F.from_json(F.col("value").cast("string"), ENV_SCHEMA).alias("data"))
        .select("data.*")
        .withColumn("parsed_time", F.to_timestamp("event_time"))
        .cache()
    )

    total_count = parsed.count()
    if total_count == 0:
        parsed.unpersist()
        return

    _archive_to_minio(parsed.drop("parsed_time"), raw_bucket, "environment")

    tagged = parsed.withColumn("rejection_reason", _build_env_rejection_col())
    rejected_df = tagged.filter(F.col("rejection_reason").isNotNull()).withColumn(
        "rejected_at", F.current_timestamp()
    )
    valid_pre_dedup = tagged.filter(F.col("rejection_reason").isNull()).drop("rejection_reason")
    valid_df = valid_pre_dedup.dropDuplicates(["event_id"])

    valid_count = valid_df.count()
    dup_count = max(0, valid_pre_dedup.count() - valid_count)

    reason_rows = rejected_df.groupBy("rejection_reason").count().collect()
    breakdown = {row["rejection_reason"]: int(row["count"]) for row in reason_rows}
    if dup_count > 0:
        breakdown["DUPLICATE_EVENT_ID"] = dup_count

    rejected_count = total_count - valid_count
    if not rejected_df.rdd.isEmpty():
        _archive_to_minio(rejected_df.drop("parsed_time"), quarantine_bucket, "environment_rejected")

    if valid_count > 0:
        agg_rows = (
            valid_df.groupBy(F.col("room_id"), F.window(F.col("parsed_time"), "1 minute").alias("win"))
            .agg(
                F.avg("temperature_c").alias("avg_temp_c"),
                F.max("temperature_c").alias("max_temp_c"),
                F.avg("humidity_pct").alias("avg_humidity_pct"),
                F.avg("co2_ppm").alias("avg_co2_ppm"),
                F.count("*").alias("record_count"),
            )
            .collect()
        )

        upsert_rows = []
        alert_rows = []
        for r in agg_rows:
            room_id = r["room_id"]
            avg_temp = round(float(r["avg_temp_c"]), 2)
            max_temp = round(float(r["max_temp_c"]), 2)
            avg_co2 = round(float(r["avg_co2_ppm"]), 2)
            comfort = classify_room_comfort(avg_temp, avg_co2, room_id)

            upsert_rows.append(
                (
                    room_id,
                    r["win"]["start"],
                    r["win"]["end"],
                    avg_temp,
                    max_temp,
                    round(float(r["avg_humidity_pct"]), 2),
                    avg_co2,
                    comfort,
                    int(r["record_count"]),
                )
            )

            temp_limit = ROOM_TEMP_THRESHOLDS.get(room_id, 30.0)
            if max_temp > temp_limit:
                alert_rows.append(
                    (
                        room_id,
                        f"ENV-{room_id}",
                        "OVERHEAT",
                        "HIGH",
                        max_temp,
                        temp_limit,
                        f"Suhu {room_id} mencapai {max_temp} C (batas {temp_limit} C)",
                    )
                )
            if avg_co2 > ALERT_CO2_THRESHOLD:
                alert_rows.append(
                    (
                        room_id,
                        f"ENV-{room_id}",
                        "POOR_AIR",
                        "MEDIUM",
                        avg_co2,
                        ALERT_CO2_THRESHOLD,
                        f"CO2 {room_id} tinggi: {avg_co2} ppm (batas {ALERT_CO2_THRESHOLD} ppm)",
                    )
                )

        with _get_pg_conn() as conn:
            with conn.cursor() as cur:
                if upsert_rows:
                    execute_values(
                        cur,
                        """
                        INSERT INTO fact_env_1m (
                            room_id, window_start, window_end, avg_temp_c, max_temp_c,
                            avg_humidity_pct, avg_co2_ppm, comfort_status, record_count
                        )
                        VALUES %s
                        ON CONFLICT (room_id, window_start) DO UPDATE SET
                            avg_temp_c = ROUND(((fact_env_1m.avg_temp_c * fact_env_1m.record_count
                                + EXCLUDED.avg_temp_c * EXCLUDED.record_count)
                                / (fact_env_1m.record_count + EXCLUDED.record_count))::numeric, 2)::double precision,
                            max_temp_c = GREATEST(fact_env_1m.max_temp_c, EXCLUDED.max_temp_c),
                            avg_humidity_pct = EXCLUDED.avg_humidity_pct,
                            avg_co2_ppm = EXCLUDED.avg_co2_ppm,
                            comfort_status = EXCLUDED.comfort_status,
                            record_count = fact_env_1m.record_count + EXCLUDED.record_count,
                            processed_at = NOW()
                        """,
                        upsert_rows,
                    )
                if alert_rows:
                    execute_values(
                        cur,
                        """
                        INSERT INTO fact_iot_alerts (
                            room_id, device_id, alert_type, severity, metric_value, threshold_value, message
                        )
                        VALUES %s
                        """,
                        alert_rows,
                    )
            conn.commit()

    _log_dq_audit("iot_environment", total_count, valid_count, rejected_count, breakdown)
    LOGGER.info(
        f"Environment batch_id={batch_id}: total={total_count}, valid={valid_count}, rejected={rejected_count}"
    )
    parsed.unpersist()


def process_energy_batch(batch_df: DataFrame, batch_id: int) -> None:
    if batch_df.rdd.isEmpty():
        return

    raw_bucket = os.getenv("MINIO_BUCKET_RAW", "iot-raw")
    quarantine_bucket = os.getenv("MINIO_BUCKET_QUARANTINE", "iot-quarantine")

    parsed = (
        batch_df.select(F.from_json(F.col("value").cast("string"), ENERGY_SCHEMA).alias("data"))
        .select("data.*")
        .withColumn("parsed_time", F.to_timestamp("event_time"))
        .cache()
    )

    total_count = parsed.count()
    if total_count == 0:
        parsed.unpersist()
        return

    _archive_to_minio(parsed.drop("parsed_time"), raw_bucket, "energy")

    tagged = parsed.withColumn("rejection_reason", _build_energy_rejection_col())
    rejected_df = tagged.filter(F.col("rejection_reason").isNotNull()).withColumn(
        "rejected_at", F.current_timestamp()
    )
    valid_pre_dedup = tagged.filter(F.col("rejection_reason").isNull()).drop("rejection_reason")
    valid_df = valid_pre_dedup.dropDuplicates(["event_id"])

    valid_count = valid_df.count()
    dup_count = max(0, valid_pre_dedup.count() - valid_count)

    reason_rows = rejected_df.groupBy("rejection_reason").count().collect()
    breakdown = {row["rejection_reason"]: int(row["count"]) for row in reason_rows}
    if dup_count > 0:
        breakdown["DUPLICATE_EVENT_ID"] = dup_count

    rejected_count = total_count - valid_count
    if not rejected_df.rdd.isEmpty():
        _archive_to_minio(rejected_df.drop("parsed_time"), quarantine_bucket, "energy_rejected")

    if valid_count > 0:
        agg_rows = (
            valid_df.groupBy(F.col("room_id"), F.window(F.col("parsed_time"), "1 minute").alias("win"))
            .agg(
                F.avg("voltage_v").alias("avg_voltage_v"),
                F.avg("current_a").alias("avg_current_a"),
                F.avg("power_watt").alias("avg_power_watt"),
                F.max("power_watt").alias("max_power_watt"),
                F.count("*").alias("record_count"),
            )
            .collect()
        )

        upsert_rows = []
        alert_rows = []
        for r in agg_rows:
            room_id = r["room_id"]
            avg_v = round(float(r["avg_voltage_v"]), 2)
            avg_a = round(float(r["avg_current_a"]), 2)
            avg_w = round(float(r["avg_power_watt"]), 2)
            max_w = round(float(r["max_power_watt"]), 2)
            est_kwh = round((avg_w / 1000.0) / 60.0, 6)
            p_status = classify_power_status(avg_v, avg_w, room_id)

            upsert_rows.append(
                (
                    room_id,
                    r["win"]["start"],
                    r["win"]["end"],
                    avg_v,
                    avg_a,
                    avg_w,
                    max_w,
                    est_kwh,
                    p_status,
                    int(r["record_count"]),
                )
            )

            if avg_v < ALERT_VOLTAGE_LOW or avg_v > ALERT_VOLTAGE_HIGH:
                limit = ALERT_VOLTAGE_LOW if avg_v < ALERT_VOLTAGE_LOW else ALERT_VOLTAGE_HIGH
                alert_rows.append(
                    (
                        room_id,
                        f"PWR-{room_id}",
                        "VOLTAGE_ANOMALY",
                        "HIGH",
                        avg_v,
                        limit,
                        f"Tegangan tidak normal di {room_id}: {avg_v} V",
                    )
                )
            power_limit = ROOM_POWER_THRESHOLDS.get(room_id, 5000.0)
            if max_w > power_limit:
                alert_rows.append(
                    (
                        room_id,
                        f"PWR-{room_id}",
                        "HIGH_LOAD",
                        "MEDIUM",
                        max_w,
                        power_limit,
                        f"Beban daya berlebih di {room_id}: {max_w} W (batas {power_limit} W)",
                    )
                )

        with _get_pg_conn() as conn:
            with conn.cursor() as cur:
                if upsert_rows:
                    execute_values(
                        cur,
                        """
                        INSERT INTO fact_energy_1m (
                            room_id, window_start, window_end, avg_voltage_v, avg_current_a,
                            avg_power_watt, max_power_watt, estimated_kwh, power_status, record_count
                        )
                        VALUES %s
                        ON CONFLICT (room_id, window_start) DO UPDATE SET
                            avg_voltage_v = EXCLUDED.avg_voltage_v,
                            avg_current_a = EXCLUDED.avg_current_a,
                            avg_power_watt = ROUND(((fact_energy_1m.avg_power_watt * fact_energy_1m.record_count
                                + EXCLUDED.avg_power_watt * EXCLUDED.record_count)
                                / (fact_energy_1m.record_count + EXCLUDED.record_count))::numeric, 2)::double precision,
                            max_power_watt = GREATEST(fact_energy_1m.max_power_watt, EXCLUDED.max_power_watt),
                            estimated_kwh = ROUND(((((fact_energy_1m.avg_power_watt * fact_energy_1m.record_count
                                + EXCLUDED.avg_power_watt * EXCLUDED.record_count)
                                / (fact_energy_1m.record_count + EXCLUDED.record_count)) / 1000.0) / 60.0)::numeric, 6)::double precision,
                            power_status = EXCLUDED.power_status,
                            record_count = fact_energy_1m.record_count + EXCLUDED.record_count,
                            processed_at = NOW()
                        """,
                        upsert_rows,
                    )
                if alert_rows:
                    execute_values(
                        cur,
                        """
                        INSERT INTO fact_iot_alerts (
                            room_id, device_id, alert_type, severity, metric_value, threshold_value, message
                        )
                        VALUES %s
                        """,
                        alert_rows,
                    )
            conn.commit()

    _log_dq_audit("iot_energy", total_count, valid_count, rejected_count, breakdown)
    LOGGER.info(
        f"Energy batch_id={batch_id}: total={total_count}, valid={valid_count}, rejected={rejected_count}"
    )
    parsed.unpersist()


def build_spark_session() -> SparkSession:
    minio_endpoint = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    minio_user = os.getenv("MINIO_ROOT_USER", "minio_admin")
    minio_pass = os.getenv("MINIO_ROOT_PASSWORD", "change_me_minio_secret_123")

    return (
        SparkSession.builder.appName("SmartIoT-StreamProcessor")
        .master(os.getenv("SPARK_MASTER", "local[2]"))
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
        .getOrCreate()
    )


def main() -> None:
    kafka_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    topic_env = os.getenv("KAFKA_TOPIC_ENV", "iot.environment")
    topic_energy = os.getenv("KAFKA_TOPIC_ENERGY", "iot.energy")
    ckpt_bucket = os.getenv("MINIO_BUCKET_CHECKPOINT", "iot-checkpoints")

    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    LOGGER.info(f"Starting Spark Structured Streaming from Kafka: {kafka_servers}")

    time.sleep(3)

    env_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_servers)
        .option("subscribe", topic_env)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    energy_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_servers)
        .option("subscribe", topic_energy)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    env_query = (
        env_stream.writeStream.queryName("smartiot_env_stream")
        .foreachBatch(process_env_batch)
        .option("checkpointLocation", f"s3a://{ckpt_bucket}/stream_env")
        .trigger(processingTime="15 seconds")
        .start()
    )

    energy_query = (
        energy_stream.writeStream.queryName("smartiot_energy_stream")
        .foreachBatch(process_energy_batch)
        .option("checkpointLocation", f"s3a://{ckpt_bucket}/stream_energy")
        .trigger(processingTime="15 seconds")
        .start()
    )

    LOGGER.info("Both Spark IoT streaming queries active (15s micro-batch trigger).")
    spark.streams.awaitAnyTermination()
    env_query.awaitTermination()
    energy_query.awaitTermination()


if __name__ == "__main__":
    main()
