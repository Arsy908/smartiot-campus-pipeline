"""Integration tests memverifikasi aliran data end-to-end dari MQTT/Kafka ke FastAPI."""

from __future__ import annotations

import os
import unittest

import boto3
from botocore.config import Config
import psycopg2
import requests


class TestEndToEndIntegration(unittest.TestCase):
    def setUp(self):
        self.api_key = os.getenv("API_KEY", "smartiot_dev_api_key_2026")
        self.headers = {"X-API-Key": self.api_key}

    def test_minio_raw_bucket_has_archived_data(self):
        s3 = boto3.client(
            "s3",
            endpoint_url=os.getenv("MINIO_ENDPOINT", "http://127.0.0.1:9000"),
            aws_access_key_id=os.getenv("MINIO_ROOT_USER", "minio_admin"),
            aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD", "change_me_minio_secret_123"),
            region_name="us-east-1",
            config=Config(s3={"addressing_style": "path"}),
        )
        raw_bucket = os.getenv("MINIO_BUCKET_RAW", "iot-raw")
        resp = s3.list_objects_v2(Bucket=raw_bucket, MaxKeys=20)
        self.assertGreater(resp.get("KeyCount", 0), 0, "Bucket iot-raw seharusnya berisi arsip data.")

    def test_postgres_streaming_fact_tables_populated(self):
        conn = psycopg2.connect(
            host=os.getenv("POSTGRES_HOST", "127.0.0.1"),
            port=int(os.getenv("POSTGRES_PORT", "5432")),
            dbname=os.getenv("POSTGRES_DB", "smartiot_dw"),
            user="api_readonly",
            password=os.getenv("API_DB_PASSWORD", "change_me_api_readonly_pass"),
        )
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM fact_env_1m;")
                self.assertGreater(cur.fetchone()[0], 0, "fact_env_1m harus memiliki baris hasil streaming.")
                cur.execute("SELECT COUNT(*) FROM fact_energy_1m;")
                self.assertGreater(cur.fetchone()[0], 0, "fact_energy_1m harus memiliki baris hasil streaming.")
        finally:
            conn.close()

    def test_fastapi_serving_returns_live_room_data(self):
        resp = requests.get("http://localhost:8000/api/v1/rooms/latest", headers=self.headers, timeout=5)
        self.assertEqual(resp.status_code, 200)
        body = resp.json()
        self.assertEqual(body["count"], 5)
        populated = [r for r in body["rooms"] if r.get("avg_temp_c") is not None]
        self.assertGreater(len(populated), 0, "Minimal 1 ruangan harus memiliki data streaming suhu.")


if __name__ == "__main__":
    unittest.main(verbosity=2)
