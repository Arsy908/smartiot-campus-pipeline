"""Data Quality tests memverifikasi catatan Before vs After dan bucket iot-quarantine."""

from __future__ import annotations

import os
import unittest

import boto3
from botocore.config import Config
import requests


class TestDataQualityPipeline(unittest.TestCase):
    def test_dq_audit_records_both_valid_and_rejected(self):
        api_key = os.getenv("API_KEY", "smartiot_dev_api_key_2026")
        resp = requests.get(
            "http://localhost:8000/api/v1/data-quality/summary",
            headers={"X-API-Key": api_key},
            timeout=5,
        )
        self.assertEqual(resp.status_code, 200)
        summary = resp.json()["summary"]
        print("\n=== Ringkasan Data Quality (Before vs After) ===")
        print(f"Total Input Records : {summary['total_records']}")
        print(f"Valid Clean Records : {summary['valid_records']}")
        print(f"Rejected/Quarantined: {summary['rejected_records']}")
        print(f"Overall Pass Rate   : {summary['overall_pass_rate_pct']}%")

        self.assertGreater(summary["total_records"], 0)
        self.assertGreater(summary["valid_records"], 0)
        self.assertGreater(
            summary["rejected_records"], 0, "Data kotor yang disuntikkan harus tertangkap di quarantine."
        )

    def test_minio_quarantine_bucket_contains_rejected_objects(self):
        s3 = boto3.client(
            "s3",
            endpoint_url=os.getenv("MINIO_ENDPOINT", "http://127.0.0.1:9000"),
            aws_access_key_id=os.getenv("MINIO_ROOT_USER", "minio_admin"),
            aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD", "change_me_minio_secret_123"),
            region_name="us-east-1",
            config=Config(s3={"addressing_style": "path"}),
        )
        quarantine_bucket = os.getenv("MINIO_BUCKET_QUARANTINE", "iot-quarantine")
        resp = s3.list_objects_v2(Bucket=quarantine_bucket, MaxKeys=20)
        self.assertGreater(resp.get("KeyCount", 0), 0, "Bucket iot-quarantine harus berisi data yang ditolak.")


if __name__ == "__main__":
    unittest.main(verbosity=2)
