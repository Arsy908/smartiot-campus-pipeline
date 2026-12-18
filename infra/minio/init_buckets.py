"""Wait for MinIO/Silo S3 storage and create required SmartIoT-Campus buckets."""

from __future__ import annotations

import os
import sys
import time

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError


def ensure_buckets(max_attempts: int = 40, delay_sec: float = 2.0) -> None:
    endpoint = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    user = os.getenv("MINIO_ROOT_USER", "minio_admin")
    password = os.getenv("MINIO_ROOT_PASSWORD", "change_me_minio_secret_123")
    buckets = [
        os.getenv("MINIO_BUCKET_RAW", "iot-raw"),
        os.getenv("MINIO_BUCKET_QUARANTINE", "iot-quarantine"),
        os.getenv("MINIO_BUCKET_CHECKPOINT", "iot-checkpoints"),
    ]

    s3 = boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=user,
        aws_secret_access_key=password,
        region_name="us-east-1",
        config=Config(s3={"addressing_style": "path"}, connect_timeout=3, read_timeout=5),
    )

    for attempt in range(1, max_attempts + 1):
        try:
            s3.list_buckets()
            print(f"S3 storage is ready at {endpoint}")
            break
        except (BotoCoreError, ClientError, OSError) as exc:
            print(f"Waiting for S3 storage ({attempt}/{max_attempts}): {exc}")
            if attempt == max_attempts:
                raise RuntimeError(f"S3 storage at {endpoint} did not become ready in time.") from exc
            time.sleep(delay_sec)

    for bucket in buckets:
        try:
            s3.create_bucket(Bucket=bucket)
            print(f"Created bucket: {bucket}")
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code in {"BucketAlreadyOwnedByYou", "BucketAlreadyExists"}:
                print(f"Bucket already exists: {bucket}")
            else:
                raise


if __name__ == "__main__":
    try:
        ensure_buckets()
    except Exception as exc:
        print(f"ERROR initializing MinIO buckets: {exc}", file=sys.stderr)
        sys.exit(1)
