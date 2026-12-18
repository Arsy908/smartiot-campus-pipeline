"""Batch extractor untuk data maintenance perangkat IoT & tarif listrik (CSV).

Menghasilkan log tiket perawatan sensor serta tarif dasar listrik (IDR/kWh) dengan
sekitar 10% data kotor (spasi berlebih, huruf kecil, nilai invalid) untuk demo Data Quality.
"""

from __future__ import annotations

import argparse
import csv
from datetime import datetime, timedelta, timezone
import io
import logging
import os
import random
import sys
import uuid

ROOMS = ["R01", "R02", "R03", "R04", "R05"]
DEVICE_PREFIXES = ["ENV", "PWR"]
MAINTENANCE_TYPES = ["CALIBRATION", "FIRMWARE_UPDATE", "SENSOR_REPLACEMENT", "INSPECTION"]
STATUSES = ["OPEN", "IN_PROGRESS", "COMPLETED"]
DEFAULT_TARIFF_IDR = 1444.70

LOGGER = logging.getLogger("maintenance-extractor")
if not LOGGER.handlers:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(name)s - %(message)s"))
    LOGGER.addHandler(handler)
LOGGER.setLevel(logging.INFO)


def build_maintenance_csv(
    count: int = 20,
    include_dirty: bool = True,
    now: datetime | None = None,
) -> str:
    """Bangkitkan payload CSV laporan maintenance & tarif listrik."""
    ref_time = now or datetime.now(timezone.utc)
    buffer = io.StringIO()
    writer = csv.writer(buffer)
    writer.writerow(
        ["ticket_id", "device_id", "room_id", "maintenance_type", "status", "tariff_idr_per_kwh", "reported_at"]
    )

    for idx in range(count):
        room_id = random.choice(ROOMS)
        device_id = f"{random.choice(DEVICE_PREFIXES)}-{room_id}"
        ticket_id = f"MNT-{ref_time.strftime('%Y%m%d%H%M')}-{idx:03d}-{uuid.uuid4().hex[:4].upper()}"
        mtype = random.choice(MAINTENANCE_TYPES)
        status = random.choice(STATUSES)
        tariff = DEFAULT_TARIFF_IDR
        reported_at = (ref_time - timedelta(minutes=random.randint(5, 360))).isoformat()

        if include_dirty:
            # 1) Format berantakan namun masih bisa dibersihkan ETL
            if idx % 10 == 1:
                mtype = f"  {mtype.lower()} "
                status = f"{status.lower()}  "
            # 2) Tipe maintenance tidak dikenal -> ditolak ke Quarantine
            elif idx % 15 == 3:
                mtype = "UNKNOWN_TASK"
            # 3) room_id kosong -> ditolak ke Quarantine
            elif idx % 18 == 7:
                room_id = ""

        writer.writerow([ticket_id, device_id, room_id, mtype, status, tariff, reported_at])

    return buffer.getvalue()


def upload_to_minio(csv_payload: str, run_dt: datetime | None = None) -> str:
    """Unggah raw CSV maintenance ke bucket MinIO `iot-raw`."""
    import boto3
    from botocore.config import Config

    now = run_dt or datetime.now(timezone.utc)
    bucket = os.getenv("MINIO_BUCKET_RAW", "iot-raw")
    object_key = f"maintenance/dt={now.strftime('%Y-%m-%d')}/maintenance_{now.strftime('%H%M%S')}.csv"

    s3 = boto3.client(
        "s3",
        endpoint_url=os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.getenv("MINIO_ROOT_USER", "minio_admin"),
        aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD", "change_me_minio_secret_123"),
        region_name="us-east-1",
        config=Config(s3={"addressing_style": "path"}),
    )
    s3.put_object(
        Bucket=bucket,
        Key=object_key,
        Body=csv_payload.encode("utf-8"),
        ContentType="text/csv",
    )
    LOGGER.info("Berhasil unggah CSV maintenance ke s3://%s/%s", bucket, object_key)
    return f"s3://{bucket}/{object_key}"


def extract_and_upload_maintenance(count: int = 20) -> str:
    csv_payload = build_maintenance_csv(count=count, include_dirty=True)
    return upload_to_minio(csv_payload)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="SmartIoT-Campus Maintenance & Tariff CSV Extractor")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Tampilkan output CSV di terminal tanpa mengunggah ke MinIO",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    if args.dry_run:
        print(build_maintenance_csv(count=10, include_dirty=True))
    else:
        extract_and_upload_maintenance()
