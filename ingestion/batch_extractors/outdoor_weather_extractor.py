"""Batch extractor untuk data cuaca luar ruangan (Outdoor Weather) dari Open-Meteo REST API.

Mengambil suhu, kelembapan, curah hujan, dan kecepatan angin di koordinat kampus
sebagai pembanding beban pendingin ruangan (AC) pada proses Batch ETL.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import logging
import os
import sys
import time
from urllib import error as url_error
from urllib import parse as url_parse
from urllib import request as url_request

OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
DEFAULT_LAT = -7.9522
DEFAULT_LON = 112.6139

LOGGER = logging.getLogger("outdoor-weather-extractor")
if not LOGGER.handlers:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(name)s - %(message)s"))
    LOGGER.addHandler(handler)
LOGGER.setLevel(logging.INFO)


def fetch_outdoor_weather(
    latitude: float = DEFAULT_LAT,
    longitude: float = DEFAULT_LON,
    retries: int = 3,
    timeout_sec: int = 10,
    allow_offline_fallback: bool = False,
) -> dict:
    """Ambil data cuaca terkini dari Open-Meteo REST API."""
    query = url_parse.urlencode(
        {
            "latitude": latitude,
            "longitude": longitude,
            "current": "temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m,weather_code",
            "timezone": "Asia/Jakarta",
        }
    )
    url = f"{OPEN_METEO_URL}?{query}"

    last_exc: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            req = url_request.Request(url, headers={"User-Agent": "SmartIoT-Campus/1.0"})
            with url_request.urlopen(req, timeout=timeout_sec) as resp:
                payload = json.loads(resp.read().decode("utf-8"))
            current = payload.get("current", {})
            return {
                "location": "Malang-Campus",
                "latitude": latitude,
                "longitude": longitude,
                "observed_at": current.get("time") or datetime.now(timezone.utc).isoformat(),
                "outdoor_temp_c": float(current.get("temperature_2m", 27.5)),
                "outdoor_humidity_pct": float(current.get("relative_humidity_2m", 76.0)),
                "precipitation_mm": float(current.get("precipitation", 0.0)),
                "wind_speed_kmh": float(current.get("wind_speed_10m", 7.5)),
                "weather_code": int(current.get("weather_code", 0)),
                "fetched_at_utc": datetime.now(timezone.utc).isoformat(),
                "source": "open-meteo-live",
            }
        except (url_error.URLError, TimeoutError, json.JSONDecodeError) as exc:
            last_exc = exc
            LOGGER.warning("Open-Meteo fetch gagal (percobaan %d/%d): %s", attempt, retries, exc)
            if attempt < retries:
                time.sleep(min(4, attempt * 2))

    if allow_offline_fallback:
        LOGGER.warning("Memakai fallback cuaca offline karena API tidak terjangkau: %s", last_exc)
        return {
            "location": "Malang-Campus",
            "latitude": latitude,
            "longitude": longitude,
            "observed_at": datetime.now(timezone.utc).isoformat(),
            "outdoor_temp_c": 28.4,
            "outdoor_humidity_pct": 74.0,
            "precipitation_mm": 0.0,
            "wind_speed_kmh": 8.2,
            "weather_code": 2,
            "fetched_at_utc": datetime.now(timezone.utc).isoformat(),
            "source": "open-meteo-offline-fallback",
        }

    raise RuntimeError(f"Gagal mengambil data Open-Meteo setelah {retries} percobaan: {last_exc}")


def upload_to_minio(record: dict, run_dt: datetime | None = None) -> str:
    """Unggah raw JSON cuaca outdoor ke bucket MinIO `iot-raw`."""
    import boto3
    from botocore.config import Config

    now = run_dt or datetime.now(timezone.utc)
    bucket = os.getenv("MINIO_BUCKET_RAW", "iot-raw")
    object_key = f"outdoor_weather/dt={now.strftime('%Y-%m-%d')}/weather_{now.strftime('%H%M%S')}.json"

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
        Body=json.dumps(record, indent=2).encode("utf-8"),
        ContentType="application/json",
    )
    LOGGER.info("Berhasil unggah data cuaca ke s3://%s/%s", bucket, object_key)
    return f"s3://{bucket}/{object_key}"


def extract_and_upload_outdoor_weather() -> str:
    record = fetch_outdoor_weather(allow_offline_fallback=False)
    return upload_to_minio(record)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="SmartIoT-Campus Outdoor Weather Extractor")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Ambil dan tampilkan JSON cuaca tanpa mengunggah ke MinIO",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    if args.dry_run:
        data = fetch_outdoor_weather(retries=1, timeout_sec=5, allow_offline_fallback=True)
        print(json.dumps(data, indent=2))
    else:
        extract_and_upload_outdoor_weather()
