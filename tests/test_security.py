"""Security tests memvalidasi autentikasi X-API-Key FastAPI dan RBAC PostgreSQL."""

from __future__ import annotations

import os
import unittest

import psycopg2
from psycopg2 import errors as pg_errors
import requests


class TestSecurityControls(unittest.TestCase):
    def test_fastapi_rejects_missing_or_invalid_api_key(self):
        url = "http://localhost:8000/api/v1/rooms/latest"

        no_key_resp = requests.get(url, timeout=5)
        self.assertEqual(no_key_resp.status_code, 401)

        bad_key_resp = requests.get(url, headers={"X-API-Key": "wrong_secret_key"}, timeout=5)
        self.assertEqual(bad_key_resp.status_code, 401)

    def test_fastapi_allows_valid_api_key(self):
        api_key = os.getenv("API_KEY", "smartiot_dev_api_key_2026")
        resp = requests.get(
            "http://localhost:8000/api/v1/rooms/latest",
            headers={"X-API-Key": api_key},
            timeout=5,
        )
        self.assertEqual(resp.status_code, 200)

    def test_postgres_api_readonly_cannot_write_or_delete(self):
        conn = psycopg2.connect(
            host=os.getenv("POSTGRES_HOST", "127.0.0.1"),
            port=int(os.getenv("POSTGRES_PORT", "5432")),
            dbname=os.getenv("POSTGRES_DB", "smartiot_dw"),
            user="api_readonly",
            password=os.getenv("API_DB_PASSWORD", "change_me_api_readonly_pass"),
        )
        try:
            with conn.cursor() as cur:
                with self.assertRaises(pg_errors.InsufficientPrivilege):
                    cur.execute(
                        "INSERT INTO dim_room (room_id, room_name, building_floor, room_type, max_temp_threshold, max_power_threshold) "
                        "VALUES ('R99', 'Fake', 'L9', 'test', 30.0, 1000.0);"
                    )
                conn.rollback()

                with self.assertRaises(pg_errors.InsufficientPrivilege):
                    cur.execute("DELETE FROM fact_iot_alerts;")
                conn.rollback()
        finally:
            conn.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
