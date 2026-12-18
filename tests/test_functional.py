"""Functional tests terhadap layanan SmartIoT-Campus yang aktif di Docker."""

from __future__ import annotations

import os
import unittest

import psycopg2
import requests


class TestFunctionalServices(unittest.TestCase):
    def test_fastapi_health(self):
        resp = requests.get("http://localhost:8000/health", timeout=5)
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(resp.json().get("status"), "healthy")

    def test_grafana_health(self):
        resp = requests.get("http://localhost:3000/api/health", timeout=5)
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(resp.json().get("database"), "ok")

    def test_prometheus_health(self):
        resp = requests.get("http://localhost:9090/-/healthy", timeout=5)
        self.assertEqual(resp.status_code, 200)

    def test_airflow_health(self):
        resp = requests.get("http://localhost:8080/health", timeout=10)
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(resp.json().get("metadatabase", {}).get("status"), "healthy")

    def test_postgres_dimensions_seeded(self):
        conn = psycopg2.connect(
            host=os.getenv("POSTGRES_HOST", "127.0.0.1"),
            port=int(os.getenv("POSTGRES_PORT", "5432")),
            dbname=os.getenv("POSTGRES_DB", "smartiot_dw"),
            user="api_readonly",
            password=os.getenv("API_DB_PASSWORD", "change_me_api_readonly_pass"),
        )
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM dim_room;")
                self.assertEqual(cur.fetchone()[0], 5)
                cur.execute("SELECT COUNT(*) FROM dim_device;")
                self.assertEqual(cur.fetchone()[0], 10)
        finally:
            conn.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
