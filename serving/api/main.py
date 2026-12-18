"""FastAPI Serving API untuk SmartIoT-Campus Processed Data Warehouse.

Menyediakan REST API analitik & Data Quality yang dilindungi `X-API-Key`,
mengakses PostgreSQL `smartiot_dw` secara ketat sebagai role `api_readonly`,
dan mengekspor metrik Prometheus pada endpoint `/metrics`.
"""

from __future__ import annotations

from datetime import datetime
import hmac
import logging
import os
import time
from typing import Any

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, Response
import psycopg2
from psycopg2.extras import RealDictCursor
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest

LOGGER = logging.getLogger("smartiot-api")
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s - %(message)s")

REQUEST_COUNT = Counter(
    "smartiot_api_requests_total",
    "Total HTTP requests handled by SmartIoT-Campus API",
    ["method", "endpoint", "status"],
)
REQUEST_LATENCY = Histogram(
    "smartiot_api_request_latency_seconds",
    "HTTP request latency in seconds",
    ["endpoint"],
)

app = FastAPI(
    title="SmartIoT-Campus API",
    description="Authenticated Smart Building IoT Environment, Energy & Data Quality API",
    version="1.0.0",
)


def _get_pg_conn():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "smartiot_dw"),
        user=os.getenv("API_DB_USER", "api_readonly"),
        password=os.getenv("API_DB_PASSWORD", "change_me_api_readonly_pass"),
        cursor_factory=RealDictCursor,
    )


def _serialize_row(row: dict[str, Any]) -> dict[str, Any]:
    return {
        k: (v.isoformat() if isinstance(v, datetime) else v)
        for k, v in dict(row).items()
    }


def verify_api_key(x_api_key: str | None = Header(default=None, alias="X-API-Key")) -> str:
    expected = os.getenv("API_KEY", "smartiot_dev_api_key_2026")
    if not x_api_key or not hmac.compare_digest(x_api_key, expected):
        raise HTTPException(status_code=401, detail="Unauthorized: invalid or missing X-API-Key")
    return x_api_key


@app.middleware("http")
async def track_prometheus_metrics(request: Request, call_next):
    start = time.perf_counter()
    response = await call_next(request)
    elapsed = time.perf_counter() - start
    endpoint = request.url.path
    if endpoint != "/metrics":
        REQUEST_COUNT.labels(request.method, endpoint, str(response.status_code)).inc()
        REQUEST_LATENCY.labels(endpoint).observe(elapsed)
    return response


@app.get("/health", tags=["System"])
def health_check() -> dict[str, str]:
    """Public health check memverifikasi koneksi PostgreSQL (`api_readonly`)."""
    try:
        with _get_pg_conn() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1 AS ok;")
                cur.fetchone()
        return {"status": "healthy", "database": "connected", "db_role": "api_readonly"}
    except Exception as exc:
        LOGGER.error("Health check database failure: %s", exc)
        raise HTTPException(status_code=503, detail=f"Database unavailable: {exc}") from exc


@app.get("/metrics", tags=["Monitoring"])
def prometheus_metrics() -> Response:
    """Expose metrik Prometheus untuk scraping."""
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/api/v1/rooms/latest", tags=["Analytics"])
def get_rooms_latest(_: str = Depends(verify_api_key)) -> dict[str, Any]:
    """Ambil status terbaru lingkungan, daya listrik, cuaca outdoor, dan efisiensi 5 ruangan."""
    with _get_pg_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM vw_room_latest_status ORDER BY room_id;")
            rows = [_serialize_row(r) for r in cur.fetchall()]
    return {"count": len(rows), "rooms": rows}


@app.get("/api/v1/alerts", tags=["Alerts"])
def get_iot_alerts(
    room_id: str | None = Query(default=None, description="Filter opsional room_id, misal R01"),
    severity: str | None = Query(default=None, description="Filter severity: MEDIUM atau HIGH"),
    limit: int = Query(default=20, ge=1, le=200),
    _: str = Depends(verify_api_key),
) -> dict[str, Any]:
    """Ambil daftar alert real-time terbaru dari Spark Structured Streaming."""
    clauses = []
    params: list[Any] = []
    if room_id:
        clauses.append("a.room_id = %s")
        params.append(room_id.strip().upper())
    if severity:
        clauses.append("a.severity = %s")
        params.append(severity.strip().upper())

    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    query = f"""
        SELECT a.alert_id, a.room_id, r.room_name, a.device_id, a.alert_type,
               a.severity, a.metric_value, a.threshold_value, a.message, a.created_at
        FROM fact_iot_alerts a
        JOIN dim_room r ON a.room_id = r.room_id
        {where_sql}
        ORDER BY a.created_at DESC
        LIMIT %s;
    """
    params.append(limit)

    with _get_pg_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(query, params)
            rows = [_serialize_row(r) for r in cur.fetchall()]
    return {"count": len(rows), "alerts": rows}


@app.get("/api/v1/energy/hourly", tags=["Energy KPI"])
def get_energy_hourly(
    room_id: str | None = Query(default=None, description="Filter opsional room_id, misal R01"),
    limit: int = Query(default=24, ge=1, le=200),
    _: str = Depends(verify_api_key),
) -> dict[str, Any]:
    """Ambil ringkasan kWh, estimasi biaya listrik (IDR), dan Efficiency Score per jam."""
    clauses = []
    params: list[Any] = []
    if room_id:
        clauses.append("s.room_id = %s")
        params.append(room_id.strip().upper())

    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    query = f"""
        SELECT s.room_id, r.room_name, s.hour_bucket, s.avg_indoor_temp_c, s.outdoor_temp_c,
               s.avg_co2_ppm, s.total_kwh, s.estimated_cost_idr, s.open_maintenance_tickets,
               s.efficiency_score, s.efficiency_grade, s.computed_at
        FROM fact_energy_hourly_summary s
        JOIN dim_room r ON s.room_id = r.room_id
        {where_sql}
        ORDER BY s.hour_bucket DESC, s.room_id ASC
        LIMIT %s;
    """
    params.append(limit)

    with _get_pg_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(query, params)
            rows = [_serialize_row(r) for r in cur.fetchall()]
    return {"count": len(rows), "energy_summaries": rows}


@app.get("/api/v1/data-quality/summary", tags=["Data Quality"])
def get_data_quality_summary(
    limit: int = Query(default=20, ge=1, le=100),
    _: str = Depends(verify_api_key),
) -> dict[str, Any]:
    """Ambil ringkasan kualitas data (Before vs After) dari dq_audit_log."""
    with _get_pg_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    COALESCE(SUM(total_records), 0) AS total_records,
                    COALESCE(SUM(valid_records), 0) AS valid_records,
                    COALESCE(SUM(rejected_records), 0) AS rejected_records,
                    COALESCE(
                        ROUND((SUM(valid_records)::numeric / NULLIF(SUM(total_records), 0)) * 100, 2),
                        100.0
                    ) AS overall_pass_rate_pct
                FROM dq_audit_log;
                """
            )
            totals = _serialize_row(cur.fetchone())

            cur.execute(
                """
                SELECT audit_id, pipeline_stage, dataset_name, run_time,
                       total_records, valid_records, rejected_records,
                       pass_rate_pct, rejection_breakdown
                FROM dq_audit_log
                ORDER BY run_time DESC
                LIMIT %s;
                """,
                (limit,),
            )
            recent = [_serialize_row(r) for r in cur.fetchall()]

    return {"summary": totals, "recent_runs": recent}
