"""Aturan Data Quality (DQ), klasifikasi status ruangan, dan skor efisiensi energi.

Ditulis dengan pure Python (tanpa import PySpark di level modul) agar bisa
dipakai bersama oleh Spark Streaming, Spark Batch, unit test, maupun demo CLI lokal.
"""

from __future__ import annotations

import argparse
from collections import Counter
from datetime import datetime, timedelta, timezone
import math
import os
import sys
from typing import Any

VALID_ROOMS = {"R01", "R02", "R03", "R04", "R05"}
ROOM_TEMP_THRESHOLDS = {"R01": 27.0, "R02": 29.0, "R03": 30.0, "R04": 29.0, "R05": 34.0}
ROOM_POWER_THRESHOLDS = {"R01": 5500.0, "R02": 4000.0, "R03": 3000.0, "R04": 2500.0, "R05": 8500.0}

VALID_MAINTENANCE_TYPES = {"CALIBRATION", "FIRMWARE_UPDATE", "SENSOR_REPLACEMENT", "INSPECTION"}
VALID_MAINTENANCE_STATUSES = {"OPEN", "IN_PROGRESS", "COMPLETED"}

# Batas nilai wajar sensor untuk penyaringan Data Quality
TEMP_MIN, TEMP_MAX = -10.0, 70.0
HUMIDITY_MIN, HUMIDITY_MAX = 0.0, 100.0
CO2_MIN, CO2_MAX = 250.0, 5000.0

VOLTAGE_MIN, VOLTAGE_MAX = 100.0, 300.0
CURRENT_MIN, CURRENT_MAX = 0.0, 200.0
POWER_MIN, POWER_MAX = 0.0, 50000.0

# Ambang batas alert real-time
ALERT_CO2_THRESHOLD = 1200.0
ALERT_VOLTAGE_LOW = 190.0
ALERT_VOLTAGE_HIGH = 245.0


def _is_non_empty_str(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _to_finite_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return parsed if math.isfinite(parsed) else None


def _parse_iso_timestamp(value: Any) -> datetime | None:
    if not _is_non_empty_str(value):
        return None
    raw = str(value).strip()
    if raw.endswith("Z"):
        raw = raw[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(raw)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def validate_env_record(
    record: dict[str, Any],
    now: datetime | None = None,
) -> tuple[bool, str | None]:
    """Validasi 1 record sensor lingkungan (suhu, kelembapan, CO2)."""
    for key in ("event_id", "device_id", "room_id", "event_time"):
        if not _is_non_empty_str(record.get(key)):
            return False, f"NULL_OR_EMPTY_{key.upper()}"

    if str(record["room_id"]).strip() not in VALID_ROOMS:
        return False, "UNKNOWN_ROOM_ID"

    event_dt = _parse_iso_timestamp(record.get("event_time"))
    if event_dt is None:
        return False, "INVALID_EVENT_TIME"

    ref_now = now or datetime.now(timezone.utc)
    if event_dt > ref_now + timedelta(minutes=5):
        return False, "FUTURE_EVENT_TIME"

    checks = [
        ("temperature_c", TEMP_MIN, TEMP_MAX, "OUT_OF_RANGE_TEMP"),
        ("humidity_pct", HUMIDITY_MIN, HUMIDITY_MAX, "OUT_OF_RANGE_HUMIDITY"),
        ("co2_ppm", CO2_MIN, CO2_MAX, "OUT_OF_RANGE_CO2"),
    ]
    for field, low, high, reason in checks:
        val = _to_finite_float(record.get(field))
        if val is None or val < low or val > high:
            return False, reason

    return True, None


def validate_energy_record(
    record: dict[str, Any],
    now: datetime | None = None,
) -> tuple[bool, str | None]:
    """Validasi 1 record sensor energi listrik (tegangan, arus, daya)."""
    for key in ("event_id", "device_id", "room_id", "event_time"):
        if not _is_non_empty_str(record.get(key)):
            return False, f"NULL_OR_EMPTY_{key.upper()}"

    if str(record["room_id"]).strip() not in VALID_ROOMS:
        return False, "UNKNOWN_ROOM_ID"

    event_dt = _parse_iso_timestamp(record.get("event_time"))
    if event_dt is None:
        return False, "INVALID_EVENT_TIME"

    ref_now = now or datetime.now(timezone.utc)
    if event_dt > ref_now + timedelta(minutes=5):
        return False, "FUTURE_EVENT_TIME"

    checks = [
        ("voltage_v", VOLTAGE_MIN, VOLTAGE_MAX, "OUT_OF_RANGE_VOLTAGE"),
        ("current_a", CURRENT_MIN, CURRENT_MAX, "OUT_OF_RANGE_CURRENT"),
        ("power_watt", POWER_MIN, POWER_MAX, "OUT_OF_RANGE_POWER"),
    ]
    for field, low, high, reason in checks:
        val = _to_finite_float(record.get(field))
        if val is None or val < low or val > high:
            return False, reason

    return True, None


def clean_and_validate_maintenance_record(
    record: dict[str, Any],
) -> tuple[bool, dict[str, Any], str | None]:
    """Bersihkan spasi/kapitalisasi CSV maintenance lalu validasi terhadap skema."""
    ticket_id = str(record.get("ticket_id") or "").strip()
    device_id = str(record.get("device_id") or "").strip().upper()
    room_id = str(record.get("room_id") or "").strip().upper()
    mtype = str(record.get("maintenance_type") or "").strip().upper()
    status = str(record.get("status") or "").strip().upper()
    tariff = _to_finite_float(record.get("tariff_idr_per_kwh"))
    reported_raw = str(record.get("reported_at") or "").strip()

    cleaned = {
        "ticket_id": ticket_id,
        "device_id": device_id,
        "room_id": room_id,
        "maintenance_type": mtype,
        "status": status,
        "tariff_idr_per_kwh": tariff if tariff is not None else 0.0,
        "reported_at": reported_raw,
    }

    if not ticket_id:
        return False, cleaned, "NULL_TICKET_ID"
    if not device_id:
        return False, cleaned, "NULL_DEVICE_ID"
    if room_id not in VALID_ROOMS:
        return False, cleaned, "UNKNOWN_ROOM_ID"
    if mtype not in VALID_MAINTENANCE_TYPES:
        return False, cleaned, "INVALID_MAINTENANCE_TYPE"
    if status not in VALID_MAINTENANCE_STATUSES:
        return False, cleaned, "INVALID_STATUS"
    if tariff is None or tariff <= 0:
        return False, cleaned, "INVALID_TARIFF"

    parsed_dt = _parse_iso_timestamp(reported_raw)
    if parsed_dt is None:
        return False, cleaned, "INVALID_REPORTED_AT"

    cleaned["reported_at"] = parsed_dt.isoformat()
    return True, cleaned, None


def classify_room_comfort(avg_temp_c: float, avg_co2_ppm: float, room_id: str) -> str:
    """Klasifikasikan kenyamanan termal & udara ruangan berdasarkan ambang ruangan."""
    max_temp = ROOM_TEMP_THRESHOLDS.get(room_id, 30.0)
    if avg_temp_c > max_temp or avg_co2_ppm > ALERT_CO2_THRESHOLD:
        return "CRITICAL"
    if avg_temp_c > (max_temp - 2.0) or avg_co2_ppm > 900.0:
        return "WARM_OR_STUFFY"
    return "OPTIMAL"


def classify_power_status(avg_voltage_v: float, avg_power_watt: float, room_id: str) -> str:
    """Klasifikasikan stabilitas tegangan dan beban daya listrik ruangan."""
    max_power = ROOM_POWER_THRESHOLDS.get(room_id, 5000.0)
    if avg_voltage_v < ALERT_VOLTAGE_LOW or avg_voltage_v > ALERT_VOLTAGE_HIGH:
        return "VOLTAGE_ANOMALY"
    if avg_power_watt > max_power:
        return "OVERLOAD"
    if avg_power_watt > (max_power * 0.85):
        return "HIGH_LOAD"
    return "NORMAL"


def compute_efficiency_score(
    avg_temp_c: float,
    outdoor_temp_c: float,
    avg_co2_ppm: float,
    total_kwh: float,
    open_tickets: int,
) -> tuple[float, str]:
    """Hitung Smart Building Efficiency Score [0-100] dan Grade [A-D]."""
    temp_diff_penalty = max(0.0, abs(avg_temp_c - 24.0) * 4.0)
    if outdoor_temp_c > 32.0 and avg_temp_c <= 26.0:
        temp_diff_penalty = max(0.0, temp_diff_penalty - 4.0)
    thermal_score = max(0.0, min(100.0, 100.0 - temp_diff_penalty))

    air_score = max(0.0, min(100.0, 100.0 - max(0.0, avg_co2_ppm - 400.0) / 10.0))
    energy_score = max(0.0, min(100.0, 100.0 - max(0.0, total_kwh - 2.0) * 8.0))
    health_score = max(0.0, min(100.0, 100.0 - max(0, open_tickets) * 12.0))

    score = round(
        0.30 * thermal_score
        + 0.30 * air_score
        + 0.25 * energy_score
        + 0.15 * health_score,
        2,
    )

    if score >= 85.0:
        grade = "A"
    elif score >= 70.0:
        grade = "B"
    elif score >= 55.0:
        grade = "C"
    else:
        grade = "D"
    return score, grade


def _run_local_dq_demo() -> None:
    """Demo cepat penyaringan Data Quality (Before vs After) di terminal lokal."""
    import random

    repo_root = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
    if repo_root not in sys.path:
        sys.path.insert(0, repo_root)

    from ingestion.iot_simulator.sensor_simulator import (
        ROOMS,
        generate_energy_event,
        generate_env_event,
        inject_dirty_energy,
        inject_dirty_env,
    )

    random.seed(42)
    env_batch = []
    energy_batch = []
    room_list = list(ROOMS.keys())

    for idx in range(50):
        room = room_list[idx % len(room_list)]
        ev = generate_env_event(room)
        en = generate_energy_event(room)
        if idx % 8 == 0:
            ev = inject_dirty_env(ev)
        if idx % 9 == 0:
            en = inject_dirty_energy(en)
        env_batch.append(ev)
        energy_batch.append(en)

    # Tambahkan 2 duplikat event_id
    env_batch.append(dict(env_batch[1]))
    energy_batch.append(dict(energy_batch[1]))

    def evaluate(records, validator):
        seen = set()
        reasons = Counter()
        valid_count = 0
        for rec in records:
            ok, reason = validator(rec)
            if not ok:
                reasons[reason or "UNKNOWN"] += 1
            elif rec["event_id"] in seen:
                reasons["DUPLICATE_EVENT_ID"] += 1
            else:
                seen.add(rec["event_id"])
                valid_count += 1
        total = len(records)
        rejected = total - valid_count
        pass_rate = round((valid_count / total) * 100.0, 2)
        return total, valid_count, rejected, pass_rate, dict(reasons)

    env_res = evaluate(env_batch, validate_env_record)
    eng_res = evaluate(energy_batch, validate_energy_record)

    print("\n=== DEMO DATA QUALITY (BEFORE vs AFTER CLEANING) ===")
    print(f"{'Dataset':<15} | {'Before (Total)':<14} | {'After (Valid)':<13} | {'Quarantine':<10} | {'Pass Rate'}")
    print("-" * 72)
    print(f"{'environment':<15} | {env_res[0]:<14} | {env_res[1]:<13} | {env_res[2]:<10} | {env_res[3]}%")
    print(f"{'energy':<15} | {eng_res[0]:<14} | {eng_res[1]:<13} | {eng_res[2]:<10} | {eng_res[3]}%")
    print("\nBreakdown Alasan Penolakan (Environment):", env_res[4])
    print("Breakdown Alasan Penolakan (Energy)     :", eng_res[4])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="SmartIoT-Campus Data Quality Rules")
    parser.add_argument("--demo", action="store_true", help="Jalankan demo DQ Before vs After lokal")
    args = parser.parse_args()
    if args.demo:
        _run_local_dq_demo()
    else:
        parser.print_help()
