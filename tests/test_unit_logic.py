"""Unit tests lokal untuk logika inti SmartIoT-Campus (tanpa Docker / library eksternal)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import os
import sys
import unittest
from unittest.mock import patch

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
DAGS_DIR = os.path.join(REPO_ROOT, "orchestration", "dags")
for path in (REPO_ROOT, DAGS_DIR):
    if path not in sys.path:
        sys.path.insert(0, path)

from discord_notifier import build_discord_failure_payload, send_discord_failure_alert
from ingestion.iot_simulator.sensor_simulator import (
    generate_energy_event,
    generate_env_event,
    inject_dirty_energy,
    inject_dirty_env,
)
from ingestion.mqtt_kafka_bridge.bridge import extract_partition_key, route_mqtt_topic
from processing.batch.dq_rules import (
    classify_power_status,
    classify_room_comfort,
    clean_and_validate_maintenance_record,
    compute_efficiency_score,
    validate_energy_record,
    validate_env_record,
)


class TestDataQualityRules(unittest.TestCase):
    def test_valid_env_record_passes(self):
        evt = generate_env_event("R01")
        is_valid, reason = validate_env_record(evt)
        self.assertTrue(is_valid, f"Seharusnya valid, tapi ditolak: {reason}")
        self.assertIsNone(reason)

    def test_dirty_env_modes_rejected(self):
        base = generate_env_event("R02")
        for mode, expected_reason in [
            ("negative_temp", "OUT_OF_RANGE_TEMP"),
            ("humidity_over_100", "OUT_OF_RANGE_HUMIDITY"),
            ("null_device", "NULL_OR_EMPTY_DEVICE_ID"),
            ("unknown_room", "UNKNOWN_ROOM_ID"),
            ("negative_co2", "OUT_OF_RANGE_CO2"),
        ]:
            dirty = inject_dirty_env(base, dirty_type=mode)
            is_valid, reason = validate_env_record(dirty)
            self.assertFalse(is_valid)
            self.assertEqual(reason, expected_reason)

    def test_future_timestamp_and_nan_rejected(self):
        future_ts = (datetime.now(timezone.utc) + timedelta(minutes=15)).isoformat()
        evt_future = generate_env_event("R01", event_time=future_ts)
        ok_f, reason_f = validate_env_record(evt_future)
        self.assertFalse(ok_f)
        self.assertEqual(reason_f, "FUTURE_EVENT_TIME")

        evt_nan = generate_env_event("R01")
        evt_nan["temperature_c"] = float("nan")
        ok_n, reason_n = validate_env_record(evt_nan)
        self.assertFalse(ok_n)
        self.assertEqual(reason_n, "OUT_OF_RANGE_TEMP")

    def test_valid_energy_record_passes(self):
        evt = generate_energy_event("R03")
        is_valid, reason = validate_energy_record(evt)
        self.assertTrue(is_valid, f"Seharusnya valid, tapi ditolak: {reason}")
        self.assertIsNone(reason)

    def test_dirty_energy_modes_rejected(self):
        base = generate_energy_event("R04")
        for mode, expected_reason in [
            ("negative_voltage", "OUT_OF_RANGE_VOLTAGE"),
            ("extreme_power", "OUT_OF_RANGE_POWER"),
            ("null_room", "NULL_OR_EMPTY_ROOM_ID"),
            ("negative_current", "OUT_OF_RANGE_CURRENT"),
        ]:
            dirty = inject_dirty_energy(base, dirty_type=mode)
            is_valid, reason = validate_energy_record(dirty)
            self.assertFalse(is_valid)
            self.assertEqual(reason, expected_reason)

    def test_maintenance_csv_cleaning_and_validation(self):
        messy_valid = {
            "ticket_id": " MNT-001 ",
            "device_id": " env-r01 ",
            "room_id": " r01 ",
            "maintenance_type": "  calibration ",
            "status": "open  ",
            "tariff_idr_per_kwh": "1444.70",
            "reported_at": "2026-12-15T10:00:00+07:00",
        }
        ok, cleaned, reason = clean_and_validate_maintenance_record(messy_valid)
        self.assertTrue(ok, f"Data kotor yang bisa dibersihkan seharusnya lolos: {reason}")
        self.assertIsNone(reason)
        self.assertEqual(cleaned["ticket_id"], "MNT-001")
        self.assertEqual(cleaned["device_id"], "ENV-R01")
        self.assertEqual(cleaned["room_id"], "R01")
        self.assertEqual(cleaned["maintenance_type"], "CALIBRATION")
        self.assertEqual(cleaned["status"], "OPEN")

        bad_type = dict(messy_valid, maintenance_type="UNKNOWN_TASK")
        ok2, _, reason2 = clean_and_validate_maintenance_record(bad_type)
        self.assertFalse(ok2)
        self.assertEqual(reason2, "INVALID_MAINTENANCE_TYPE")

        empty_room = dict(messy_valid, room_id="")
        ok3, _, reason3 = clean_and_validate_maintenance_record(empty_room)
        self.assertFalse(ok3)
        self.assertEqual(reason3, "UNKNOWN_ROOM_ID")

    def test_classifiers_and_efficiency_score(self):
        self.assertEqual(classify_room_comfort(22.0, 500.0, "R01"), "OPTIMAL")
        self.assertEqual(classify_room_comfort(28.5, 500.0, "R01"), "CRITICAL")
        self.assertEqual(classify_room_comfort(24.0, 1400.0, "R02"), "CRITICAL")

        self.assertEqual(classify_power_status(220.0, 2000.0, "R02"), "NORMAL")
        self.assertEqual(classify_power_status(175.0, 2000.0, "R02"), "VOLTAGE_ANOMALY")
        self.assertEqual(classify_power_status(220.0, 4800.0, "R02"), "OVERLOAD")

        score_good, grade_good = compute_efficiency_score(24.0, 28.0, 450.0, 1.5, 0)
        self.assertGreaterEqual(score_good, 85.0)
        self.assertEqual(grade_good, "A")

        score_bad, grade_bad = compute_efficiency_score(36.0, 31.0, 1600.0, 12.0, 5)
        self.assertLess(score_bad, 55.0)
        self.assertEqual(grade_bad, "D")


class TestBridgeSimulatorAndDiscord(unittest.TestCase):
    def test_mqtt_kafka_bridge_routing_and_key(self):
        self.assertEqual(route_mqtt_topic("iot/rooms/R01/environment"), "iot.environment")
        self.assertEqual(route_mqtt_topic("iot/rooms/R02/energy"), "iot.energy")
        self.assertIsNone(route_mqtt_topic("unknown/topic"))

        self.assertEqual(extract_partition_key(b'{"room_id": "R03", "power_watt": 1900}'), "R03")
        self.assertIsNone(extract_partition_key(b"not-json"))

    def test_anomaly_generation_crosses_alert_thresholds(self):
        saw_env_alert = False
        for _ in range(25):
            evt = generate_env_event("R01", anomaly=True)
            if evt["temperature_c"] > 27.0 or evt["co2_ppm"] > 1200.0:
                saw_env_alert = True
                break
        self.assertTrue(saw_env_alert)

        saw_voltage_anomaly = False
        for _ in range(25):
            en = generate_energy_event("R01", anomaly=True)
            if en["voltage_v"] < 190.0 or en["voltage_v"] > 245.0:
                saw_voltage_anomaly = True
                break
        self.assertTrue(saw_voltage_anomaly)

    def test_discord_payload_and_skip_when_unset(self):
        class DummyTI:
            dag_id = "smartiot_batch_pipeline"
            task_id = "post_load_dq_gate"
            run_id = "manual__2026-12-15"
            try_number = 3
            log_url = "http://localhost:8080/log"

        ctx = {"task_instance": DummyTI(), "exception": RuntimeError("Simulated error")}
        payload = build_discord_failure_payload(ctx)
        self.assertEqual(
            payload["embeds"][0]["title"],
            "Airflow Task Failure: smartiot_batch_pipeline.post_load_dq_gate",
        )
        self.assertIn("Simulated error", payload["embeds"][0]["description"])

        with patch.dict(os.environ, {"DISCORD_WEBHOOK_URL": ""}, clear=False):
            self.assertFalse(send_discord_failure_alert(ctx))


if __name__ == "__main__":
    unittest.main()
