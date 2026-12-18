"""SmartIoT-Campus Sensor Simulator (MQTT Publisher).

Mensimulasikan 2 jenis aliran data sensor IoT secara real-time untuk 5 ruangan kampus:
1. Environment Telemetry (temperature_c, humidity_pct, co2_ppm)
2. Energy Telemetry (voltage_v, current_a, power_watt)

Mendukung injeksi data kotor (--dirty-rate) untuk pengujian Data Quality
serta injeksi lonjakan anomali (--anomaly-rate) untuk pengujian Real-time Alerting.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import logging
import os
import random
import signal
import sys
import time
import uuid

ROOMS = {
    "R01": {"name": "Ruang Server", "temp_base": 21.0, "co2_base": 460.0, "power_base": 4200.0},
    "R02": {"name": "Lab Komputasi", "temp_base": 24.0, "co2_base": 620.0, "power_base": 2800.0},
    "R03": {"name": "Ruang Kuliah A", "temp_base": 26.0, "co2_base": 750.0, "power_base": 1900.0},
    "R04": {"name": "Perpustakaan", "temp_base": 25.0, "co2_base": 540.0, "power_base": 1400.0},
    "R05": {"name": "Panel Listrik Utama", "temp_base": 29.0, "co2_base": 440.0, "power_base": 6500.0},
}

_RUNNING = True


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "service": "iot-sensor-simulator",
            "message": record.getMessage(),
        }
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload)


def setup_logger() -> logging.Logger:
    logger = logging.getLogger("iot-sensor-simulator")
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(JsonFormatter())
        logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    return logger


def _iso_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def generate_env_event(
    room_id: str,
    anomaly: bool = False,
    event_time: str | None = None,
    event_id: str | None = None,
) -> dict:
    """Bangkitkan satu event telemetri lingkungan ruangan (suhu, kelembapan, CO2)."""
    profile = ROOMS.get(room_id, ROOMS["R01"])
    temp_c = max(16.0, random.gauss(profile["temp_base"], 1.2))
    humidity = max(35.0, min(85.0, random.gauss(55.0, 5.0)))
    co2_ppm = max(380.0, random.gauss(profile["co2_base"], 60.0))

    if anomaly:
        # Memicu alert OVERHEAT (>30C) atau POOR_AIR (>1200 ppm)
        if random.random() < 0.6:
            temp_c = round(random.uniform(32.5, 41.0), 2)
        else:
            co2_ppm = round(random.uniform(1350.0, 2200.0), 2)

    return {
        "event_id": event_id or str(uuid.uuid4()),
        "device_id": f"ENV-{room_id}",
        "room_id": room_id,
        "event_time": event_time or _iso_now(),
        "temperature_c": round(temp_c, 2),
        "humidity_pct": round(humidity, 2),
        "co2_ppm": round(co2_ppm, 2),
    }


def generate_energy_event(
    room_id: str,
    anomaly: bool = False,
    event_time: str | None = None,
    event_id: str | None = None,
) -> dict:
    """Bangkitkan satu event telemetri kelistrikan (tegangan, arus, daya)."""
    profile = ROOMS.get(room_id, ROOMS["R01"])
    voltage_v = random.gauss(220.0, 2.5)
    target_power = max(300.0, random.gauss(profile["power_base"], profile["power_base"] * 0.08))

    if anomaly:
        # Memicu alert VOLTAGE_ANOMALY (<190V atau >245V) atau lonjakan daya
        voltage_v = random.choice([random.uniform(168.0, 185.0), random.uniform(248.0, 265.0)])

    power_factor = 0.92
    current_a = target_power / (max(100.0, voltage_v) * power_factor)
    power_watt = voltage_v * current_a * power_factor

    return {
        "event_id": event_id or str(uuid.uuid4()),
        "device_id": f"PWR-{room_id}",
        "room_id": room_id,
        "event_time": event_time or _iso_now(),
        "voltage_v": round(voltage_v, 2),
        "current_a": round(current_a, 2),
        "power_watt": round(power_watt, 2),
    }


def inject_dirty_env(record: dict, dirty_type: str | None = None) -> dict:
    """Suntikkan data kotor pada event lingkungan untuk pengujian Data Quality."""
    mutated = dict(record)
    mode = dirty_type or random.choice(
        ["negative_temp", "humidity_over_100", "null_device", "unknown_room", "negative_co2"]
    )
    if mode == "negative_temp":
        mutated["temperature_c"] = -999.0
    elif mode == "humidity_over_100":
        mutated["humidity_pct"] = 145.0
    elif mode == "null_device":
        mutated["device_id"] = None
    elif mode == "unknown_room":
        mutated["room_id"] = "R99"
    elif mode == "negative_co2":
        mutated["co2_ppm"] = -50.0
    return mutated


def inject_dirty_energy(record: dict, dirty_type: str | None = None) -> dict:
    """Suntikkan data kotor pada event energi untuk pengujian Data Quality."""
    mutated = dict(record)
    mode = dirty_type or random.choice(
        ["negative_voltage", "extreme_power", "null_room", "negative_current"]
    )
    if mode == "negative_voltage":
        mutated["voltage_v"] = -220.0
    elif mode == "extreme_power":
        mutated["power_watt"] = 999999.0
    elif mode == "null_room":
        mutated["room_id"] = None
    elif mode == "negative_current":
        mutated["current_a"] = -15.0
    return mutated


def _connect_mqtt(host: str, port: int, logger: logging.Logger):
    import paho.mqtt.client as mqtt

    client_kwargs = {"client_id": f"smartiot-sim-{uuid.uuid4().hex[:6]}"}
    if hasattr(mqtt, "CallbackAPIVersion"):
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, **client_kwargs)
    else:
        client = mqtt.Client(**client_kwargs)

    attempt = 0
    while _RUNNING:
        attempt += 1
        try:
            client.connect(host, port, keepalive=60)
            client.loop_start()
            logger.info(f"Connected to MQTT broker at {host}:{port}")
            return client
        except Exception as exc:
            wait_sec = min(15, 2 + attempt)
            logger.warning(f"MQTT broker unavailable (attempt {attempt}): {exc}. Retrying in {wait_sec}s")
            time.sleep(wait_sec)
    return None


def _handle_stop(signum, frame):
    global _RUNNING
    _RUNNING = False


def run_simulator(
    mqtt_host: str,
    mqtt_port: int,
    interval_sec: float,
    dirty_rate: float,
    anomaly_rate: float,
    stress_count: int = 0,
    dry_run: bool = False,
) -> int:
    logger = setup_logger()
    signal.signal(signal.SIGINT, _handle_stop)
    signal.signal(signal.SIGTERM, _handle_stop)

    mqtt_client = None if dry_run else _connect_mqtt(mqtt_host, mqtt_port, logger)
    if not dry_run and mqtt_client is None:
        return 1

    sent_total = 0
    dirty_total = 0
    last_env_id: str | None = None
    cycles = 0

    try:
        while _RUNNING:
            cycles += 1
            for room_id in ROOMS:
                env_evt = generate_env_event(room_id, anomaly=(random.random() < anomaly_rate))
                if last_env_id and random.random() < (dirty_rate * 0.25):
                    env_evt["event_id"] = last_env_id
                    dirty_total += 1
                elif random.random() < dirty_rate:
                    env_evt = inject_dirty_env(env_evt)
                    dirty_total += 1
                else:
                    last_env_id = env_evt["event_id"]

                energy_evt = generate_energy_event(room_id, anomaly=(random.random() < anomaly_rate))
                if random.random() < dirty_rate:
                    energy_evt = inject_dirty_energy(energy_evt)
                    dirty_total += 1

                if dry_run:
                    if sent_total < 4:
                        print(f"[MQTT topic: iot/rooms/{room_id}/environment]", json.dumps(env_evt))
                        print(f"[MQTT topic: iot/rooms/{room_id}/energy]     ", json.dumps(energy_evt))
                else:
                    mqtt_client.publish(
                        f"iot/rooms/{room_id}/environment", json.dumps(env_evt), qos=1
                    )
                    mqtt_client.publish(
                        f"iot/rooms/{room_id}/energy", json.dumps(energy_evt), qos=1
                    )

                sent_total += 2
                if stress_count > 0 and sent_total >= stress_count:
                    break

            if dry_run:
                sample_dirty = inject_dirty_env(generate_env_event("R01"), dirty_type="negative_temp")
                print("[SAMPLE DIRTY DATA]", json.dumps(sample_dirty))
                break

            if cycles % 10 == 0 or (stress_count > 0 and sent_total >= stress_count):
                logger.info(
                    json.dumps(
                        {
                            "event": "mqtt_publish_heartbeat",
                            "cycles": cycles,
                            "sent_total": sent_total,
                            "dirty_or_dup_injected": dirty_total,
                        }
                    )
                )

            if stress_count > 0 and sent_total >= stress_count:
                break

            time.sleep(interval_sec)
    finally:
        if mqtt_client is not None:
            mqtt_client.loop_stop()
            mqtt_client.disconnect()
        logger.info(f"Simulator stopped cleanly. Total events generated: {sent_total}")
    return 0


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="SmartIoT-Campus MQTT Sensor Simulator")
    parser.add_argument(
        "--interval",
        type=float,
        default=float(os.getenv("PUBLISH_INTERVAL_SEC", "2.0")),
        help="Interval detik antar siklus publikasi 5 ruangan",
    )
    parser.add_argument(
        "--dirty-rate",
        type=float,
        default=float(os.getenv("DIRTY_DATA_RATE", "0.08")),
        help="Probabilitas [0.0-1.0] injeksi data kotor atau duplikat",
    )
    parser.add_argument(
        "--anomaly-rate",
        type=float,
        default=float(os.getenv("ANOMALY_RATE", "0.05")),
        help="Probabilitas [0.0-1.0] lonjakan anomali suhu/CO2/tegangan",
    )
    parser.add_argument(
        "--stress-count",
        type=int,
        default=0,
        help="Jika > 0, kirim sejumlah N pesan lalu berhenti (untuk Performance Testing)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Tampilkan contoh payload JSON di terminal tanpa terhubung ke broker MQTT",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    sys.exit(
        run_simulator(
            mqtt_host=os.getenv("MQTT_BROKER_HOST", "mosquitto"),
            mqtt_port=int(os.getenv("MQTT_BROKER_PORT", "1883")),
            interval_sec=args.interval,
            dirty_rate=args.dirty_rate,
            anomaly_rate=args.anomaly_rate,
            stress_count=args.stress_count,
            dry_run=args.dry_run,
        )
    )
