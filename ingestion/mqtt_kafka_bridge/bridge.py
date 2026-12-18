"""Bridge antara MQTT Broker (Mosquitto) dan Apache Kafka.

Berlangganan ke topik MQTT (`iot/rooms/+/environment` dan `iot/rooms/+/energy`),
mengambil `room_id` sebagai Kafka partition key agar urutan per ruangan terjaga,
lalu meneruskan payload JSON mentah ke topik Kafka yang sesuai.
"""

from __future__ import annotations

from datetime import datetime, timezone
import json
import logging
import os
import signal
import sys
import time
import uuid

_RUNNING = True


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "service": "mqtt-kafka-bridge",
            "message": record.getMessage(),
        }
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload)


def setup_logger() -> logging.Logger:
    logger = logging.getLogger("mqtt-kafka-bridge")
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(JsonFormatter())
        logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    return logger


def route_mqtt_topic(
    mqtt_topic: str,
    topic_env: str = "iot.environment",
    topic_energy: str = "iot.energy",
) -> str | None:
    """Petakan topik MQTT ruangan menjadi topik tujuan di Apache Kafka."""
    parts = [p for p in mqtt_topic.strip().split("/") if p]
    if len(parts) < 3 or parts[0] != "iot" or parts[1] != "rooms":
        return None
    suffix = parts[-1]
    if suffix == "environment":
        return topic_env
    if suffix == "energy":
        return topic_energy
    return None


def extract_partition_key(payload_bytes: bytes) -> str | None:
    """Ekstrak `room_id` dari payload JSON sebagai Kafka partition key."""
    try:
        parsed = json.loads(payload_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
    if not isinstance(parsed, dict):
        return None
    room_id = parsed.get("room_id")
    if isinstance(room_id, str) and room_id.strip():
        return room_id.strip()
    return None


def _connect_kafka(bootstrap_servers: str, logger: logging.Logger):
    from kafka import KafkaProducer

    attempt = 0
    while _RUNNING:
        attempt += 1
        try:
            producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers.split(","),
                key_serializer=lambda k: k.encode("utf-8") if k else None,
                acks="all",
                retries=5,
                linger_ms=10,
            )
            logger.info(f"Connected to Kafka broker(s): {bootstrap_servers}")
            return producer
        except Exception as exc:
            wait_sec = min(15, 2 + attempt)
            logger.warning(f"Kafka unavailable (attempt {attempt}): {exc}. Retrying in {wait_sec}s")
            time.sleep(wait_sec)
    return None


def _handle_stop(signum, frame):
    global _RUNNING
    _RUNNING = False


def run_bridge() -> int:
    import paho.mqtt.client as mqtt

    logger = setup_logger()
    signal.signal(signal.SIGINT, _handle_stop)
    signal.signal(signal.SIGTERM, _handle_stop)

    mqtt_host = os.getenv("MQTT_BROKER_HOST", "mosquitto")
    mqtt_port = int(os.getenv("MQTT_BROKER_PORT", "1883"))
    kafka_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    topic_env = os.getenv("KAFKA_TOPIC_ENV", "iot.environment")
    topic_energy = os.getenv("KAFKA_TOPIC_ENERGY", "iot.energy")

    producer = _connect_kafka(kafka_servers, logger)
    if producer is None:
        return 1

    counters = {"forwarded": 0, "dropped": 0}

    def on_connect(client, userdata, flags, reason_code, properties=None):
        logger.info(f"Connected to MQTT {mqtt_host}:{mqtt_port} (reason={reason_code}); subscribing...")
        client.subscribe("iot/rooms/+/environment", qos=1)
        client.subscribe("iot/rooms/+/energy", qos=1)

    def on_message(client, userdata, msg):
        target_topic = route_mqtt_topic(msg.topic, topic_env=topic_env, topic_energy=topic_energy)
        if not target_topic:
            counters["dropped"] += 1
            return
        key = extract_partition_key(msg.payload)
        producer.send(target_topic, key=key, value=msg.payload)
        counters["forwarded"] += 1
        if counters["forwarded"] % 50 == 0:
            producer.flush()
            logger.info(
                json.dumps(
                    {
                        "event": "bridge_heartbeat",
                        "forwarded_total": counters["forwarded"],
                        "dropped_total": counters["dropped"],
                    }
                )
            )

    client_kwargs = {"client_id": f"mqtt-kafka-bridge-{uuid.uuid4().hex[:6]}"}
    if hasattr(mqtt, "CallbackAPIVersion"):
        mqtt_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, **client_kwargs)
    else:
        mqtt_client = mqtt.Client(**client_kwargs)

    mqtt_client.on_connect = on_connect
    mqtt_client.on_message = on_message

    attempt = 0
    while _RUNNING:
        attempt += 1
        try:
            mqtt_client.connect(mqtt_host, mqtt_port, keepalive=60)
            break
        except Exception as exc:
            wait_sec = min(15, 2 + attempt)
            logger.warning(f"Mosquitto unavailable (attempt {attempt}): {exc}. Retrying in {wait_sec}s")
            time.sleep(wait_sec)

    mqtt_client.loop_start()
    try:
        while _RUNNING:
            time.sleep(1)
    finally:
        mqtt_client.loop_stop()
        mqtt_client.disconnect()
        producer.flush()
        producer.close()
        logger.info(f"Bridge stopped cleanly. Total forwarded={counters['forwarded']}")
    return 0


if __name__ == "__main__":
    sys.exit(run_bridge())
