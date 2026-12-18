"""Discord Webhook notifier untuk kegagalan dan ringkasan eksekusi Airflow."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import logging
import os
from typing import Any
from urllib import error as url_error
from urllib import request as url_request

LOGGER = logging.getLogger("discord-notifier")
if not LOGGER.handlers:
    handler = logging.StreamHandler()
    handler.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(name)s - %(message)s"))
    LOGGER.addHandler(handler)
LOGGER.setLevel(logging.INFO)


def _is_valid_webhook(url: str | None) -> bool:
    if not url:
        return False
    cleaned = url.strip()
    if not cleaned.startswith("https://"):
        return False
    if "YOUR_WEBHOOK_ID" in cleaned or "YOUR_WEBHOOK_TOKEN" in cleaned:
        return False
    return True


def build_discord_failure_payload(context: dict[str, Any]) -> dict[str, Any]:
    """Susun payload Discord Embed berwarna merah dari context error Airflow."""
    ti = context.get("task_instance")
    dag_id = getattr(ti, "dag_id", None) or str(context.get("dag_id", "smartiot_batch_pipeline"))
    task_id = getattr(ti, "task_id", None) or str(context.get("task_id", "unknown_task"))
    run_id = str(context.get("run_id") or getattr(ti, "run_id", "manual"))
    try_number = getattr(ti, "try_number", 1)
    log_url = getattr(ti, "log_url", "http://localhost:8080")
    exc = context.get("exception")
    exc_text = str(exc)[:800] if exc else "Task gagal tanpa pesan exception."

    return {
        "username": "SmartIoT Airflow Monitor",
        "embeds": [
            {
                "title": f"Airflow Task Failure: {dag_id}.{task_id}",
                "color": 15158332,
                "description": f"```{exc_text}```",
                "fields": [
                    {"name": "DAG ID", "value": dag_id, "inline": True},
                    {"name": "Task ID", "value": task_id, "inline": True},
                    {"name": "Attempt", "value": str(try_number), "inline": True},
                    {"name": "Run ID", "value": run_id, "inline": False},
                    {"name": "Log URL", "value": str(log_url), "inline": False},
                ],
                "timestamp": datetime.now(timezone.utc).isoformat(),
            }
        ],
    }


def _post_discord(webhook_url: str, payload: dict[str, Any], timeout_sec: int = 10) -> bool:
    data = json.dumps(payload).encode("utf-8")
    req = url_request.Request(
        webhook_url,
        data=data,
        headers={
            "Content-Type": "application/json",
            "User-Agent": "SmartIoT-Campus-Airflow/1.0",
        },
        method="POST",
    )
    try:
        with url_request.urlopen(req, timeout=timeout_sec) as resp:
            return 200 <= resp.status < 300
    except url_error.URLError as exc:
        LOGGER.error("Gagal mengirim alert ke Discord: %s", exc)
        return False


def send_discord_failure_alert(context: dict[str, Any]) -> bool:
    """Callback Airflow on_failure_callback untuk mengirim alert error ke Discord."""
    webhook_url = os.getenv("DISCORD_WEBHOOK_URL", "")
    if not _is_valid_webhook(webhook_url):
        LOGGER.warning("DISCORD_WEBHOOK_URL belum dikonfigurasi; alert Discord dilewati.")
        return False

    payload = build_discord_failure_payload(context)
    sent = _post_discord(webhook_url, payload)
    if sent:
        LOGGER.info("Alert kegagalan terkirim ke Discord untuk %s", payload["embeds"][0]["title"])
    return sent


def send_discord_success_summary(context: dict[str, Any]) -> bool:
    """Kirim ringkasan sukses ke Discord (opsional)."""
    webhook_url = os.getenv("DISCORD_WEBHOOK_URL", "")
    if not _is_valid_webhook(webhook_url):
        return False

    dag_id = str(context.get("dag").dag_id if context.get("dag") else "smartiot_batch_pipeline")
    run_id = str(context.get("run_id", "manual"))
    payload = {
        "username": "SmartIoT Airflow Monitor",
        "embeds": [
            {
                "title": f"Airflow Pipeline Succeeded: {dag_id}",
                "color": 3066993,
                "fields": [
                    {"name": "Run ID", "value": run_id, "inline": False},
                    {"name": "Status", "value": "Semua task & DQ Gate lulus", "inline": True},
                ],
                "timestamp": datetime.now(timezone.utc).isoformat(),
            }
        ],
    }
    return _post_discord(webhook_url, payload)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="SmartIoT-Campus Discord Failure Notifier")
    parser.add_argument("--demo", action="store_true", help="Tampilkan contoh payload JSON embed Discord")
    parser.add_argument("--send", action="store_true", help="Kirim test alert ke DISCORD_WEBHOOK_URL aktif")
    args = parser.parse_args()

    class _DemoTI:
        dag_id = "smartiot_batch_pipeline"
        task_id = "post_load_dq_gate"
        run_id = f"manual__{datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')}"
        try_number = 3
        log_url = "http://localhost:8080/dags/smartiot_batch_pipeline/grid"

    sample_ctx = {
        "task_instance": _DemoTI(),
        "exception": RuntimeError("Simulated pipeline failure triggered for Failure Handling test!"),
    }

    if args.demo or not args.send:
        print("=== CONTOH PAYLOAD NOTIFIKASI ERROR AIRFLOW -> DISCORD ===")
        print(json.dumps(build_discord_failure_payload(sample_ctx), indent=2))
    if args.send:
        ok = send_discord_failure_alert(sample_ctx)
        print("Status kirim Discord:", "TERKIRIM" if ok else "GAGAL / WEBHOOK BELUM DIISI")
