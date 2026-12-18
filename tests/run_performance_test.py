"""Benchmark performa SmartIoT-Campus (Simulator & FastAPI Serving).

Mencetak tabel Markdown hasil latency & throughput yang siap disalin ke Laporan PDF.
"""

from __future__ import annotations

import os
import statistics
import sys
import time

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from ingestion.iot_simulator.sensor_simulator import generate_energy_event, generate_env_event


def benchmark_simulator(events_per_stream: int = 5000) -> dict[str, float]:
    rooms = ["R01", "R02", "R03", "R04", "R05"]
    start = time.perf_counter()
    for i in range(events_per_stream):
        r = rooms[i % len(rooms)]
        generate_env_event(r)
        generate_energy_event(r)
    elapsed = time.perf_counter() - start
    total_events = events_per_stream * 2
    return {
        "total_events": float(total_events),
        "elapsed_sec": round(elapsed, 4),
        "events_per_sec": round(total_events / elapsed, 2),
    }


def benchmark_fastapi(iterations: int = 50) -> dict[str, float] | None:
    try:
        import requests
    except ImportError:
        return None

    api_key = os.getenv("API_KEY", "smartiot_dev_api_key_2026")
    url = "http://localhost:8000/api/v1/rooms/latest"
    headers = {"X-API-Key": api_key}
    latencies_ms: list[float] = []

    try:
        for _ in range(iterations):
            t0 = time.perf_counter()
            resp = requests.get(url, headers=headers, timeout=5)
            resp.raise_for_status()
            latencies_ms.append((time.perf_counter() - t0) * 1000.0)
    except Exception as exc:
        print(f"[INFO] Benchmark FastAPI dilewati (layanan belum berjalan di localhost:8000): {exc}")
        return None

    sorted_lat = sorted(latencies_ms)
    p95_idx = max(0, int(0.95 * len(sorted_lat)) - 1)
    total_sec = sum(latencies_ms) / 1000.0
    return {
        "requests": float(iterations),
        "avg_ms": round(statistics.mean(latencies_ms), 2),
        "p95_ms": round(sorted_lat[p95_idx], 2),
        "max_ms": round(max(latencies_ms), 2),
        "throughput_rps": round(iterations / total_sec, 2),
    }


def main() -> None:
    sim_res = benchmark_simulator()
    api_res = benchmark_fastapi()

    print("\n## SmartIoT-Campus Performance Benchmark Results\n")
    print("| Komponen | Metrik | Hasil Terukur |")
    print("| :--- | :--- | :--- |")
    print(
        f"| IoT Sensor Simulator (Payload Gen) | Throughput ({int(sim_res['total_events'])} event) | "
        f"{sim_res['events_per_sec']} events/sec ({sim_res['elapsed_sec']}s) |"
    )
    if api_res:
        print(f"| FastAPI `/api/v1/rooms/latest` | Average Latency ({int(api_res['requests'])} req) | {api_res['avg_ms']} ms |")
        print(f"| FastAPI `/api/v1/rooms/latest` | p95 Latency | {api_res['p95_ms']} ms |")
        print(f"| FastAPI `/api/v1/rooms/latest` | Sequential Throughput | {api_res['throughput_rps']} req/sec |")


if __name__ == "__main__":
    main()
