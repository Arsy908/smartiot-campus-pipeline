# Pembagian Tugas Tim (5 Anggota) — SmartIoT-Campus

| Anggota | Peran Utama | Komponen Kode yang Dikelola | Pengujian & Bab Laporan PDF |
| :--- | :--- | :--- | :--- |
| **Anggota 1** | **Infra, Storage & Security Lead** | `docker-compose.yml`, `.env.example`, `infra/postgres/` (Star Schema + RBAC), `infra/minio/` | **Security Testing**, Bab Arsitektur, Skema Data, Infrastruktur, Cloud Mapping, dan Keamanan. |
| **Anggota 2** | **IoT Ingestion & Stream Processing Lead** | `ingestion/iot_simulator/`, `infra/mosquitto/`, `ingestion/mqtt_kafka_bridge/`, `processing/streaming/spark_stream_job.py` | **Performance Testing** (throughput & latency stream), Bab Data Acquisition & Stream Processing. |
| **Anggota 3** | **Batch Processing & Data Quality Lead** | `ingestion/batch_extractors/`, `processing/batch/dq_rules.py`, `processing/batch/spark_batch_etl.py` | **Data Quality Testing** (bukti Before vs After & Quarantine), Bab ETL/ELT, Data Quality & Batch Processing. |
| **Anggota 4** | **Orchestration & Monitoring Lead** | `orchestration/dags/` (Airflow DAG + Discord notifier), `infra/prometheus/`, `infra/grafana/dashboards/infra_pipeline_monitoring.json` | **Failure Handling Testing** (simulasi error, retry, alert Discord, recovery), Bab Orchestration, Monitoring & Logging. |
| **Anggota 5** | **Serving, Dashboard & QA Lead** | `serving/api/main.py` (FastAPI), `infra/grafana/dashboards/smartiot_command_center.json`, `README.md` | **Functional & Integration Testing**, Kompilasi akhir Laporan PDF & skenario demo presentasi. |

---

## Alur Kerja Git Paralel yang Disarankan

1. Buat branch per fitur dari `main`:
   - `feat/infra-storage-security` (Anggota 1)
   - `feat/iot-mqtt-kafka-spark` (Anggota 2)
   - `feat/batch-etl-dq` (Anggota 3)
   - `feat/airflow-prometheus-monitoring` (Anggota 4)
   - `feat/fastapi-grafana-serving` (Anggota 5)
2. Sebelum membuat Pull Request ke `main`, selalu jalankan unit test lokal:
   ```powershell
   python -m unittest discover -s tests -p "test_unit_logic.py" -v
   ```
3. Pastikan file `.env` tidak pernah di-commit ke repository (hanya `.env.example`).
