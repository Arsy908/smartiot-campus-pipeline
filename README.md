# SmartIoT-Campus — End-to-End Smart Building IoT Data Engineering Pipeline

**Final Project — Pemrosesan dan Infrastruktur Data**  
Studi Kasus: **Smart IoT Sensor Monitoring (Lingkungan & Energi 5 Ruangan Kampus)**

`SmartIoT-Campus` adalah infrastruktur pemrosesan data *end-to-end* terintegrasi berbasis **Docker Compose** yang menggabungkan:
- **Streaming IoT Pipeline**: Sensor lingkungan & kelistrikan (`R01–R05`) mengirim JSON tiap 2 detik lewat **MQTT (Eclipse Mosquitto)** → dijembatani ke **Apache Kafka (KRaft)** → diproses **Spark Structured Streaming** (validasi, *1-minute tumbling window*, dan real-time alert `OVERHEAT`, `POOR_AIR`, `VOLTAGE_ANOMALY`, `HIGH_LOAD`).
- **Batch Enrichment Pipeline**: Mengambil cuaca luar ruangan nyata dari **Open-Meteo REST API** dan laporan maintenance + tarif listrik (CSV) melalui **Apache Airflow** → **Spark Batch ETL** untuk menghitung **kWh**, **biaya listrik (IDR)**, dan **Efficiency Score**.
- **Data Lake & Data Warehouse**: **MinIO** (`iot-raw` untuk data mentah, `iot-quarantine` untuk baris rusak) dan **PostgreSQL 16** dengan **Star Schema** (`smartiot_dw`) + **RBAC** ketat (`etl_writer` vs `api_readonly`).
- **Serving & Observability**: **FastAPI** (autentikasi `X-API-Key` + Swagger `/docs`), **Grafana** (2 dashboard: *Command Center* & *Infra Monitoring*), **Prometheus + cAdvisor + Exporters**, serta notifikasi kegagalan **Discord Webhook**.

---

## Prasyarat Sistem

- **Docker Desktop** (dengan Docker Compose v2) aktif dan berjalan
- **RAM disarankan**: 16 GB (total anggaran limit container ~7.5 GB)
- **Python 3.11+** di host (untuk menjalankan skrip pengujian)
- **Discord Webhook URL** (untuk menerima alert error dari Apache Airflow)

---

## Cara Menjalankan Sistem (Quick Start)

1. **Masuk ke folder proyek & salin template environment variable:**
   ```powershell
   cd C:\Users\ANDYS\.gemini\antigravity\scratch\smart-iot-pipeline
   Copy-Item .env.example .env
   ```
   Edit `.env` dan isi `DISCORD_WEBHOOK_URL` dengan webhook channel Discord tim kalian.

2. **Build dan jalankan seluruh layanan:**
   ```powershell
   docker compose up --build -d
   ```
   Tunggu ± 1–2 menit hingga container init (`minio-init`, `kafka-init`, `airflow-init`) selesai (`exited 0`) dan seluruh layanan utama berstatus `healthy`.

3. **Cek status container:**
   ```powershell
   docker compose ps
   ```

---

## Daftar Layanan & Port Akses

| Layanan | URL Lokal | Kredensial Default (`.env.example`) | Fungsi |
| :--- | :--- | :--- | :--- |
| **Grafana** | http://localhost:3000 | `grafana_admin` / `change_me_grafana_pass` | Dashboard IoT Command Center & Monitoring Infra |
| **FastAPI Docs** | http://localhost:8000/docs | Header `X-API-Key: smartiot_dev_api_key_2026` | REST API Analitik & Data Quality (`api_readonly`) |
| **Apache Airflow** | http://localhost:8080 | `airflow_admin` / `change_me_airflow_ui_pass` | Orkestrasi Batch DAG `smartiot_batch_pipeline` |
| **MinIO Console** | http://localhost:9001 | `minio_admin` / `change_me_minio_secret_123` | Raw Lake (`iot-raw`) & Quarantine (`iot-quarantine`) |
| **Prometheus** | http://localhost:9090 | *(tanpa auth)* | Pengumpul metrik container, Kafka, Postgres, API |
| **PostgreSQL DW** | `127.0.0.1:5432` | DB `smartiot_dw`, user `api_readonly` / `dw_admin` | Processed Star Schema Warehouse |

*(Broker **Mosquitto** `:1883` dan **Apache Kafka** `:9092` berjalan strictly internal di jaringan `pipeline_net` tanpa port exposure ke host.)*

---

## Menjalankan Batch Pipeline & Demo Failure Handling

### Trigger Manual Batch DAG (Normal Run)
1. Buka Airflow UI di http://localhost:8080.
2. Pastikan toggle DAG **`smartiot_batch_pipeline`** aktif, lalu klik **Trigger DAG**.
3. Verifikasi seluruh task (`fetch_outdoor_weather`, `ingest_maintenance_csv`, `validate_raw_layer`, `run_spark_batch_etl`, `post_load_dq_gate`) berstatus **Success** (hijau).

### Simulasi Kegagalan & Notifikasi Discord (Failure Handling Demo)
1. Pada Airflow UI, klik **Trigger DAG w/ config** pada `smartiot_batch_pipeline`.
2. Masukkan JSON konfigurasi berikut:
   ```json
   {"simulate_failure": true}
   ```
3. Amati task `post_load_dq_gate` melakukan **2x retry** (jeda 30 detik), mencatat error pada log, dan mengirim kartu peringatan berwarna **merah** ke channel **Discord**.
4. Jalankan ulang DAG tanpa config (`simulate_failure: false`) untuk membuktikan pemulihan (*recovery*).

---

## Menjalankan Pengujian

### 1. Unit Test & Benchmark Lokal (Tanpa Docker)
```powershell
python -m unittest discover -s tests -p "test_unit_logic.py" -v
python tests/run_performance_test.py
```

### 2. Pengujian Sistem Terintegrasi (Saat Docker Compose Aktif)
Pasang dependensi testing di host (atau virtualenv):
```powershell
pip install -r tests/requirements.txt
```
Jalankan ke-5 suite pengujian sistem:
```powershell
python -m unittest tests/test_functional.py -v
python -m unittest tests/test_integration.py -v
python -m unittest tests/test_data_quality.py -v
python -m unittest tests/test_security.py -v
python tests/run_performance_test.py
```

---

## Dokumentasi Lengkap

- [Arsitektur, Jaringan, Keamanan & Cloud Mapping](docs/architecture.md)
- [Kamus Data, Star Schema & Aturan Data Quality](docs/data_dictionary.md)
- [Pembagian Tugas Tim (5 Anggota) & Alur Git](docs/team_division.md)
- [Panduan & Template Laporan 6 Aspek Pengujian](docs/testing_guide.md)
- [Materi Belajar & Panduan Presentasi (Slide, Demo, Q&A Dosen)](docs/presentation_study_guide.md)

---

## Menghentikan Sistem

```powershell
# Menghentikan container tanpa menghapus data
docker compose down

# Menghentikan sekaligus membersihkan seluruh volume
docker compose down -v
```
