# Panduan Pengujian & Evaluasi (6 Aspek Wajib)

Dokumen ini memandu tim menyiapkan **tujuan, skenario, parameter, hasil yang diharapkan, hasil aktual, bukti (log/screenshot/tabel), dan analisis** untuk Bab Pengujian pada Laporan PDF.

---

## 1. Functional Testing
- **Tujuan**: Memastikan tiap komponen (unit logika, FastAPI, Grafana, Prometheus, Airflow, PostgreSQL seed) berjalan sesuai fungsinya.
- **Perintah Uji**:
  ```powershell
  python -m unittest discover -s tests -p "test_unit_logic.py" -v
  python -m unittest tests/test_functional.py -v
  ```
- **Bukti yang Diambil**: Output terminal status `OK`, screenshot Airflow UI (DAG `smartiot_batch_pipeline` terdaftar), MinIO Console (3 bucket terbuat), dan Grafana `/api/health`.

## 2. Integration Testing
- **Tujuan**: Memastikan data mengalir end-to-end dari Simulator MQTT → Bridge → Kafka → Spark → MinIO & PostgreSQL → FastAPI & Grafana.
- **Perintah Uji**:
  1. Trigger DAG `smartiot_batch_pipeline` di Airflow UI hingga hijau.
  2. Jalankan:
     ```powershell
     python -m unittest tests/test_integration.py -v
     ```
- **Bukti yang Diambil**: Screenshot file Parquet di `iot-raw`, respons JSON `GET /api/v1/rooms/latest`, dan screenshot dashboard *SmartIoT-Campus - Command Center* di Grafana.

## 3. Data Quality Testing (Before vs After)
- **Tujuan**: Memastikan data kotor (`temperature=-999`, `humidity=145`, `voltage=-220`, duplikat `event_id`, CSV invalid) tertolak ke `iot-quarantine` sambil menormalkan baris CSV yang masih bisa dibersihkan.
- **Perintah Uji**:
  ```powershell
  python processing/batch/dq_rules.py --demo
  python -m unittest tests/test_data_quality.py -v
  ```
- **Bukti yang Diambil**: Output ringkasan `dq_audit_log` (total input, valid, rejected, pass rate %, `rejection_breakdown`) dan screenshot objek di bucket `iot-quarantine`.

## 4. Performance Testing
- **Tujuan**: Mengukur throughput generator/streaming, latensi FastAPI (`avg` & `p95`), serta penggunaan CPU/RAM container pada beban normal vs beban tinggi (*stress test*).
- **Perintah Uji**:
  ```powershell
  # Benchmark lokal simulator + latency FastAPI
  python tests/run_performance_test.py

  # Stress test burst 2000 pesan MQTT dari dalam container simulator
  docker compose exec iot-simulator python sensor_simulator.py --stress-count 2000 --dirty-rate 0.1
  ```
- **Bukti yang Diambil**: Tabel output `run_performance_test.py` + screenshot panel CPU, Memory, Kafka Throughput, dan FastAPI p95 Latency pada dashboard **Infrastructure & Pipeline Monitoring** di Grafana.

## 5. Failure Handling Testing
- **Tujuan**: Menguji mekanisme retry, pencatatan log error, notifikasi Discord Webhook, dan pemulihan (*recovery*) saat salah satu proses gagal.
- **Langkah Simulasi**:
  1. Buka Airflow UI -> **Trigger DAG w/ config** pada `smartiot_batch_pipeline` dengan JSON:
     ```json
     {"simulate_failure": true}
     ```
  2. Amati `post_load_dq_gate` melakukan 2x retry lalu status merah.
  3. Screenshot log task error Airflow dan pesan embed merah yang masuk ke **Discord**.
  4. Jalankan ulang DAG tanpa config (`simulate_failure: false`) untuk membuktikan *recovery* sukses.

## 6. Security Testing
- **Tujuan**: Memvalidasi autentikasi `X-API-Key` pada FastAPI dan pembatasan hak akses **RBAC** pada PostgreSQL (`api_readonly`).
- **Perintah Uji**:
  ```powershell
  python -m unittest tests/test_security.py -v
  ```
- **Bukti yang Diambil**: Log/screenshot respons HTTP `401 Unauthorized` tanpa/salah API Key, `200 OK` dengan API Key valid, serta `InsufficientPrivilege` (`permission denied`) saat `api_readonly` mencoba `INSERT` dan `DELETE`.
