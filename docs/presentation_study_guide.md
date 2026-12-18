# Materi Belajar & Panduan Presentasi — SmartIoT-Campus

Dokumen ini disusun sebagai bahan belajar bersama dan panduan presentasi/tanya-jawab (Q&A) tim (5 orang) untuk Final Project **Pemrosesan dan Infrastruktur Data**.

---

## 1. Elevator Pitch (30 Detik — Pembuka Presentasi)

> *"Selamat pagi/siang Bapak/Ibu Dosen. Kami membangun **SmartIoT-Campus**, sebuah End-to-End Data Engineering Pipeline untuk memantau kondisi lingkungan (suhu, kelembapan, CO2) dan konsumsi energi listrik pada **5 ruangan kampus** (`Ruang Server`, `Lab Komputasi`, `Ruang Kuliah A`, `Perpustakaan`, dan `Panel Listrik Utama`).  
> Sistem ini menggabungkan **jalur streaming real-time** (MQTT → Kafka → Spark Streaming) untuk deteksi dini bahaya *overheat* atau anomali tegangan dalam hitungan detik, serta **jalur batch berkala** (Airflow → Open-Meteo API & CSV Maintenance → Spark Batch) untuk menghitung konsumsi kWh, estimasi biaya listrik (Rp), dan **Efficiency Score**. Seluruh data terjamin kualitasnya lewat **Quarantine & Audit Log**, aman dengan **RBAC & API Key**, terpantau lewat **Prometheus & Grafana**, serta terintegrasi notifikasi kegagalan otomatis ke **Discord**."*

---

## 2. Outline 12 Slide Presentasi & Pembagian Pembicara

| Slide | Judul Slide | Pembicara | Poin Kunci & Ketentuan Tugas yang Dijawab |
| :---: | :--- | :--- | :--- |
| **1** | **Judul & Identitas Tim** | Anggota 5 *(Moderator)* | Nama proyek `SmartIoT-Campus`, studi kasus *Smart IoT Sensor Monitoring*, dan daftar 5 anggota tim. |
| **2** | **Latar Belakang & Permasalahan** | Anggota 5 | Risiko *overheat* Ruang Server, pemborosan AC/listrik tanpa pemantauan terpadu, serta kebutuhan data cepat (real-time) sekaligus analitik biaya (historis). |
| **3** | **Arsitektur Sistem End-to-End** | Anggota 1 | Tampilkan diagram alur dari [architecture.md](architecture.md): Sources → Ingestion → Processing & DQ → Storage → Serving + Cross-Cutting *(Ketentuan 3 & 4G)*. |
| **4** | **Sumber Data & Ingestion (Streaming + Batch)** | Anggota 2 | 2 stream IoT (`environment` & `energy`) via **MQTT Mosquitto** + Bridge ke **Kafka KRaft**, plus batch **Open-Meteo REST API** & CSV Maintenance *(Ketentuan 4A)*. |
| **5** | **Data Modeling & Storage (Raw vs Processed)** | Anggota 1 | Pemisahan **MinIO/Silo** (`iot-raw`, `iot-quarantine`, `iot-checkpoints`) dan **PostgreSQL Star Schema** (`dim_room`, `dim_device`, `fact_*`, `dq_audit_log`) *(Ketentuan 4B)*. |
| **6** | **ETL, Data Quality & Before vs After** | Anggota 3 | Aturan validasi `dq_rules.py`, normalisasi CSV, deduplikasi `event_id`, penyimpanan error ke `iot-quarantine`, dan bukti metrik `dq_audit_log` *(Ketentuan 4C)*. |
| **7** | **Stream vs Batch Processing** | Anggota 2 & 3 | **Spark Streaming**: window 1 menit & alert instan (`OVERHEAT`, `POOR_AIR`, `VOLTAGE_ANOMALY`, `HIGH_LOAD`). **Spark Batch**: join multi-sumber, hitung kWh, biaya IDR, dan Efficiency Score *(Ketentuan 4D)*. |
| **8** | **Workflow Orchestration & Alerting** | Anggota 4 | DAG `smartiot_batch_pipeline` di **Apache Airflow** (jadwal 15 menit, `retries=2`, `post_load_dq_gate`, dan alert embed merah ke **Discord**) *(Ketentuan 4E)*. |
| **9** | **Data Serving & Visualisasi** | Anggota 5 | **FastAPI** (`/api/v1/rooms/latest`, `/alerts`, `/energy/hourly`, `/data-quality/summary`) + **Grafana Command Center** *(Ketentuan 4F)*. |
| **10** | **Infrastruktur, Keamanan & Cloud Mapping** | Anggota 1 | Docker Compose (~7.5 GB RAM untuk laptop 16 GB), isolasi 3 network (`edge_net`, `pipeline_net`, `monitor_net`), RBAC `api_readonly`, `X-API-Key`, & padanan AWS/GCP *(Ketentuan 4G & Security)*. |
| **11** | **Monitoring & Ringkasan 6 Pengujian** | Anggota 4 & 5 | Dashboard **Infrastructure Monitoring** (Prometheus + cAdvisor + Exporters) serta tabel hasil **Functional, Integration, DQ, Performance, Failure Handling, Security** *(Ketentuan 4H & 5)*. |
| **12** | **Demo Live, Kendala & Kesimpulan** | Seluruh Tim | Jalankan demo interaktif 5–7 menit, bahas kendala teknis (seperti migrasi MinIO ke `pgsty/silo`) dan potensi pengembangan (integrasi ESP32 fisik / ML anomaly forecasting). |

---

## 3. Skenario Live Demo (5–7 Menit — Siap Pakai Saat Presentasi)

Pastikan sebelum presentasi seluruh container sudah aktif (`docker compose up --build -d`) dan `.env` sudah diisi `DISCORD_WEBHOOK_URL`.

### Langkah 1 — Cek Infrastruktur & Jaringan *(~30 detik, Anggota 1)*
```powershell
cd C:\Users\ANDYS\.gemini\antigravity\scratch\smart-iot-pipeline
docker compose ps
```
Tunjukkan semua layanan utama berstatus `Up`/`Healthy`, sedangkan `minio-init`, `kafka-init`, dan `airflow-init` berstatus `Exited (0)`.

### Langkah 2 — Demo Streaming Real-Time, Injeksi Sensor Manual & Alert *(~1.5 menit, Anggota 2)*
Suntikkan data suhu panas (`38.5°C`) pada `R01` (Ruang Server) dan 1 data kotor (`-500°C`) langsung ke MQTT `mosquitto`:
```powershell
$now = (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")
"{`"event_id`":`"demo-overheat-01`",`"device_id`":`"ENV-R01`",`"room_id`":`"R01`",`"event_time`":`"$now`",`"temperature_c`":38.5,`"humidity_pct`":60.0,`"co2_ppm`":520.0}" | docker compose exec -T mosquitto mosquitto_pub -h localhost -t "iot/rooms/R01/environment" -s
"{`"event_id`":`"demo-dirty-01`",`"device_id`":`"ENV-R01`",`"room_id`":`"R01`",`"event_time`":`"$now`",`"temperature_c`":-500.0,`"humidity_pct`":60.0,`"co2_ppm`":520.0}" | docker compose exec -T mosquitto mosquitto_pub -h localhost -t "iot/rooms/R01/environment" -s
```
Tunggu **15 detik** (siklus *micro-batch* Spark), lalu buka **Grafana** (`http://localhost:3000`) → dashboard **SmartIoT-Campus - Command Center**:
- Tunjukkan munculnya alert **`OVERHEAT`** di panel *Latest Real-Time IoT Alerts*.
- Tunjukkan `OUT_OF_RANGE_TEMP` tercatat di panel *Data Quality Audit Log*.

### Langkah 3 — Demo Batch ETL, Data Lake & Quarantine *(~1.5 menit, Anggota 3)*
1. Buka **Airflow UI** (`http://localhost:8080`) → klik **Trigger DAG** pada `smartiot_batch_pipeline` → tunggu 5 task menjadi hijau.
2. Buka **MinIO/Silo Console** (`http://localhost:9001`):
   - Tunjukkan bucket **`iot-raw`** (arsip Parquet sensor + JSON Open-Meteo + CSV maintenance).
   - Tunjukkan bucket **`iot-quarantine`** (baris invalid yang dipisahkan).
3. Kembali ke Grafana → tunjukkan tabel **Room Executive Summary** yang kini menampilkan `hourly_total_kwh`, `hourly_cost_idr`, `outdoor_temp_c`, dan `efficiency_grade`.

### Langkah 4 — Demo Failure Handling & Discord Webhook Alert *(~1.5 menit, Anggota 4)*
1. Di Airflow UI, klik **Trigger DAG w/ config** pada `smartiot_batch_pipeline` dengan JSON:
   ```json
   {"simulate_failure": true}
   ```
2. Tunjukkan task `post_load_dq_gate` mencoba ulang (**2x retry**, jeda 30 detik), lalu gagal dan langsung mengirim **kartu error merah ke Discord**.
3. Trigger ulang DAG tanpa config (`simulate_failure: false`) untuk membuktikan sistem pulih (*recovery*) kembali hijau.

### Langkah 5 — Demo Security, API & Infra Monitoring *(~1.5 menit, Anggota 5 & 1)*
```powershell
# 1. Uji penolakan tanpa X-API-Key (harus 401) vs akses sah (harus 200) & RBAC Postgres
python -m unittest tests/test_security.py -v

# 2. (Opsional) Jalankan benchmark throughput & latency
python tests/run_performance_test.py
```
Tutup demo dengan membuka dashboard **SmartIoT-Campus - Infrastructure & Pipeline Monitoring** di Grafana untuk memperlihatkan grafik CPU/RAM container, throughput Kafka, dan p95 Latency FastAPI.

---

## 4. Bank 15 Pertanyaan Q&A Dosen & Jawaban Teknis

### 1. Kenapa harus pakai MQTT sekaligus Kafka? Bukannya dobel?
**Jawaban**: Keduanya punya peran berbeda. **MQTT (Mosquitto)** adalah protokol yang sangat ringan untuk perangkat IoT di lapangan (hemat bandwidth & baterai, pola *pub/sub* topik per ruangan). Namun MQTT bukan *storage log* yang tahan banting untuk analitik besar. **Apache Kafka** berperan sebagai *durable distributed buffer* yang menyimpan aliran pesan secara berurutan per partisi (`room_id` sebagai key) sehingga **Spark Structured Streaming** bisa membaca ulang offset dengan aman jika terjadi restart tanpa kehilangan data.

### 2. Apa perbedaan nyata Stream Processing dan Batch Processing di proyek ini?
**Jawaban**:
- **Stream Processing** ([spark_stream_job.py](file:///C:/Users/ANDYS/.gemini/antigravity/scratch/smart-iot-pipeline/processing/streaming/spark_stream_job.py)) bekerja tiap **15 detik** dengan fokus **latensi rendah**: menyaring data kotor seketika, agregasi *1-minute tumbling window*, dan membangkitkan **real-time alert** (`OVERHEAT`, `POOR_AIR`, `VOLTAGE_ANOMALY`, `HIGH_LOAD`).
- **Batch Processing** ([spark_batch_etl.py](file:///C:/Users/ANDYS/.gemini/antigravity/scratch/smart-iot-pipeline/processing/batch/spark_batch_etl.py)) dijadwalkan **Airflow tiap 15 menit** untuk **enrichment multi-sumber**: menggabungkan arsip sensor dengan cuaca outdoor **Open-Meteo** serta CSV maintenance & tarif listrik guna menghitung **total kWh, biaya (IDR), dan Efficiency Score**.

### 3. Mengapa Data Mentah (MinIO/Silo) dipisah dari Data Matang (PostgreSQL)?
**Jawaban**: Data mentah bersifat *immutable* (apa adanya) dan bervolume tinggi dalam berbagai format (JSON, CSV, Parquet) — menyimpannya di Object Storage (`iot-raw`) murah, fleksibel (*schema-on-read*), dan memungkinkan *reprocessing* jika rumus bisnis berubah. Sebaliknya, **PostgreSQL** (`smartiot_dw`) memakai **Star Schema** terindeks untuk data hasil agregasi yang sudah bersih agar query dashboard Grafana dan FastAPI cepat serta konsisten.

### 4. Bagaimana mekanisme Data Quality dan pembuktian Before vs After?
**Jawaban**: Aturan terpusat di [dq_rules.py](file:///C:/Users/ANDYS/.gemini/antigravity/scratch/smart-iot-pipeline/processing/batch/dq_rules.py) mengecek:
- Kelengkapan key wajib (`event_id`, `device_id`, `room_id`, `event_time`), validitas `room_id` (`R01–R05`), dan timestamp tidak >5 menit di masa depan.
- Rentang fisik sensor (misal suhu `-10..70°C`, kelembapan `0..100%`, tegangan `100..300V`, daya `0..50000W`) serta pembersihan spasi/kapitalisasi pada CSV.
- Deduplikasi `event_id` / `ticket_id`.
Data yang gagal tidak dibuang diam-diam, melainkan dialihkan ke bucket **`iot-quarantine`** disertai kolom `rejection_reason`, sedangkan statistik jumlah *total (before)*, *valid (after)*, dan *rejected* dicatat ke tabel **`dq_audit_log`**.

### 5. Mengapa Kafka menggunakan mode KRaft, bukan Zookeeper?
**Jawaban**: Sejak Kafka 3.x+, **KRaft (Kafka Raft)** menggantikan kebutuhan layanan terpisah Apache Zookeeper untuk mengelola metadata cluster. Hasilnya arsitektur lebih sederhana, startup lebih cepat, dan **menghemat sekitar 1 GB RAM**, sangat membantu agar seluruh stack tetap lancar di laptop 16 GB.

### 6. Bagaimana Spark Streaming menjaga keakuratan agregasi 1-menit jika 1 window terpecah ke beberapa micro-batch?
**Jawaban**: Karena `spark_stream_job.py` berjalan dengan trigger `15 seconds` sedangkan window agregasinya `1 minute`, event dalam menit yang sama bisa datang di micro-batch berbeda. Di PostgreSQL kami memakai `INSERT ... ON CONFLICT (room_id, window_start) DO UPDATE` dengan **weighted average** menggunakan bobot `record_count` lama vs baru, `GREATEST` untuk nilai maksimum, serta penjumlahan `record_count` sehingga hasilnya tetap akurat dan *idempotent*.

### 7. Apa fungsi bucket `iot-checkpoints`?
**Jawaban**: Bucket ini menyimpan *checkpoint* (offset Kafka yang sudah selesai diproses) oleh Spark Structured Streaming. Jika container `spark-stream` mati atau di-restart, Spark akan melanjutkan tepat dari offset terakhir sehingga pemrosesan tidak mengulang dari nol atau kehilangan pesan di tengah jalan.

### 8. Mengapa Airflow menggunakan `LocalExecutor`, bukan `CeleryExecutor`?
**Jawaban**: `CeleryExecutor` membutuhkan container tambahan (Redis/RabbitMQ + Flower + Worker terpisah) yang mengonsumsi RAM besar. Untuk proyek single-host di Docker Compose dengan RAM 16 GB, `LocalExecutor` tetap mampu menjalankan task paralel secara independen (misal `fetch_outdoor_weather` dan `ingest_maintenance_csv` berjalan paralel) langsung di atas metadata PostgreSQL dengan penggunaan RAM jauh lebih efisien.

### 9. Bagaimana cara sistem mendeteksi, melaporkan, dan pulih dari kegagalan?
**Jawaban**: Setiap task di [smartiot_batch_dag.py](file:///C:/Users/ANDYS/.gemini/antigravity/scratch/smart-iot-pipeline/orchestration/dags/smartiot_batch_dag.py) dibekali `retries=2` dengan jeda `30 detik`. Jika tetap gagal setelah retry habis, `on_failure_callback` memanggil `send_discord_failure_alert` untuk mengirim detail DAG, Task ID, attempt, log URL, dan pesan exception ke **Discord**. Selain itu, task `post_load_dq_gate` juga akan menggagalkan pipeline bila hasil beban `fact_energy_hourly_summary` kosong atau `pass_rate_pct < 75%`.

### 10. Kontrol keamanan apa saja yang sudah diterapkan?
**Jawaban**: Kami menerapkan **4 lapis keamanan**:
1. **Secret Management**: Semua password/key berada di `.env` (gitignored), bukan *hardcoded*.
2. **PostgreSQL RBAC**: Pemisahan role `dw_admin`, `etl_writer` (`SELECT/INSERT/UPDATE`), `api_readonly` (`SELECT` saja), dan `monitor_user` (`pg_monitor`).
3. **API Authentication**: Endpoint `/api/v1/*` di FastAPI memvalidasi header `X-API-Key` secara *constant-time* menggunakan `hmac.compare_digest`.
4. **Network Segmentation**: Pemisahan 3 bridge network Docker (`edge_net`, `pipeline_net`, `monitor_net`); broker **Mosquitto** dan **Kafka** tidak memiliki port binding ke host.

### 11. Metrik monitoring apa yang dipantau oleh Prometheus & Grafana?
**Jawaban**:
- **cAdvisor**: pemakaian CPU (cores) & Memory working set per container.
- **Kafka Exporter**: message offset rate (`msg/sec`) & consumer group lag topik `iot.*`.
- **Postgres Exporter**: jumlah koneksi aktif (`pg_stat_database_numbackends`) & transaksi commit/detik pada `smartiot_dw`.
- **FastAPI `/metrics`**: total request per endpoint/status dan distribusi **p95 Latency** (`smartiot_api_request_latency_seconds_bucket`).

### 12. Mengapa menggunakan image `pgsty/silo:latest` dan Python `boto3` alih-alih `minio/minio` & `minio/mc`?
**Jawaban**: Repository resmi `minio/minio` dan `minio/mc` di Docker Hub saat ini sudah ditarik oleh upstream sehingga menyebabkan `pull access denied`. Kami menggantinya dengan **`pgsty/silo:latest`** (fork komunitas yang kompatibel penuh dengan API S3 dan variabel lingkungan `MINIO_*`) serta membuat skrip Python `boto3` ([init_buckets.py](file:///C:/Users/ANDYS/.gemini/antigravity/scratch/smart-iot-pipeline/infra/minio/init_buckets.py)) agar inisialisasi bucket berjalan portabel tanpa ketergantungan CLI `mc`.

### 13. Jika sistem ini dipindahkan ke Cloud (AWS / GCP), apakah kodenya harus dirombak total?
**Jawaban**: Tidak. Karena seluruh komponen sudah memakai standar terbuka (S3 API, JDBC PostgreSQL, Kafka API, Docker), migrasinya tinggal mengganti endpoint/konfigurasi di `.env`: Mosquitto → AWS IoT Core, Kafka → Amazon MSK / Cloud Pub/Sub, MinIO/Silo → Amazon S3 / GCS, Spark → Amazon EMR / Dataproc, Airflow → Amazon MWAA / Cloud Composer, PostgreSQL → Amazon RDS / Cloud SQL, dan FastAPI → ECS Fargate / Cloud Run.

### 14. Bagaimana perhitungan biaya listrik dan Efficiency Score dilakukan?
**Jawaban**: Pada Spark Batch ETL, rata-rata daya tiap jam (`avg_power_watt`) dikonversi menjadi `total_kwh = avg_power_watt / 1000.0` lalu dikalikan tarif listrik dari CSV maintenance (`estimated_cost_idr = total_kwh * tariff_idr_per_kwh`). **Efficiency Score (0–100)** dihitung dengan bobot: stabilitas suhu indoor (30%), kualitas CO2 (30%), hemat energi kWh (25%), dan minimnya tiket maintenance terbuka (15%).

### 15. Apa manfaat langsung sistem ini bagi pengelola gedung/kampus?
**Jawaban**: Tim teknisi langsung mendapat peringatan dini jika Ruang Server mengalami *overheat* atau panel mengalami lonjakan tegangan sebelum perangkat rusak; bagian fasilitas bisa menjadwalkan perawatan berbasis tiket dan kualitas udara (CO2); serta manajemen dapat memantau ruangan paling boros listrik dalam satuan Rupiah/jam untuk optimasi jadwal AC dan perangkat.

---

## 5. Glosarium Cepat (Istilah Kunci untuk Presentasi)

- **MQTT**: Protokol komunikasi ringan *publish/subscribe* standar untuk sensor dan perangkat IoT.
- **Apache Kafka (KRaft)**: Platform *streaming message broker* berkapasitas tinggi untuk menampung aliran event secara tahan banting tanpa Zookeeper.
- **Micro-Batch**: Teknik Spark Structured Streaming yang memproses data aliran berkelanjutan dalam potongan waktu kecil (di sistem ini tiap 15 detik).
- **Tumbling Window**: Pengelompokan data waktu ke dalam jendela tetap yang tidak saling tumpang tindih (di sistem ini tiap 1 menit: `00:00–00:01`, `00:01–00:02`).
- **Checkpoint**: Catatan posisi/offset terakhir yang berhasil diproses agar streaming bisa pulih tanpa duplikasi atau kehilangan data saat restart.
- **Data Lake vs Data Warehouse**: *Data Lake* (MinIO/Silo) menyimpan data mentah berbagai format apa adanya; *Data Warehouse* (PostgreSQL) menyimpan data terstruktur yang sudah dibersihkan dan siap dianalisis.
- **Star Schema**: Desain tabel Data Warehouse yang terdiri dari tabel **Dimensi** (`dim_room`, `dim_device`) yang mengelilingi tabel **Fakta** (`fact_*`).
- **Quarantine**: Area penyimpanan terpisah (`iot-quarantine`) untuk menampung data kotor yang ditolak agar tidak merusak laporan analitik namun tetap bisa diaudit.
- **Idempotent Upsert (`ON CONFLICT DO UPDATE`)**: Operasi penulisan database yang aman dijalankan berulang kali tanpa menimbulkan baris ganda.
- **RBAC (Role-Based Access Control)**: Pembatasan hak akses pengguna database berdasarkan perannya (`etl_writer` boleh menulis, `api_readonly` hanya boleh membaca).
- **DAG (Directed Acyclic Graph)**: Alur kerja di Airflow yang mendefinisikan urutan serta ketergantungan antar-task tanpa siklus berulang.
- **Exporter (Prometheus)**: Layanan pendamping yang menerjemahkan metrik internal (seperti statistik PostgreSQL dan Kafka) ke format yang dapat dibaca Prometheus.
