# Arsitektur Infrastruktur Data — SmartIoT-Campus

## 1. Diagram Arsitektur End-to-End

```mermaid
flowchart LR
    subgraph SRC["1. Data Sources"]
        D1["IoT Sensor Simulator<br/>(Suhu, Kelembapan, CO2, Volt, Watt)"]
        D2["Open-Meteo REST API<br/>(Cuaca Outdoor Aktual)"]
        D3["Maintenance & Tariff CSV<br/>(Tiket Perawatan & Tarif Rp/kWh)"]
    end

    subgraph ING["2. Data Ingestion"]
        MQ["Eclipse Mosquitto<br/>(MQTT Broker :1883)"]
        BR["MQTT-to-Kafka Bridge"]
        KF["Apache Kafka (KRaft :9092)"]
        AF["Apache Airflow (LocalExecutor)"]
    end

    subgraph PROC["3. Data Processing & Quality"]
        SS["Spark Structured Streaming<br/>(1m Window + Realtime Alerts)"]
        SB["Apache Spark Batch ETL<br/>(Join, kWh/Cost IDR, Efficiency)"]
    end

    subgraph STOR["4. Data Storage"]
        M1["MinIO: iot-raw<br/>(Parquet / JSON / CSV)"]
        M2["MinIO: iot-quarantine<br/>(Data Invalid / Rejected)"]
        PG["PostgreSQL 16<br/>(smartiot_dw - Star Schema)"]
    end

    subgraph SERV["5. Serving & Visualization"]
        API["FastAPI REST API<br/>(X-API-Key + api_readonly)"]
        GF["Grafana Dashboards<br/>(Command Center + Infra Monitor)"]
    end

    subgraph OBS["Cross-Cutting: Monitoring & Alerting"]
        PR["Prometheus + cAdvisor<br/>+ Postgres/Kafka Exporters"]
        DC["Discord Webhook<br/>(Airflow Failure Notification)"]
    end

    D1 -->|"MQTT Publish (2s)"| MQ
    MQ --> BR
    BR -->|"Partition by room_id"| KF
    D2 -->|"Batch HTTP"| AF
    D3 -->|"Batch CSV"| AF

    KF --> SS
    SS -->|"Raw Parquet"| M1
    SS -->|"Rejected Rows"| M2
    SS -->|"1m Facts + Alerts"| PG

    AF -->|"Save Raw"| M1
    AF -->|"Trigger Batch"| SB
    AF -.->|"On Failure"| DC

    M1 --> SB
    SB -->|"Rejected Rows"| M2
    SB -->|"Hourly Summary + DQ Audit"| PG

    PG --> API
    PG --> GF
    PR --> GF
    API -.->|"/metrics"| PR
```

---

## 2. Alasan Pemilihan Teknologi & Peran Stream vs Batch

| Komponen | Teknologi | Alasan Pemilihan |
| :--- | :--- | :--- |
| **Protokol IoT** | **MQTT (Eclipse Mosquitto)** | Standar industri IoT yang sangat ringan untuk telemetri sensor ruangan berkala tiap 2 detik. |
| **Message Broker** | **Apache Kafka (KRaft Mode)** | Menampung lonjakan pesan dari bridge dengan partisi per `room_id` tanpa overhead Zookeeper (hemat ±1 GB RAM). |
| **Stream & Batch Engine** | **Apache Spark 3.5.3 (PySpark)** | Satu engine terdistribusi untuk *micro-batch streaming* (window 1 menit & alerting) sekaligus *batch enrichment* multi-sumber. |
| **Raw Data Lake** | **MinIO (S3-Compatible)** | Menyimpan data mentah *immutable* (`iot-raw`), data ditolak (`iot-quarantine`), serta checkpoint Spark (`iot-checkpoints`). |
| **Processed DW** | **PostgreSQL 16** | Mendukung Star Schema relasional, upsert atomik (`ON CONFLICT`), view analitik (`vw_room_latest_status`), dan **RBAC** ketat. |
| **Orchestration** | **Apache Airflow (LocalExecutor)** | Mengotomatiskan pipeline batch tiap 15 menit, mendukung `retries`, serta mengirim alert error otomatis ke Discord. |
| **Serving & Viz** | **FastAPI + Grafana** | FastAPI menyediakan API berproteksi `X-API-Key` beserta Swagger `/docs`; Grafana menyajikan 2 dashboard (*Command Center* & *Infra Monitoring*). |

### Perbedaan Stream Processing vs Batch Processing
1. **Stream Processing (`spark_stream_job.py`)**: Bekerja kontinu tiap **15 detik** (*micro-batch*) untuk validasi instan, deduplikasi `event_id`, agregasi window 1 menit, dan memicu **real-time alert** (`OVERHEAT`, `POOR_AIR`, `VOLTAGE_ANOMALY`, `HIGH_LOAD`).
2. **Batch Processing (`spark_batch_etl.py`)**: Dijalankan berkala tiap **15 menit** oleh Airflow untuk menggabungkan data historis sensor + cuaca outdoor Open-Meteo + CSV maintenance/tarif guna menghitung **kWh**, **biaya listrik (IDR)**, dan **Efficiency Score**.

---

## 3. Segmentasi Jaringan Docker & Kontrol Keamanan

Sistem memisahkan traffic ke dalam **3 virtual bridge network**:
1. `edge_net`: Layanan yang diakses browser/user (`grafana`, `fastapi`, `airflow-webserver`, `airflow-scheduler`, `minio`, `prometheus`).
2. `pipeline_net`: Jalur internal sensor, broker, dan pemroses (`mosquitto`, `kafka`, `iot-simulator`, `mqtt-kafka-bridge`, `spark-stream`, `postgres`, `minio`, `airflow`, `fastapi`). **Mosquitto dan Kafka tidak diekspos ke host.**
3. `monitor_net`: Jalur telemetri metrik (`prometheus`, `cadvisor`, `postgres-exporter`, `kafka-exporter`, `fastapi`, `grafana`).

### Kontrol Keamanan
- **Secret Management**: Seluruh kredensial disimpan di `.env` (diabaikan `.gitignore`), bukan *hardcoded*.
- **PostgreSQL RBAC**: `dw_admin` (owner DDL), `etl_writer` (`SELECT/INSERT/UPDATE` saja), `api_readonly` (`SELECT` saja — ditolak pada `INSERT`/`DELETE`), `monitor_user` (`pg_monitor` saja).
- **API Auth**: Seluruh endpoint `/api/v1/*` mewajibkan header `X-API-Key` yang valid (`hmac.compare_digest`).

---

## 4. Anggaran RAM (Target Laptop 16 GB)

| Service | Limit RAM Compose |
| :--- | :---: |
| `spark-stream` | 1536 MB |
| `airflow-scheduler` | 1536 MB |
| `kafka` (KRaft) | 1024 MB |
| `airflow-webserver` | 1024 MB |
| `postgres` | 512 MB |
| `minio` | 512 MB |
| `prometheus` | 512 MB |
| `grafana` | 512 MB |
| `mosquitto`, `iot-simulator`, `mqtt-kafka-bridge`, `fastapi`, `cadvisor`, exporters | ~832 MB |
| **Total Batas Alokasi** | **~7.5 GB** |

---

## 5. Rancangan Implementasi ke Cloud Platform

| Komponen Lokal (Docker) | Padanan AWS | Padanan Google Cloud (GCP) |
| :--- | :--- | :--- |
| Eclipse Mosquitto (MQTT) | AWS IoT Core | Cloud IoT / Managed MQTT Broker |
| Apache Kafka (KRaft) | Amazon MSK | Managed Service for Apache Kafka / Pub/Sub |
| MinIO (`iot-raw`, `iot-quarantine`) | Amazon S3 | Google Cloud Storage (GCS) |
| Apache Spark (Stream & Batch) | Amazon EMR / AWS Glue | Google Cloud Dataproc |
| Apache Airflow | Amazon MWAA | Cloud Composer |
| PostgreSQL 16 DW | Amazon RDS for PostgreSQL / Redshift | Cloud SQL for PostgreSQL / BigQuery |
| FastAPI Serving | AWS ECS Fargate + API Gateway | Google Cloud Run |
| Prometheus + Grafana | Amazon Managed Prometheus & Grafana | Cloud Monitoring + Managed Grafana |
