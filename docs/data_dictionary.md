# Kamus Data, Star Schema & Aturan Data Quality — SmartIoT-Campus

## 1. Raw Data Lake & Quarantine (`MinIO`)

| Dataset | Bucket & Prefix Path | Format | Sumber |
| :--- | :--- | :--- | :--- |
| IoT Environment Stream | `iot-raw/environment/dt=YYYY-MM-DD/hr=HH/*.parquet` | Parquet | Kafka `iot.environment` |
| IoT Energy Stream | `iot-raw/energy/dt=YYYY-MM-DD/hr=HH/*.parquet` | Parquet | Kafka `iot.energy` |
| Outdoor Weather Batch | `iot-raw/outdoor_weather/dt=YYYY-MM-DD/weather_HHMMSS.json` | JSON | Open-Meteo REST API |
| Maintenance & Tariff | `iot-raw/maintenance/dt=YYYY-MM-DD/maintenance_HHMMSS.csv` | CSV | Municipal/Campus Ticketing CSV |
| Rejected Environment/Energy | `iot-quarantine/{environment_rejected\|energy_rejected}/dt=YYYY-MM-DD/hr=HH/*.parquet` | Parquet | Spark Stream DQ Filter |
| Rejected Maintenance | `iot-quarantine/maintenance_rejected/dt=YYYY-MM-DD/rejected_HHMMSS.json` | JSON | Spark Batch DQ Filter |

---

## 2. Processed Data Warehouse (`PostgreSQL: smartiot_dw` — Star Schema)

```mermaid
erDiagram
    dim_room ||--o{ dim_device : "contains"
    dim_room ||--o{ fact_env_1m : "measured_in"
    dim_room ||--o{ fact_energy_1m : "metered_in"
    dim_room ||--o{ fact_iot_alerts : "alerted_for"
    dim_room ||--o{ fact_device_maintenance : "serviced_in"
    dim_room ||--o{ fact_energy_hourly_summary : "summarized_for"

    dim_room {
        varchar room_id PK
        varchar room_name
        varchar building_floor
        varchar room_type
        double max_temp_threshold
        double max_power_threshold
    }

    dim_device {
        varchar device_id PK
        varchar room_id FK
        varchar device_type
        varchar protocol
        varchar status
    }

    fact_env_1m {
        bigint id PK
        varchar room_id FK
        timestamptz window_start
        timestamptz window_end
        double avg_temp_c
        double max_temp_c
        double avg_humidity_pct
        double avg_co2_ppm
        varchar comfort_status
        int record_count
    }

    fact_energy_1m {
        bigint id PK
        varchar room_id FK
        timestamptz window_start
        timestamptz window_end
        double avg_voltage_v
        double avg_current_a
        double avg_power_watt
        double max_power_watt
        double estimated_kwh
        varchar power_status
        int record_count
    }

    fact_iot_alerts {
        bigint alert_id PK
        varchar room_id FK
        varchar device_id FK
        varchar alert_type
        varchar severity
        double metric_value
        double threshold_value
        text message
        timestamptz created_at
    }

    fact_outdoor_weather {
        bigint id PK
        varchar location
        timestamptz observed_at
        double outdoor_temp_c
        double outdoor_humidity_pct
        double precipitation_mm
        double wind_speed_kmh
        int weather_code
    }

    fact_device_maintenance {
        varchar ticket_id PK
        varchar device_id FK
        varchar room_id FK
        varchar maintenance_type
        varchar status
        double tariff_idr_per_kwh
        timestamptz reported_at
    }

    fact_energy_hourly_summary {
        bigint id PK
        varchar room_id FK
        timestamptz hour_bucket
        double avg_indoor_temp_c
        double outdoor_temp_c
        double avg_co2_ppm
        double total_kwh
        double estimated_cost_idr
        int open_maintenance_tickets
        double efficiency_score
        varchar efficiency_grade
    }

    dq_audit_log {
        bigint audit_id PK
        varchar pipeline_stage
        varchar dataset_name
        timestamptz run_time
        int total_records
        int valid_records
        int rejected_records
        double pass_rate_pct
        jsonb rejection_breakdown
    }
```

### Ruangan & Perangkat Terdaftar (`dim_room` & `dim_device`)
- `R01`: **Ruang Server** (`Lantai 1`, batas suhu `27.0°C`, batas daya `5500W`, sensor `ENV-R01` & `PWR-R01`)
- `R02`: **Lab Komputasi** (`Lantai 2`, batas suhu `29.0°C`, batas daya `4000W`, sensor `ENV-R02` & `PWR-R02`)
- `R03`: **Ruang Kuliah A** (`Lantai 2`, batas suhu `30.0°C`, batas daya `3000W`, sensor `ENV-R03` & `PWR-R03`)
- `R04`: **Perpustakaan** (`Lantai 3`, batas suhu `29.0°C`, batas daya `2500W`, sensor `ENV-R04` & `PWR-R04`)
- `R05`: **Panel Listrik Utama** (`Lantai 1`, batas suhu `34.0°C`, batas daya `8500W`, sensor `ENV-R05` & `PWR-R05`)

---

## 3. Aturan Data Quality (`processing/batch/dq_rules.py`)

| Dataset | Aturan Validasi | Kode Penolakan (`rejection_reason`) |
| :--- | :--- | :--- |
| **Environment** | `event_id`, `device_id`, `room_id`, `event_time` wajib non-null; `room_id` valid (`R01..R05`) | `NULL_OR_EMPTY_*`, `UNKNOWN_ROOM_ID` |
| **Environment** | `event_time` ISO-8601 valid dan tidak > 5 menit di masa depan | `INVALID_EVENT_TIME`, `FUTURE_EVENT_TIME` |
| **Environment** | `-10 <= temperature_c <= 70`, `0 <= humidity_pct <= 100`, `250 <= co2_ppm <= 5000` | `OUT_OF_RANGE_TEMP`, `OUT_OF_RANGE_HUMIDITY`, `OUT_OF_RANGE_CO2` |
| **Energy** | `100 <= voltage_v <= 300`, `0 <= current_a <= 200`, `0 <= power_watt <= 50000` | `OUT_OF_RANGE_VOLTAGE`, `OUT_OF_RANGE_CURRENT`, `OUT_OF_RANGE_POWER` |
| **Deduplikasi** | Tidak boleh ada `event_id` atau `ticket_id` ganda dalam window/batch | `DUPLICATE_EVENT_ID`, `DUPLICATE_TICKET_ID` |
| **Maintenance CSV** | Trim whitespace & uppercase (`device_id`, `room_id`, `maintenance_type`, `status`), `tariff > 0` | `INVALID_MAINTENANCE_TYPE`, `INVALID_STATUS`, `INVALID_TARIFF` |

---

## 4. Formula Biaya & Efficiency Score

- **Konsumsi Energi per Jam**: `total_kwh = avg_power_watt / 1000.0`
- **Estimasi Biaya Listrik**: `estimated_cost_idr = total_kwh * tariff_idr_per_kwh` (default Rp 1.444,70/kWh)
- **Efficiency Score (0–100)**: Gabungan stabilitas termal (30%), kualitas CO2 udara (30%), hemat energi (25%), dan kesehatan tiket maintenance perangkat (15%), dikonversi ke Grade **A** (`>= 85`), **B** (`>= 70`), **C** (`>= 55`), **D** (`< 55`).
