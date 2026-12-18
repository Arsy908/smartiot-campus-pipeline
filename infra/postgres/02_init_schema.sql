-- ==============================================================================
-- SmartIoT-Campus - Processed Data Warehouse Schema (Star Schema + Audit + RBAC)
-- ==============================================================================

-- 1. Dimension Tables
CREATE TABLE IF NOT EXISTS dim_room (
    room_id VARCHAR(16) PRIMARY KEY,
    room_name VARCHAR(64) NOT NULL,
    building_floor VARCHAR(32) NOT NULL,
    room_type VARCHAR(32) NOT NULL,
    max_temp_threshold DOUBLE PRECISION NOT NULL,
    max_power_threshold DOUBLE PRECISION NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_device (
    device_id VARCHAR(32) PRIMARY KEY,
    room_id VARCHAR(16) NOT NULL REFERENCES dim_room(room_id),
    device_type VARCHAR(32) NOT NULL,
    protocol VARCHAR(16) NOT NULL DEFAULT 'MQTT',
    status VARCHAR(16) NOT NULL DEFAULT 'ACTIVE',
    installed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Seed 5 Smart Campus Rooms (matching sensor_simulator.py)
INSERT INTO dim_room (room_id, room_name, building_floor, room_type, max_temp_threshold, max_power_threshold)
VALUES
    ('R01', 'Ruang Server', 'Lantai 1', 'server_room', 27.0, 5500.0),
    ('R02', 'Lab Komputasi', 'Lantai 2', 'computer_lab', 29.0, 4000.0),
    ('R03', 'Ruang Kuliah A', 'Lantai 2', 'classroom', 30.0, 3000.0),
    ('R04', 'Perpustakaan', 'Lantai 3', 'library', 29.0, 2500.0),
    ('R05', 'Panel Listrik Utama', 'Lantai 1', 'electrical_panel', 34.0, 8500.0)
ON CONFLICT (room_id) DO NOTHING;

-- Seed 10 IoT Devices (5 Environment + 5 Energy MQTT sensors)
INSERT INTO dim_device (device_id, room_id, device_type, protocol, status)
VALUES
    ('ENV-R01', 'R01', 'ENVIRONMENT', 'MQTT', 'ACTIVE'),
    ('ENV-R02', 'R02', 'ENVIRONMENT', 'MQTT', 'ACTIVE'),
    ('ENV-R03', 'R03', 'ENVIRONMENT', 'MQTT', 'ACTIVE'),
    ('ENV-R04', 'R04', 'ENVIRONMENT', 'MQTT', 'ACTIVE'),
    ('ENV-R05', 'R05', 'ENVIRONMENT', 'MQTT', 'ACTIVE'),
    ('PWR-R01', 'R01', 'ENERGY', 'MQTT', 'ACTIVE'),
    ('PWR-R02', 'R02', 'ENERGY', 'MQTT', 'ACTIVE'),
    ('PWR-R03', 'R03', 'ENERGY', 'MQTT', 'ACTIVE'),
    ('PWR-R04', 'R04', 'ENERGY', 'MQTT', 'ACTIVE'),
    ('PWR-R05', 'R05', 'ENERGY', 'MQTT', 'ACTIVE')
ON CONFLICT (device_id) DO NOTHING;

-- 2. Streaming Fact Tables (1-Minute Tumbling Window)
CREATE TABLE IF NOT EXISTS fact_env_1m (
    id BIGSERIAL PRIMARY KEY,
    room_id VARCHAR(16) NOT NULL REFERENCES dim_room(room_id),
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    avg_temp_c DOUBLE PRECISION NOT NULL,
    max_temp_c DOUBLE PRECISION NOT NULL,
    avg_humidity_pct DOUBLE PRECISION NOT NULL,
    avg_co2_ppm DOUBLE PRECISION NOT NULL,
    comfort_status VARCHAR(32) NOT NULL,
    record_count INT NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (room_id, window_start)
);

CREATE TABLE IF NOT EXISTS fact_energy_1m (
    id BIGSERIAL PRIMARY KEY,
    room_id VARCHAR(16) NOT NULL REFERENCES dim_room(room_id),
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    avg_voltage_v DOUBLE PRECISION NOT NULL,
    avg_current_a DOUBLE PRECISION NOT NULL,
    avg_power_watt DOUBLE PRECISION NOT NULL,
    max_power_watt DOUBLE PRECISION NOT NULL,
    estimated_kwh DOUBLE PRECISION NOT NULL,
    power_status VARCHAR(32) NOT NULL,
    record_count INT NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (room_id, window_start)
);

CREATE TABLE IF NOT EXISTS fact_iot_alerts (
    alert_id BIGSERIAL PRIMARY KEY,
    room_id VARCHAR(16) NOT NULL REFERENCES dim_room(room_id),
    device_id VARCHAR(32) REFERENCES dim_device(device_id),
    alert_type VARCHAR(64) NOT NULL,
    severity VARCHAR(16) NOT NULL,
    metric_value DOUBLE PRECISION NOT NULL,
    threshold_value DOUBLE PRECISION NOT NULL,
    message TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 3. Batch Fact Tables (Outdoor Weather, Maintenance & Tariff, Hourly Summary)
CREATE TABLE IF NOT EXISTS fact_outdoor_weather (
    id BIGSERIAL PRIMARY KEY,
    location VARCHAR(64) NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL,
    outdoor_temp_c DOUBLE PRECISION NOT NULL,
    outdoor_humidity_pct DOUBLE PRECISION NOT NULL,
    precipitation_mm DOUBLE PRECISION NOT NULL,
    wind_speed_kmh DOUBLE PRECISION NOT NULL,
    weather_code INT NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (location, observed_at)
);

CREATE TABLE IF NOT EXISTS fact_device_maintenance (
    ticket_id VARCHAR(64) PRIMARY KEY,
    device_id VARCHAR(32) NOT NULL REFERENCES dim_device(device_id),
    room_id VARCHAR(16) NOT NULL REFERENCES dim_room(room_id),
    maintenance_type VARCHAR(32) NOT NULL,
    status VARCHAR(16) NOT NULL,
    tariff_idr_per_kwh DOUBLE PRECISION NOT NULL,
    reported_at TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS fact_energy_hourly_summary (
    id BIGSERIAL PRIMARY KEY,
    room_id VARCHAR(16) NOT NULL REFERENCES dim_room(room_id),
    hour_bucket TIMESTAMPTZ NOT NULL,
    avg_indoor_temp_c DOUBLE PRECISION NOT NULL,
    outdoor_temp_c DOUBLE PRECISION NOT NULL,
    avg_co2_ppm DOUBLE PRECISION NOT NULL,
    total_kwh DOUBLE PRECISION NOT NULL,
    estimated_cost_idr DOUBLE PRECISION NOT NULL,
    open_maintenance_tickets INT NOT NULL DEFAULT 0,
    efficiency_score DOUBLE PRECISION NOT NULL,
    efficiency_grade VARCHAR(16) NOT NULL,
    computed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (room_id, hour_bucket)
);

-- 4. Data Quality Audit Log (Before vs After Tracking)
CREATE TABLE IF NOT EXISTS dq_audit_log (
    audit_id BIGSERIAL PRIMARY KEY,
    pipeline_stage VARCHAR(32) NOT NULL,
    dataset_name VARCHAR(64) NOT NULL,
    run_time TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    total_records INT NOT NULL,
    valid_records INT NOT NULL,
    rejected_records INT NOT NULL,
    pass_rate_pct DOUBLE PRECISION NOT NULL,
    rejection_breakdown JSONB NOT NULL DEFAULT '{}'::jsonb
);

-- 5. Analytical Indexes
CREATE INDEX IF NOT EXISTS idx_env_1m_room_window
    ON fact_env_1m (room_id, window_start DESC);
CREATE INDEX IF NOT EXISTS idx_energy_1m_room_window
    ON fact_energy_1m (room_id, window_start DESC);
CREATE INDEX IF NOT EXISTS idx_iot_alerts_created_at
    ON fact_iot_alerts (created_at DESC);
CREATE INDEX IF NOT EXISTS idx_outdoor_weather_observed
    ON fact_outdoor_weather (observed_at DESC);
CREATE INDEX IF NOT EXISTS idx_energy_hourly_room_hour
    ON fact_energy_hourly_summary (room_id, hour_bucket DESC);
CREATE INDEX IF NOT EXISTS idx_dq_audit_runtime
    ON dq_audit_log (run_time DESC);

-- 6. Serving View: Latest Telemetry & Hourly KPI per Room
CREATE OR REPLACE VIEW vw_room_latest_status AS
SELECT
    r.room_id,
    r.room_name,
    r.building_floor,
    r.room_type,
    env.avg_temp_c,
    env.avg_humidity_pct,
    env.avg_co2_ppm,
    env.comfort_status,
    env.window_start AS env_updated_at,
    eng.avg_voltage_v,
    eng.avg_current_a,
    eng.avg_power_watt,
    eng.estimated_kwh AS latest_1m_kwh,
    eng.power_status,
    eng.window_start AS energy_updated_at,
    ow.outdoor_temp_c,
    ow.outdoor_humidity_pct,
    ow.precipitation_mm,
    ow.observed_at AS weather_updated_at,
    hr.total_kwh AS hourly_total_kwh,
    hr.estimated_cost_idr AS hourly_cost_idr,
    hr.open_maintenance_tickets,
    hr.efficiency_score,
    hr.efficiency_grade
FROM dim_room r
LEFT JOIN LATERAL (
    SELECT * FROM fact_env_1m e
    WHERE e.room_id = r.room_id
    ORDER BY e.window_start DESC
    LIMIT 1
) env ON TRUE
LEFT JOIN LATERAL (
    SELECT * FROM fact_energy_1m p
    WHERE p.room_id = r.room_id
    ORDER BY p.window_start DESC
    LIMIT 1
) eng ON TRUE
LEFT JOIN LATERAL (
    SELECT * FROM fact_outdoor_weather w
    ORDER BY w.observed_at DESC
    LIMIT 1
) ow ON TRUE
LEFT JOIN LATERAL (
    SELECT * FROM fact_energy_hourly_summary s
    WHERE s.room_id = r.room_id
    ORDER BY s.hour_bucket DESC
    LIMIT 1
) hr ON TRUE;

-- 7. Strict RBAC Enforcement
REVOKE CREATE ON SCHEMA public FROM PUBLIC;

-- etl_writer: Read/Write on warehouse tables (no DDL/DROP)
GRANT CONNECT ON DATABASE smartiot_dw TO etl_writer;
GRANT USAGE ON SCHEMA public TO etl_writer;
GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA public TO etl_writer;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO etl_writer;
ALTER DEFAULT PRIVILEGES IN SCHEMA public
    GRANT SELECT, INSERT, UPDATE ON TABLES TO etl_writer;
ALTER DEFAULT PRIVILEGES IN SCHEMA public
    GRANT USAGE, SELECT ON SEQUENCES TO etl_writer;

-- api_readonly: Strictly SELECT ONLY on tables & views
GRANT CONNECT ON DATABASE smartiot_dw TO api_readonly;
GRANT USAGE ON SCHEMA public TO api_readonly;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO api_readonly;
REVOKE INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA public FROM api_readonly;
ALTER DEFAULT PRIVILEGES IN SCHEMA public
    GRANT SELECT ON TABLES TO api_readonly;
