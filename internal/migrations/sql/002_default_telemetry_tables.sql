-- 002_default_telemetry_tables.sql: Seed 4 default products, wide tables, and read-only views

INSERT INTO sys_products (id, name, default_codec, table_name, view_name, fixed_columns, unit_dict, description)
VALUES
(
    'dtu_temperature',
    'DTU Temperature, Electrical & Signal Monitor',
    'mqtt_std',
    'dtu_temperature',
    'v_dtu_temperature',
    '[
      {"name":"temp","type":"DOUBLE PRECISION","unit":"C","description":"Temperature"},
      {"name":"humidity","type":"DOUBLE PRECISION","unit":"%RH","description":"Humidity"},
      {"name":"voltage","type":"DOUBLE PRECISION","unit":"V","description":"Voltage"},
      {"name":"current","type":"DOUBLE PRECISION","unit":"A","description":"Current"},
      {"name":"rssi","type":"BIGINT","unit":"dBm","description":"Signal strength"},
      {"name":"battery","type":"DOUBLE PRECISION","unit":"%","description":"Battery level"}
    ]'::jsonb,
    '{"temp":"C","humidity":"%RH","voltage":"V","current":"A","rssi":"dBm","battery":"%"}'::jsonb,
    'Default DTU temperature, electrical, and signal wide table'
),
(
    'sensor_env',
    'Environmental Monitoring Sensor',
    'mqtt_std',
    'sensor_env',
    'v_sensor_env',
    '[
      {"name":"temp","type":"DOUBLE PRECISION","unit":"C","description":"Ambient temperature"},
      {"name":"humidity","type":"DOUBLE PRECISION","unit":"%RH","description":"Ambient humidity"},
      {"name":"pressure","type":"DOUBLE PRECISION","unit":"hPa","description":"Atmospheric pressure"},
      {"name":"battery","type":"DOUBLE PRECISION","unit":"%","description":"Battery level"}
    ]'::jsonb,
    '{"temp":"C","humidity":"%RH","pressure":"hPa","battery":"%"}'::jsonb,
    'Default environmental sensor wide table'
),
(
    'vehicle_gps',
    'Vehicle / GNSS Tracker',
    'jt808',
    'vehicle_gps',
    'v_vehicle_gps',
    '[
      {"name":"lat","type":"DOUBLE PRECISION","unit":"deg","description":"Latitude"},
      {"name":"lng","type":"DOUBLE PRECISION","unit":"deg","description":"Longitude"},
      {"name":"speed","type":"DOUBLE PRECISION","unit":"km/h","description":"Speed"},
      {"name":"altitude","type":"DOUBLE PRECISION","unit":"m","description":"Altitude"},
      {"name":"direction","type":"DOUBLE PRECISION","unit":"deg","description":"Heading angle"},
      {"name":"mileage","type":"DOUBLE PRECISION","unit":"km","description":"Mileage"},
      {"name":"satellites","type":"BIGINT","unit":"count","description":"Satellite count"},
      {"name":"hdop","type":"DOUBLE PRECISION","unit":"","description":"Horizontal dilution of precision"}
    ]'::jsonb,
    '{"lat":"deg","lng":"deg","speed":"km/h","altitude":"m","direction":"deg","mileage":"km","satellites":"count"}'::jsonb,
    'Default GPS/JT808/NTRIP wide table'
),
(
    'device_telemetry',
    'Generic Device Telemetry',
    'mqtt_std',
    'device_telemetry',
    'v_device_telemetry',
    '[
      {"name":"value","type":"DOUBLE PRECISION","unit":"","description":"Generic numeric value"},
      {"name":"status","type":"DOUBLE PRECISION","unit":"","description":"Status value"},
      {"name":"raw_hex","type":"TEXT","unit":"","description":"Raw hexadecimal payload"}
    ]'::jsonb,
    '{}'::jsonb,
    'Fallback general telemetry wide table'
)
ON CONFLICT (id) DO NOTHING;

CREATE TABLE IF NOT EXISTS dtu_temperature (
    id        BIGSERIAL,
    device_id VARCHAR(64) NOT NULL,
    device_ts TIMESTAMPTZ NOT NULL,
    recv_ts   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    protocol  VARCHAR(32) NOT NULL,
    dedup_key VARCHAR(64) NOT NULL,
    temp      DOUBLE PRECISION,
    humidity  DOUBLE PRECISION,
    voltage   DOUBLE PRECISION,
    current   DOUBLE PRECISION,
    rssi      BIGINT,
    battery   DOUBLE PRECISION,
    extra     JSONB NOT NULL DEFAULT '{}'::jsonb,
    PRIMARY KEY (id, device_ts),
    UNIQUE (dedup_key, device_ts)
);
CREATE INDEX IF NOT EXISTS idx_dtu_temperature_device_ts ON dtu_temperature (device_id, device_ts DESC);
CREATE OR REPLACE VIEW v_dtu_temperature AS
SELECT id, device_id, device_ts, recv_ts, protocol, dedup_key, temp, humidity, voltage, current, rssi, battery, extra
FROM dtu_temperature;

CREATE TABLE IF NOT EXISTS sensor_env (
    id        BIGSERIAL,
    device_id VARCHAR(64) NOT NULL,
    device_ts TIMESTAMPTZ NOT NULL,
    recv_ts   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    protocol  VARCHAR(32) NOT NULL,
    dedup_key VARCHAR(64) NOT NULL,
    temp      DOUBLE PRECISION,
    humidity  DOUBLE PRECISION,
    pressure  DOUBLE PRECISION,
    battery   DOUBLE PRECISION,
    extra     JSONB NOT NULL DEFAULT '{}'::jsonb,
    PRIMARY KEY (id, device_ts),
    UNIQUE (dedup_key, device_ts)
);
CREATE INDEX IF NOT EXISTS idx_sensor_env_device_ts ON sensor_env (device_id, device_ts DESC);
CREATE OR REPLACE VIEW v_sensor_env AS
SELECT id, device_id, device_ts, recv_ts, protocol, dedup_key, temp, humidity, pressure, battery, extra
FROM sensor_env;

CREATE TABLE IF NOT EXISTS vehicle_gps (
    id         BIGSERIAL,
    device_id  VARCHAR(64) NOT NULL,
    device_ts  TIMESTAMPTZ NOT NULL,
    recv_ts    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    protocol   VARCHAR(32) NOT NULL,
    dedup_key  VARCHAR(64) NOT NULL,
    lat        DOUBLE PRECISION,
    lng        DOUBLE PRECISION,
    speed      DOUBLE PRECISION,
    altitude   DOUBLE PRECISION,
    direction  DOUBLE PRECISION,
    mileage    DOUBLE PRECISION,
    satellites BIGINT,
    hdop       DOUBLE PRECISION,
    extra      JSONB NOT NULL DEFAULT '{}'::jsonb,
    PRIMARY KEY (id, device_ts),
    UNIQUE (dedup_key, device_ts)
);
CREATE INDEX IF NOT EXISTS idx_vehicle_gps_device_ts ON vehicle_gps (device_id, device_ts DESC);
CREATE OR REPLACE VIEW v_vehicle_gps AS
SELECT id, device_id, device_ts, recv_ts, protocol, dedup_key, lat, lng, speed, altitude, direction, mileage, satellites, hdop, extra
FROM vehicle_gps;

CREATE TABLE IF NOT EXISTS device_telemetry (
    id        BIGSERIAL,
    device_id VARCHAR(64) NOT NULL,
    device_ts TIMESTAMPTZ NOT NULL,
    recv_ts   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    protocol  VARCHAR(32) NOT NULL,
    dedup_key VARCHAR(64) NOT NULL,
    value     DOUBLE PRECISION,
    status    DOUBLE PRECISION,
    raw_hex   TEXT,
    extra     JSONB NOT NULL DEFAULT '{}'::jsonb,
    PRIMARY KEY (id, device_ts),
    UNIQUE (dedup_key, device_ts)
);
CREATE INDEX IF NOT EXISTS idx_device_telemetry_device_ts ON device_telemetry (device_id, device_ts DESC);
CREATE OR REPLACE VIEW v_device_telemetry AS
SELECT id, device_id, device_ts, recv_ts, protocol, dedup_key, value, status, raw_hex, extra
FROM device_telemetry;
