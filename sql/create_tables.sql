PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS location (
    location_id INTEGER PRIMARY KEY AUTOINCREMENT,
    latitude NUMERIC NOT NULL,
    longitude NUMERIC NOT NULL,
    timezone TEXT NOT NULL,
    created_at_utc TEXT NOT NULL DEFAULT (datetime('now')),
    UNIQUE (latitude, longitude, timezone),
    CHECK (latitude BETWEEN -90 AND 90),
    CHECK (longitude BETWEEN -180 AND 180)
);

CREATE TABLE IF NOT EXISTS ingestion_batch (
    ingestion_batch_id INTEGER PRIMARY KEY AUTOINCREMENT,
    location_id INTEGER NOT NULL,
    source_system TEXT NOT NULL,
    raw_file_name TEXT NOT NULL,
    fetched_at_utc TEXT NOT NULL,
    created_at_utc TEXT NOT NULL DEFAULT (datetime('now')),
    UNIQUE (location_id, fetched_at_utc, raw_file_name),
    FOREIGN KEY (location_id) REFERENCES location (location_id)
);

CREATE TABLE IF NOT EXISTS hourly_measurement (
    hourly_measurement_id INTEGER PRIMARY KEY AUTOINCREMENT,
    location_id INTEGER NOT NULL,
    ingestion_batch_id INTEGER NOT NULL,
    observation_time_utc TEXT NOT NULL,
    temperature_c NUMERIC,
    relative_humidity_pct INTEGER,
    precipitation_mm NUMERIC,
    windspeed_ms NUMERIC,
    record_updated_at_utc TEXT NOT NULL DEFAULT (datetime('now')),
    UNIQUE (location_id, observation_time_utc),
    CHECK (relative_humidity_pct BETWEEN 0 AND 100),
    FOREIGN KEY (location_id) REFERENCES location (location_id),
    FOREIGN KEY (ingestion_batch_id) REFERENCES ingestion_batch (ingestion_batch_id)
);

CREATE INDEX IF NOT EXISTS idx_hourly_measurement_observation_time
    ON hourly_measurement (observation_time_utc);

CREATE INDEX IF NOT EXISTS idx_hourly_measurement_location
    ON hourly_measurement (location_id);
