CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.locations (
    location_id   INTEGER PRIMARY KEY,
    city          TEXT NOT NULL,
    province      TEXT,
    latitude      DOUBLE PRECISION NOT NULL,
    longitude     DOUBLE PRECISION NOT NULL,
    _ingested_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS raw.weather_hourly (
    location_id           INTEGER NOT NULL,
    observed_at           TIMESTAMP NOT NULL,  -- UTC
    temperature_2m        DOUBLE PRECISION,
    relative_humidity_2m  DOUBLE PRECISION,
    precipitation         DOUBLE PRECISION,
    wind_speed_10m        DOUBLE PRECISION,
    _ingested_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (location_id, observed_at)
);

CREATE TABLE IF NOT EXISTS raw.air_quality_hourly (
    location_id   INTEGER NOT NULL,
    observed_at   TIMESTAMP NOT NULL,  -- UTC
    pm10          DOUBLE PRECISION,
    pm2_5         DOUBLE PRECISION,
    _ingested_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (location_id, observed_at)
);