import argparse

import requests

from db import get_connection, get_locations

API_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"
HOURLY_VARIABLES = ["pm10", "pm2_5"]
FORECAST_DAYS = 1

UPSERT_SQL = """
INSERT INTO raw.air_quality_hourly
    (location_id, observed_at, pm10, pm2_5)
VALUES (%s, %s, %s, %s)
ON CONFLICT (location_id, observed_at)
DO UPDATE SET
    pm10 = EXCLUDED.pm10,
    pm2_5 = EXCLUDED.pm2_5,
    _ingested_at = now();
"""


def fetch_air_quality(latitude, longitude, past_days):
    params = {
        "latitude": latitude,
        "longitude": longitude,
        "hourly": ",".join(HOURLY_VARIABLES),
        "past_days": past_days,
        "forecast_days": FORECAST_DAYS,
        "timezone": "GMT",
    }
    response = requests.get(API_URL, params=params, timeout=30)
    response.raise_for_status()
    data = response.json()
    if data["timezone"] != "GMT":
        raise ValueError(f"Expected GMT timestamps, got {data['timezone']}")
    return data["hourly"]


def to_rows(location_id, hourly):
    return [
        (location_id, observed_at, pm10, pm2_5)
        for observed_at, pm10, pm2_5 in zip(
            hourly["time"],
            hourly["pm10"],
            hourly["pm2_5"],
        )
    ]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--past-days", type=int, default=3)
    args = parser.parse_args()

    conn = get_connection()
    try:
        total = 0
        for location_id, latitude, longitude in get_locations(conn):
            hourly = fetch_air_quality(latitude, longitude, args.past_days)
            rows = to_rows(location_id, hourly)
            with conn, conn.cursor() as cur:
                cur.executemany(UPSERT_SQL, rows)
            print(f"location_id={location_id}: upserted {len(rows)} air quality rows")
            total += len(rows)
        print(f"Done: {total} air quality rows")
    finally:
        conn.close()


if __name__ == "__main__":
    main()