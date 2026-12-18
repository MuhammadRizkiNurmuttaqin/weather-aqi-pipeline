import argparse

import requests

from db import get_connection, get_locations

API_URL = "https://api.open-meteo.com/v1/forecast"
HOURLY_VARIABLES = [
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
]
FORECAST_DAYS = 1

UPSERT_SQL = """
INSERT INTO raw.weather_hourly
    (location_id, observed_at, temperature_2m, relative_humidity_2m,
     precipitation, wind_speed_10m)
VALUES (%s, %s, %s, %s, %s, %s)
ON CONFLICT (location_id, observed_at)
DO UPDATE SET
    temperature_2m = EXCLUDED.temperature_2m,
    relative_humidity_2m = EXCLUDED.relative_humidity_2m,
    precipitation = EXCLUDED.precipitation,
    wind_speed_10m = EXCLUDED.wind_speed_10m,
    _ingested_at = now();
"""


def fetch_weather(latitude, longitude, past_days):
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
        (location_id, observed_at, temperature, humidity, rain, wind)
        for observed_at, temperature, humidity, rain, wind in zip(
            hourly["time"],
            hourly["temperature_2m"],
            hourly["relative_humidity_2m"],
            hourly["precipitation"],
            hourly["wind_speed_10m"],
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
            hourly = fetch_weather(latitude, longitude, args.past_days)
            rows = to_rows(location_id, hourly)
            with conn, conn.cursor() as cur:
                cur.executemany(UPSERT_SQL, rows)
            print(f"location_id={location_id}: upserted {len(rows)} weather rows")
            total += len(rows)
        print(f"Done: {total} weather rows")
    finally:
        conn.close()


if __name__ == "__main__":
    main()