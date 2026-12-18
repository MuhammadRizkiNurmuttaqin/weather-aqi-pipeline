import requests

from db import get_connection

LOCATION_ID = 1
API_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"
HOURLY_VARIABLES = ["pm10", "pm2_5"]
PAST_DAYS = 1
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


def get_location(conn, location_id):
    with conn.cursor() as cur:
        cur.execute(
            "SELECT latitude, longitude FROM raw.locations WHERE location_id = %s",
            (location_id,),
        )
        return cur.fetchone()


def fetch_air_quality(latitude, longitude):
    params = {
        "latitude": latitude,
        "longitude": longitude,
        "hourly": ",".join(HOURLY_VARIABLES),
        "past_days": PAST_DAYS,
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
    conn = get_connection()
    try:
        latitude, longitude = get_location(conn, LOCATION_ID)
        hourly = fetch_air_quality(latitude, longitude)
        rows = to_rows(LOCATION_ID, hourly)
        with conn, conn.cursor() as cur:
            cur.executemany(UPSERT_SQL, rows)
        print(f"Upserted {len(rows)} air quality rows for location_id={LOCATION_ID}")
    finally:
        conn.close()


if __name__ == "__main__":
    main()