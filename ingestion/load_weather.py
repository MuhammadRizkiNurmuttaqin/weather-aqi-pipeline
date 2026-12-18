import requests

from db import get_connection

LOCATION_ID = 1
API_URL = "https://api.open-meteo.com/v1/forecast"
HOURLY_VARIABLES = [
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
]
PAST_DAYS = 1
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


def get_location(conn, location_id):
    with conn.cursor() as cur:
        cur.execute(
            "SELECT latitude, longitude FROM raw.locations WHERE location_id = %s",
            (location_id,),
        )
        return cur.fetchone()


def fetch_weather(latitude, longitude):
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
    conn = get_connection()
    try:
        latitude, longitude = get_location(conn, LOCATION_ID)
        hourly = fetch_weather(latitude, longitude)
        rows = to_rows(LOCATION_ID, hourly)
        with conn, conn.cursor() as cur:
            cur.executemany(UPSERT_SQL, rows)
        print(f"Upserted {len(rows)} weather rows for location_id={LOCATION_ID}")
    finally:
        conn.close()


if __name__ == "__main__":
    main()