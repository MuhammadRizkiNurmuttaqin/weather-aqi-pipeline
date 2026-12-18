import csv
from pathlib import Path

from db import get_connection

CSV_PATH = Path(__file__).resolve().parent.parent / "config" / "locations.csv"

UPSERT_SQL = """
INSERT INTO raw.locations (location_id, city, province, latitude, longitude)
VALUES (%s, %s, %s, %s, %s)
ON CONFLICT (location_id)
DO UPDATE SET
    city = EXCLUDED.city,
    province = EXCLUDED.province,
    latitude = EXCLUDED.latitude,
    longitude = EXCLUDED.longitude,
    _ingested_at = now();
"""


def read_locations(path):
    with open(path, newline="", encoding="utf-8") as f:
        return [
            (
                int(row["location_id"]),
                row["city"],
                row["province"],
                float(row["latitude"]),
                float(row["longitude"]),
            )
            for row in csv.DictReader(f)
        ]


def main():
    rows = read_locations(CSV_PATH)
    conn = get_connection()
    try:
        with conn, conn.cursor() as cur:
            cur.executemany(UPSERT_SQL, rows)
        print(f"Loaded {len(rows)} locations into raw.locations")
    finally:
        conn.close()


if __name__ == "__main__":
    main()