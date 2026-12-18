import os

import psycopg2
from dotenv import load_dotenv

load_dotenv()


def get_connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    )

def get_locations(conn):
    with conn.cursor() as cur:
        cur.execute(
            "SELECT location_id, latitude, longitude "
            "FROM raw.locations ORDER BY location_id"
        )
        return cur.fetchall()