"""Create the `libre` schema in the shared diabetes database.

The Libre data lives in the same database as the CareLink data (DB_NAME in
.env, e.g. carelink_db), in its own `libre` schema, so the API and the
processing scripts can read and join both from a single connection.
The database itself must already exist.
"""

import os

import psycopg
from dotenv import load_dotenv


SCHEMA_SQL = """
CREATE SCHEMA IF NOT EXISTS libre;

-- One row per LibreLinkUp patient (a "connection" of a follower account).
-- patient_id is the stable LibreLinkUp patientId.
CREATE TABLE IF NOT EXISTS libre.app_user (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    patient_id TEXT NOT NULL UNIQUE,
    first_name TEXT,
    last_name TEXT,
    country TEXT,
    target_low NUMERIC,          -- mg/dL
    target_high NUMERIC,         -- mg/dL
    glucose_units SMALLINT       -- LibreLinkUp "uom": 0 = mmol/L, 1 = mg/dL
);

CREATE TABLE IF NOT EXISTS libre.sensor (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    user_id BIGINT NOT NULL REFERENCES libre.app_user(id) ON DELETE CASCADE,
    serial_number TEXT NOT NULL UNIQUE,
    device_id TEXT,
    product_type SMALLINT,       -- LibreLinkUp "pt"
    activated_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS libre.cgm_reading (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    user_id BIGINT NOT NULL REFERENCES libre.app_user(id) ON DELETE CASCADE,
    reading_time TIMESTAMPTZ NOT NULL,   -- from FactoryTimestamp (UTC)
    device_time TIMESTAMP,               -- from Timestamp (patient's local clock)
    glucose_mg_dl NUMERIC NOT NULL,
    glucose_value NUMERIC,               -- in the patient's display units
    trend_arrow SMALLINT,                -- 1 falling fast .. 3 flat .. 5 rising fast; latest reading only
    measurement_color SMALLINT,
    is_high BOOLEAN,
    is_low BOOLEAN,
    source TEXT NOT NULL,                -- 'graph' or 'latest_reading'
    UNIQUE (user_id, reading_time)
);
"""


def connection_options():
    return {
        "host": os.getenv("DB_HOST"),
        "port": os.getenv("DB_PORT"),
        "dbname": os.getenv("DB_NAME"),
        "user": os.getenv("DB_USER"),
        "password": os.getenv("DB_PASSWORD"),
    }


def create_schema(conn):
    with conn.cursor() as cur:
        cur.execute(SCHEMA_SQL)


def main():
    load_dotenv()

    with psycopg.connect(**connection_options()) as conn:
        create_schema(conn)

    print("Libre schema is ready.")


if __name__ == "__main__":
    main()
