"""Poll LibreLinkUp and store CGM readings in the `libre` schema
of the PostgreSQL database set by DB_NAME (e.g. libre_db).

Same approach as carelink_db_data_uploading.py in carelink-python-client:
one LibreLinkUp follower account per JSON file in USER_FILES, polled in a
loop; every poll re-inserts the whole ~12h graph window (deduplicated by
ON CONFLICT), so readings missed while the uploader was down get backfilled.

Account file format (users/<name>.json):
    {
        "username": "follower@example.com",
        "password": "...",
        "url": "https://api-eu2.libreview.io",
        "version": "4.16.0"
    }

Without USER_FILES, a single account is read from LIBRE_LINK_UP_USERNAME,
LIBRE_LINK_UP_PASSWORD, LIBRE_LINK_UP_URL and LIBRE_LINK_UP_VERSION.
"""

import datetime
import json
import logging as log
import os
import time
from pathlib import Path

import psycopg
import requests
from dotenv import load_dotenv

from libre_link_up import LibreLinkUpClient
from libre_link_up.custom_types import Connection

from create_libre_schema import connection_options

FORMAT = "[%(asctime)s:%(levelname)s] %(message)s"
log.basicConfig(format=FORMAT, datefmt="%Y-%m-%d %H:%M:%S", level=log.INFO)

DEFAULT_URL = "https://api-eu2.libreview.io"
DEFAULT_VERSION = "4.16.0"

# Consecutive login failures before warning (and the repeat interval
# afterwards) that an account's credentials or terms acceptance need attention.
LOGIN_FAILURE_WARNING_THRESHOLD = 5

LIBRE_TIMESTAMP_FORMAT = "%m/%d/%Y %I:%M:%S %p"  # "8/16/2023 10:16:34 AM"


# ---------------------------------------------------------------- parsing ---

def parse_factory_timestamp(value):
    """FactoryTimestamp is the sensor's UTC time."""
    return datetime.datetime.strptime(value, LIBRE_TIMESTAMP_FORMAT).replace(
        tzinfo=datetime.timezone.utc
    )


def parse_device_timestamp(value):
    """Timestamp is the patient's local wall-clock time, without an offset."""
    if not value:
        return None
    return datetime.datetime.strptime(value, LIBRE_TIMESTAMP_FORMAT)


def reading_row(user_id, measurement, source):
    return (
        user_id,
        parse_factory_timestamp(measurement["FactoryTimestamp"]),
        parse_device_timestamp(measurement.get("Timestamp")),
        measurement["ValueInMgPerDl"],
        measurement.get("Value"),
        measurement.get("TrendArrow"),
        measurement.get("MeasurementColor"),
        measurement.get("isHigh"),
        measurement.get("isLow"),
        source,
    )


# --------------------------------------------------------------- database ---

def upsert_user(conn, connection):
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO libre.app_user
            (
                patient_id,
                first_name,
                last_name,
                country,
                target_low,
                target_high,
                glucose_units
            )
            VALUES (%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (patient_id) DO UPDATE SET
                first_name = EXCLUDED.first_name,
                last_name = EXCLUDED.last_name,
                country = EXCLUDED.country,
                target_low = EXCLUDED.target_low,
                target_high = EXCLUDED.target_high,
                glucose_units = EXCLUDED.glucose_units
            RETURNING id
            """,
            (
                connection["patientId"],
                connection.get("firstName"),
                connection.get("lastName"),
                connection.get("country"),
                connection.get("targetLow"),
                connection.get("targetHigh"),
                connection.get("uom"),
            ),
        )
        return cur.fetchone()[0]


def upsert_sensors(conn, user_id, data):
    sensors = [data["connection"].get("sensor")]
    sensors += [item.get("sensor") for item in data.get("activeSensors", [])]
    sensors = [sensor for sensor in sensors if sensor]

    with conn.cursor() as cur:
        for sensor in sensors:
            if not sensor.get("sn"):
                continue
            activated = sensor.get("a")
            cur.execute(
                """
                INSERT INTO libre.sensor
                (
                    user_id,
                    serial_number,
                    device_id,
                    product_type,
                    activated_at
                )
                VALUES (%s,%s,%s,%s,%s)
                ON CONFLICT (serial_number) DO NOTHING
                """,
                (
                    user_id,
                    sensor["sn"],
                    sensor.get("deviceId"),
                    sensor.get("pt"),
                    datetime.datetime.fromtimestamp(activated, datetime.timezone.utc)
                    if activated else None,
                ),
            )


def insert_cgm(conn, user_id, data):
    rows = [reading_row(user_id, m, "graph") for m in data.get("graphData", [])]

    latest = data["connection"].get("glucoseMeasurement")
    if latest:
        rows.append(reading_row(user_id, latest, "latest_reading"))

    with conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO libre.cgm_reading
            (
                user_id,
                reading_time,
                device_time,
                glucose_mg_dl,
                glucose_value,
                trend_arrow,
                measurement_color,
                is_high,
                is_low,
                source
            )
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (user_id, reading_time) DO UPDATE SET
                trend_arrow = COALESCE(libre.cgm_reading.trend_arrow, EXCLUDED.trend_arrow)
            """,
            rows,
        )
    return len(rows)


def save_graph_data(conn, graph_response):
    """Store one /llu/connections/{patientId}/graph response in one transaction."""
    data = graph_response["data"]
    try:
        user_id = upsert_user(conn, data["connection"])
        upsert_sensors(conn, user_id, data)
        count = insert_cgm(conn, user_id, data)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return user_id, count


# --------------------------------------------------------------- accounts ---

def load_accounts():
    user_files = os.getenv("USER_FILES")
    if user_files:
        accounts = []
        for file in sorted(Path(user_files).glob("*.json")):
            with open(file) as f:
                accounts.append((file.name, json.load(f)))
        return accounts

    return [(
        "env",
        {
            "username": os.environ["LIBRE_LINK_UP_USERNAME"],
            "password": os.environ["LIBRE_LINK_UP_PASSWORD"],
            "url": os.getenv("LIBRE_LINK_UP_URL", DEFAULT_URL),
            "version": os.getenv("LIBRE_LINK_UP_VERSION", DEFAULT_VERSION),
        },
    )]


def make_client(account):
    return LibreLinkUpClient(
        username=account["username"],
        password=account["password"],
        url=account.get("url", DEFAULT_URL),
        version=account.get("version", DEFAULT_VERSION),
    )


def describe_error(error):
    """Error text plus the API's own explanation, e.g. the minimum app version."""
    response = getattr(error, "response", None)
    if response is not None and response.text:
        return f"{error!r} - response: {response.text[:300]}"
    return repr(error)


def poll_patient(conn, client, raw):
    """Fetch and store the graph of one followed patient."""
    client.connection = Connection(
        patient_id=raw["patientId"],
        first_name=raw["firstName"],
        last_name=raw["lastName"],
    )
    graph = client.get_raw_graph_readings()
    user_id, count = save_graph_data(conn, graph)
    log.info(
        "Saved %d readings for patient %s %s (user_id=%s)",
        count, raw["firstName"], raw["lastName"], user_id,
    )


def poll_account(conn, client):
    """Fetch the graph of every patient this follower account can see.

    A failure for one patient is logged and does not stop the others.
    """
    if client.jwt_token is None:
        client.login()

    try:
        connections = client.get_connections()["data"]
    except requests.HTTPError as error:
        if error.response is not None and error.response.status_code == 401:
            log.info("Token rejected, logging in again")
            client.jwt_token = None
            client.login()
            connections = client.get_connections()["data"]
        else:
            raise

    errors = []
    for raw in connections:
        try:
            poll_patient(conn, client, raw)
        except psycopg.OperationalError:
            raise  # database connection problem, main() reconnects
        except Exception as error:
            # 401 (token) and 429 (rate limit) concern the whole account.
            if (
                isinstance(error, requests.HTTPError)
                and error.response is not None
                and error.response.status_code in (401, 429)
            ):
                raise
            log.error("Error while processing patient %s %s: %s",
                      raw.get("firstName"), raw.get("lastName"), describe_error(error))
            errors.append(error)

    # Nobody succeeded: let main() count it as an account failure.
    if errors and len(errors) == len(connections):
        raise errors[-1]


# ------------------------------------------------------------------- main ---

def main():
    load_dotenv()
    poll_interval = int(os.getenv("POLL_INTERVAL_SECONDS", "60"))

    accounts = load_accounts()
    log.info("Loaded %d LibreLinkUp account(s): %s",
             len(accounts), [name for name, _ in accounts])
    clients = [(name, make_client(account)) for name, account in accounts]

    conn = psycopg.connect(**connection_options())
    log.info("Connected to the database, server time %s",
             conn.execute("SELECT NOW()").fetchone()[0])
    conn.commit()

    failure_counts = {}

    while True:
        for index, (name, client) in enumerate(clients):
            try:
                poll_account(conn, client)
                failure_counts[name] = 0
            except psycopg.OperationalError as error:
                log.error("Database connection error while processing %s: %s", name, error)
                try:
                    conn.close()
                except Exception:
                    pass
                try:
                    conn = psycopg.connect(**connection_options())
                    log.info("Reconnected to the database")
                except Exception as reconnect_error:
                    log.error("Failed to reconnect to the database: %s", reconnect_error)
            except Exception as error:
                # Login errors, HTTP errors (incl. 429 rate limiting), bad responses.
                # Force a fresh login next cycle in case the token is the problem.
                client.jwt_token = None
                failures = failure_counts.get(name, 0) + 1
                failure_counts[name] = failures
                log.error("Error while processing %s: %s", name, describe_error(error))
                if failures % LOGIN_FAILURE_WARNING_THRESHOLD == 0:
                    log.warning(
                        "%s failed %d consecutive times - check the credentials, "
                        "region URL, app version, or accept new terms in the LibreLinkUp app",
                        name, failures,
                    )

            # Space out requests for different accounts from the same IP.
            if index + 1 < len(clients):
                time.sleep(10)

        time.sleep(poll_interval)


if __name__ == "__main__":
    main()
