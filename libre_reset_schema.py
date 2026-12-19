import psycopg
from dotenv import load_dotenv

from create_libre_schema import connection_options, create_schema


def main():
    load_dotenv()

    with psycopg.connect(**connection_options()) as conn:
        with conn.cursor() as cur:
            cur.execute("DROP SCHEMA IF EXISTS libre CASCADE")
        create_schema(conn)

    print("Libre schema was reset.")


if __name__ == "__main__":
    main()
