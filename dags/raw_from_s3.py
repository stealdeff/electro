import logging
import duckdb
import os
from airflow import DAG
from airflow.operators.python import PythonOperator
import pendulum
from airflow.models import Variable

OWNER = "analetko"
DAG_ID = "raw_from_s3"
SCHEMA = "raw_data_electro"
TARGET_TABLE_STATIONS = "stations"
TARGET_TABLE_CONNECTORS = "connectors"

args = {
    "owner": OWNER,
    "start_date": pendulum.datetime(2026, 10, 10, tz="Europe/Moscow"),
    "catchup": True,
    "retries": 3,
    "retry_delay": pendulum.duration(minutes=1),
}

def load_to_duckdb(**context):
    ds = context["ds"]
    db_path = "/opt/airflow/data/dwh.duckdb"
    data_dir = os.path.dirname(db_path)
    os.makedirs(data_dir, exist_ok=True)
    logging.info(f"Connecting to DuckDB at: {db_path}")

    con = duckdb.connect(db_path)
    try:
        # Создаём схему и таблицы
        con.execute("CREATE SCHEMA IF NOT EXISTS raw_data_electro;")

        con.execute(f"""
        CREATE TABLE IF NOT EXISTS {SCHEMA}.{TARGET_TABLE_STATIONS} (
            station_id VARCHAR,
            externalId VARCHAR,
            station_name VARCHAR,
            latitude VARCHAR,
            longitude VARCHAR,
            status VARCHAR,
            powerKw VARCHAR,
            evse_count VARCHAR,
            last_imported VARCHAR,
            operator_id VARCHAR,
            operator_name VARCHAR,
            operator_website VARCHAR,
            operator_logo VARCHAR,
            connector_types_json VARCHAR,
            load_date DATE
        );
        """)

        con.execute(f"""
        CREATE TABLE IF NOT EXISTS {SCHEMA}.{TARGET_TABLE_CONNECTORS} (
            station_id VARCHAR,
            standard VARCHAR,
            current_kind VARCHAR,
            power_kw VARCHAR,
            connector_status VARCHAR,
            evse_index VARCHAR,
            tariff_amount VARCHAR,
            tariff_currency VARCHAR,
            tariff_unit VARCHAR,
            load_date DATE
        );
        """)
        logging.info("Tables created/verified.")

        ACCESS_KEY = context["ti"].xcom_pull(key="access_key") or Variable.get("access_key")
        SECRET_KEY = context["ti"].xcom_pull(key="secret_key") or Variable.get("secret_key")

        if not ACCESS_KEY or not SECRET_KEY:
            raise ValueError("S3 credentials are missing. Check Airflow Variables: access_key, secret_key")

        con.execute("SET s3_url_style = 'path'")
        con.execute("SET s3_endpoint = 'minio:9000'")
        con.execute(f"SET s3_access_key_id = '{ACCESS_KEY}'")
        con.execute(f"SET s3_secret_access_key = '{SECRET_KEY}'")
        con.execute("SET s3_use_ssl = FALSE")

        s3_path_stations = f"s3://electroprod/raw/electro/{ds}/stations.parquet"
        s3_path_connectors = f"s3://electroprod/raw/electro/{ds}/connectors.parquet"

        logging.info(f"Loading connectors from: {s3_path_connectors}")
        con.execute(f"""
            INSERT INTO {SCHEMA}.{TARGET_TABLE_CONNECTORS}
            SELECT
                station_id,
                standard,
                current_kind,
                power_kw,
                connector_status,
                evse_index,
                tariff_amount,
                tariff_currency,
                tariff_unit,
                CAST('{ds}' AS DATE) AS load_date
            FROM '{s3_path_connectors}'
        """)

        logging.info(f"Loading stations from: {s3_path_stations}")
        con.execute(f"""
            INSERT INTO {SCHEMA}.{TARGET_TABLE_STATIONS}
            SELECT
                station_id,
                externalId,
                station_name,
                latitude,
                longitude,
                status,
                powerKw,
                evse_count,
                last_imported,
                operator_id,
                operator_name,
                operator_website,
                operator_logo,
                connector_types_json,
                CAST('{ds}' AS DATE) AS load_date
            FROM '{s3_path_stations}'
        """)

        logging.info("Data loaded successfully.")
    except Exception as e:
        logging.error(f"Error loading data: {e}")
        raise e
    finally:
        con.close()

with DAG(
    dag_id=DAG_ID,
    schedule_interval="0 5 * * *",
    default_args=args,
    tags=["s3", "duckdb"],
    description="Load raw data from S3 to DuckDB",
    max_active_runs=1,
) as dag:

    load_task = PythonOperator(
        task_id="load_to_duckdb",
        python_callable=load_to_duckdb,
    )

    load_task
