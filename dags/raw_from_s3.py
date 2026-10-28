import logging
import duckdb
from airflow import DAG
from airflow.operators.python import PythonOperator
import pendulum
from airflow.models import Variable

log = logging.getLogger(__name__)

OWNER = "analetko"
DAG_ID = "raw_from_s3"
SCHEMA = "raw_data_electro"
TARGET_TABLE_STATIONS = "stations"
TARGET_TABLE_CONNECTORS = "connectors"

# S3
ACCESS_KEY = Variable.get("access_key")
SECRET_KEY = Variable.get("secret_key")

# DuckDB
PASSWORD = Variable.get("pg_password")


# Сервис PostgreSQL в docker-compose (проверь имя!)
PG_SERVICE_NAME = "postgres_dwh"
PG_USER = "postgres"
PG_DATABASE = "postgres"  

args = {
    "owner": OWNER,
    "start_date": pendulum.datetime(2026, 10, 10, tz="Europe/Moscow"),
    "catchup": True,
    "retries": 3,
    "retry_delay": pendulum.duration(minutes=60),
}

def load_to_postgres(**context):
    ds = context.get("ds")
    if not ds:
        raise ValueError("Missing execution date (ds) in context")

    log.info(f"[{ds}] Начало загрузки в PostgreSQL")


    if not ACCESS_KEY or not SECRET_KEY:
        raise ValueError("S3 credentials are missing. Check Airflow Variables: access_key, secret_key")

    con = duckdb.connect()
    try:
        con.execute("INSTALL postgres;")
        con.execute("LOAD postgres;")

        con.execute(f"""
        CREATE SECRET dwh_postgres (
            TYPE postgres,
            HOST '{PG_SERVICE_NAME}',
            PORT 5432,
            DATABASE '{PG_DATABASE}',
            USER '{PG_USER}',
            PASSWORD '{PASSWORD}'
        );
        """)
 
        con.execute("ATTACH '' AS dwh_pg (TYPE postgres, SECRET dwh_postgres);")
 
        con.execute(f"CREATE SCHEMA IF NOT EXISTS dwh_pg.{SCHEMA};")
 
        con.execute(f"""
        CREATE TABLE IF NOT EXISTS dwh_pg.{SCHEMA}.{TARGET_TABLE_STATIONS} (
            station_id VARCHAR,
            externalId VARCHAR,
            station_name VARCHAR,
            latitude DOUBLE PRECISION,
            longitude DOUBLE PRECISION,
            status VARCHAR,
            powerKw DOUBLE PRECISION,
            evse_count INTEGER,
            last_imported VARCHAR,
            operator_id VARCHAR,
            operator_name VARCHAR,
            operator_website VARCHAR,
            operator_logo VARCHAR,
            connector_types_json JSON,
            load_date DATE
        );
        """)

        con.execute(f"""
        CREATE TABLE IF NOT EXISTS dwh_pg.{SCHEMA}.{TARGET_TABLE_CONNECTORS} (
            station_id VARCHAR,
            standard VARCHAR,
            current_kind VARCHAR,
            power_kw DOUBLE PRECISION,
            connector_status VARCHAR,
            evse_index INTEGER,
            tariff_amount DOUBLE PRECISION,
            tariff_currency VARCHAR,
            tariff_unit VARCHAR,
            load_date DATE
        );
        """)
        log.info("Схема и таблицы в PostgreSQL созданы/проверены.")
 
        con.execute("INSTALL httpfs;")
        con.execute("LOAD httpfs;")
        con.execute("SET s3_url_style = 'path';")
        con.execute("SET s3_endpoint = 'minio:9000';")
        con.execute(f"SET s3_access_key_id = '{ACCESS_KEY}';")
        con.execute(f"SET s3_secret_access_key = '{SECRET_KEY}';")
        con.execute("SET s3_use_ssl = FALSE;")

        s3_path_stations = f"s3://electroprod/raw/electro/{ds}/stations.parquet"
        s3_path_connectors = f"s3://electroprod/raw/electro/{ds}/connectors.parquet"

        log.info(f"Загрузка коннекторов из: {s3_path_connectors}")
        con.execute(f"""
        INSERT INTO dwh_pg.{SCHEMA}.{TARGET_TABLE_CONNECTORS}
        SELECT
            station_id,
            standard,
            current_kind,
            CAST(power_kw AS DOUBLE PRECISION),
            connector_status,
            CAST(evse_index AS INTEGER),
            CAST(tariff_amount AS DOUBLE PRECISION),
            tariff_currency,
            tariff_unit,
            CAST('{ds}' AS DATE) AS load_date
        FROM '{s3_path_connectors}'
        """)

        log.info(f"Загрузка станций из: {s3_path_stations}")
        con.execute(f"""
        INSERT INTO dwh_pg.{SCHEMA}.{TARGET_TABLE_STATIONS}
        SELECT
            station_id,
            externalId,
            station_name,
            CAST(latitude AS DOUBLE PRECISION),
            CAST(longitude AS DOUBLE PRECISION),
            status,
            CAST(powerKw AS DOUBLE PRECISION),
            CAST(evse_count AS INTEGER),
            last_imported,
            operator_id,
            operator_name,
            operator_website,
            operator_logo,
            connector_types_json,
            CAST('{ds}' AS DATE) AS load_date
        FROM '{s3_path_stations}'
        """)

        log.info("Данные успешно загружены в PostgreSQL.")
    except Exception as e:
        log.error(f"Ошибка при загрузке данных: {e}")
        raise e
    finally:
        con.close()

with DAG(
    dag_id=DAG_ID,
    schedule_interval="0 5 * * *",
    default_args=args,
    tags=["s3", "postgres", "ods"],
    description="Load raw data from S3 to PostgreSQL",
    max_active_runs=1,
) as dag:

    load_task = PythonOperator(
        task_id="load_to_postgres",
        python_callable=load_to_postgres,
    )

    load_task
