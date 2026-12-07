import logging

import duckdb
import pendulum
from airflow import DAG
from airflow.models import Variable
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor

log = logging.getLogger(__name__)

OWNER = "analetko"
DAG_ID = "raw_from_s3"

SCHEMA = "raw_data_electro"
TARGET_TABLE_STATIONS = "stations"
TARGET_TABLE_CONNECTORS = "connectors"

# S3
BUCKET = "electroprod"

# PostgreSQL (сервис из docker-compose)
PG_SERVICE_NAME = "postgres_dwh"
PG_USER = "postgres"
PG_DATABASE = "postgres"
PG_PORT = 5432

default_args = {
    "owner": OWNER,
    "start_date": pendulum.datetime(2026, 10, 10, tz="Europe/Moscow"),
    "catchup": False,
    "retries": 3,
    "retry_delay": pendulum.duration(minutes=60),
}


def load_to_postgres(**context):
    ds = context["ds"]

    # секреты читаем внутри таски, а не при парсинге DAG-а
    access_key = Variable.get("access_key")
    secret_key = Variable.get("secret_key")
    pg_password = Variable.get("pg_password")

    log.info("[%s] Начало загрузки в PostgreSQL", ds)

    s3_path_stations = f"s3://{BUCKET}/raw/electro/{ds}/stations.parquet"
    s3_path_connectors = f"s3://{BUCKET}/raw/electro/{ds}/connectors.parquet"

    con = duckdb.connect()
    try:
        con.execute("SET TimeZone='UTC';")

        con.execute("INSTALL postgres;")
        con.execute("LOAD postgres;")

        con.execute(f"""
        CREATE SECRET dwh_postgres (
            TYPE postgres,
            HOST '{PG_SERVICE_NAME}',
            PORT {PG_PORT},
            DATABASE '{PG_DATABASE}',
            USER '{PG_USER}',
            PASSWORD '{pg_password}'
        );
        """)
        con.execute("ATTACH '' AS dwh_pg (TYPE postgres, SECRET dwh_postgres);")

        # ---------- DDL ----------
        con.execute(f"CREATE SCHEMA IF NOT EXISTS dwh_pg.{SCHEMA};")

        con.execute(f"""
        CREATE TABLE IF NOT EXISTS dwh_pg.{SCHEMA}.{TARGET_TABLE_STATIONS} (
            station_id VARCHAR,
            "externalId" VARCHAR,
            station_name VARCHAR,
            latitude DOUBLE PRECISION,
            longitude DOUBLE PRECISION,
            status VARCHAR,
            "powerKw" DOUBLE PRECISION,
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

        # ---------- S3 ----------
        con.execute("INSTALL httpfs;")
        con.execute("LOAD httpfs;")
        con.execute("SET s3_url_style = 'path';")
        con.execute("SET s3_endpoint = 'minio:9000';")
        con.execute(f"SET s3_access_key_id = '{access_key}';")
        con.execute(f"SET s3_secret_access_key = '{secret_key}';")
        con.execute("SET s3_use_ssl = FALSE;")

        # ---------- проверка, что файлы есть и не пустые ----------
        for path in (s3_path_connectors, s3_path_stations):
            rows = con.execute(
                f"SELECT count(*) FROM read_parquet('{path}')"
            ).fetchone()[0]
            if rows == 0:
                raise ValueError(f"Файл пустой или отсутствует: {path}")
            log.info("Найдено строк в %s: %s", path, rows)
 
        con.execute(f"""
        DELETE FROM dwh_pg.{SCHEMA}.{TARGET_TABLE_CONNECTORS}
        WHERE load_date = CAST('{ds}' AS DATE);
        """)
        con.execute(f"""
        DELETE FROM dwh_pg.{SCHEMA}.{TARGET_TABLE_STATIONS}
        WHERE load_date = CAST('{ds}' AS DATE);
        """)
 
        log.info("Загрузка коннекторов из: %s", s3_path_connectors)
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

        log.info("Загрузка станций из: %s", s3_path_stations)
        con.execute(f"""
        INSERT INTO dwh_pg.{SCHEMA}.{TARGET_TABLE_STATIONS}
        SELECT
            station_id,
            "externalId",
            station_name,
            CAST(latitude AS DOUBLE PRECISION),
            CAST(longitude AS DOUBLE PRECISION),
            status,
            CAST("powerKw" AS DOUBLE PRECISION),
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

        cnt_st = con.execute(
            f"SELECT count(*) FROM dwh_pg.{SCHEMA}.{TARGET_TABLE_STATIONS} WHERE load_date = CAST('{ds}' AS DATE)"
        ).fetchone()[0]
        cnt_cn = con.execute(
            f"SELECT count(*) FROM dwh_pg.{SCHEMA}.{TARGET_TABLE_CONNECTORS} WHERE load_date = CAST('{ds}' AS DATE)"
        ).fetchone()[0]
        log.info("[%s] Загружено: stations=%s, connectors=%s", ds, cnt_st, cnt_cn)

    except Exception:
        log.exception("[%s] Ошибка при загрузке данных", ds)
        raise
    finally:
        con.close()


with DAG(
    dag_id=DAG_ID,
    schedule_interval="0 5 * * *",
    default_args=default_args,
    tags=["s3", "postgres", "ods"],
    description="Load raw data from S3 to PostgreSQL",
    max_active_runs=1,
) as dag:

    start = EmptyOperator(task_id="start")

    # ждём, пока electro_from_api выгрузит файлы в S3
    sensor_on_api = ExternalTaskSensor(
        task_id="sensor_on_api",
        external_dag_id="electro_from_api",
        external_task_id="get_and_transfer_api_data_to_s3",
        allowed_states=["success"],
        failed_states=["failed", "skipped"],
        mode="reschedule",
        poke_interval=60,
        timeout=3600,
    )

    load_task = PythonOperator(
        task_id="load_to_postgres",
        python_callable=load_to_postgres,
    )

    start >> sensor_on_api >> load_task
